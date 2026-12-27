//! Streaming SSE OpenAI inference producer and disconnect guards.

mod producer;
mod sse;

use std::collections::BTreeMap;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Instant;

use axum::body::Body;
use axum::http::header::{CACHE_CONTROL, CONTENT_TYPE};
use axum::http::{HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use futures_util::Stream;
use tokio::sync::{OwnedSemaphorePermit, mpsc};
use tokio_stream::wrappers::ReceiverStream;

use crate::inspector::{HttpOutcome, HttpRequestRecord, Inspector};
use crate::mem_probe::probe_memory;
use crate::models::ResolvedBehavior;
use crate::server::AppState;
use crate::server::routes::{NormalizedRequest, error_response, sleep_interruptible};

use producer::run_streaming_producer;

/// Drop guard attached to every streaming HTTP response body.
/// Ensures client TCP disconnects release the semaphore permit immediately and record
/// `HttpOutcome::ClientDisconnected` if the stream did not reach a terminal completion state.
pub(super) struct CancelOnDrop {
    state: AppState,
    inspector: Inspector,
    seq: u64,
    endpoint: &'static str,
    model: String,
    headers: BTreeMap<String, String>,
    prompt_preview: Option<String>,
    override_applied: Option<String>,
    started_at: Instant,
    timestamp_unix_ms: u64,
    ttft_ms: Option<u64>,
    tokens_emitted: u64,
    finished: bool,
    _permit: OwnedSemaphorePermit,
}

impl CancelOnDrop {
    pub(super) fn note_first_token(&mut self) {
        if self.ttft_ms.is_none() {
            self.ttft_ms = Some(self.started_at.elapsed().as_millis() as u64);
        }
    }

    pub(super) fn note_tokens(&mut self, count: u64) {
        self.tokens_emitted += count;
    }

    pub(super) fn finish(mut self, outcome: HttpOutcome) {
        self.finished = true;
        self.emit(outcome);
    }

    fn emit(&self, outcome: HttpOutcome) {
        self.inspector.finish_http_request(HttpRequestRecord {
            seq: self.seq,
            timestamp_unix_ms: self.timestamp_unix_ms,
            endpoint: self.endpoint.to_string(),
            model: self.model.clone(),
            stream: true,
            headers: self.headers.clone(),
            http_status: 200,
            ttft_ms: self.ttft_ms,
            duration_ms: self.started_at.elapsed().as_millis() as u64,
            tokens_emitted: self.tokens_emitted,
            outcome,
            prompt_preview: self.prompt_preview.clone(),
            override_applied: self.override_applied.clone(),
        });
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if !self.finished {
            let outcome = if self.state.is_shutting_down() {
                HttpOutcome::InjectedError
            } else {
                HttpOutcome::ClientDisconnected
            };
            self.emit(outcome);
        }
    }
}

/// Wrapper stream that drops `ReceiverStream` (closing the channel so the producer exits
/// promptly) when the HTTP client disconnects.
struct GuardedByteStream {
    inner: ReceiverStream<io::Result<Bytes>>,
}

impl Stream for GuardedByteStream {
    type Item = io::Result<Bytes>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.inner).poll_next(cx)
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "streaming handler forwards full fault and SSE context"
)]
pub(super) async fn handle_streaming(
    state: AppState,
    permit: OwnedSemaphorePermit,
    req: NormalizedRequest,
    behavior: ResolvedBehavior,
    seq: u64,
    req_id: String,
    created: u64,
    timestamp_unix_ms: u64,
    started_at: Instant,
    captured_headers: BTreeMap<String, String>,
    prompt_preview: Option<String>,
    override_applied: Option<String>,
    prompt_tokens: u64,
) -> Response {
    struct PreHeaderCancelGuard {
        inspector: Inspector,
        seq: u64,
        endpoint: &'static str,
        model: String,
        headers: BTreeMap<String, String>,
        prompt_preview: Option<String>,
        override_applied: Option<String>,
        started_at: Instant,
        timestamp_unix_ms: u64,
        armed: bool,
    }
    impl Drop for PreHeaderCancelGuard {
        fn drop(&mut self) {
            if self.armed {
                self.inspector.finish_http_request(HttpRequestRecord {
                    seq: self.seq,
                    timestamp_unix_ms: self.timestamp_unix_ms,
                    endpoint: self.endpoint.to_string(),
                    model: self.model.clone(),
                    stream: true,
                    headers: self.headers.clone(),
                    http_status: 499,
                    ttft_ms: None,
                    duration_ms: self.started_at.elapsed().as_millis() as u64,
                    tokens_emitted: 0,
                    outcome: HttpOutcome::ClientDisconnected,
                    prompt_preview: self.prompt_preview.clone(),
                    override_applied: self.override_applied.clone(),
                });
            }
        }
    }

    let mut pre_guard = PreHeaderCancelGuard {
        inspector: state.inspector.clone(),
        seq,
        endpoint: req.surface.path(),
        model: req.model.clone(),
        headers: captured_headers.clone(),
        prompt_preview: prompt_preview.clone(),
        override_applied: override_applied.clone(),
        started_at,
        timestamp_unix_ms,
        armed: true,
    };

    if let ResolvedBehavior::SlowTtft {
        ttft_ms,
        after_headers: false,
    } = &behavior
        && !sleep_interruptible(&state, Some(*ttft_ms)).await
    {
        pre_guard.armed = false;
        drop(permit);
        state.inspector.finish_http_request(HttpRequestRecord {
            seq,
            timestamp_unix_ms,
            endpoint: req.surface.path().to_string(),
            model: req.model.clone(),
            stream: true,
            headers: captured_headers,
            http_status: 503,
            ttft_ms: None,
            duration_ms: started_at.elapsed().as_millis() as u64,
            tokens_emitted: 0,
            outcome: HttpOutcome::InjectedError,
            prompt_preview,
            override_applied,
        });
        return error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "mesh-dev shutting down during TTFT wait",
            "server_error",
            "shutting_down",
            None,
        );
    }

    // For `dev/mem-probe`, capture the initial memory snapshot before headers under `pre_guard`
    // so disconnects during probing are tracked and `x-mesh-dev-mem-available-kb` is attached.
    let initial_mem_probe = if matches!(behavior, ResolvedBehavior::MemProbe { .. }) {
        let mode = state.defaults.gpu_probe;
        Some(
            tokio::task::spawn_blocking(move || probe_memory(mode))
                .await
                .unwrap_or_else(|_| probe_memory(mode)),
        )
    } else {
        None
    };

    pre_guard.armed = false;

    let guard = CancelOnDrop {
        state: state.clone(),
        inspector: state.inspector.clone(),
        seq,
        endpoint: req.surface.path(),
        model: req.model.clone(),
        headers: captured_headers.clone(),
        prompt_preview: prompt_preview.clone(),
        override_applied: override_applied.clone(),
        started_at,
        timestamp_unix_ms,
        ttft_ms: None,
        tokens_emitted: 0,
        finished: false,
        _permit: permit,
    };

    let (tx, rx) = mpsc::channel::<io::Result<Bytes>>(16);
    let extra_mem_kb = initial_mem_probe
        .as_ref()
        .and_then(|snap| snap.mem_available_kb);

    tokio::spawn(run_streaming_producer(
        state,
        tx,
        guard,
        req,
        behavior,
        req_id,
        created,
        timestamp_unix_ms,
        started_at,
        captured_headers,
        prompt_tokens,
        initial_mem_probe,
    ));

    let body = Body::from_stream(GuardedByteStream {
        inner: ReceiverStream::new(rx),
    });

    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "text/event-stream; charset=utf-8")
        .header(CACHE_CONTROL, "no-cache")
        .header("x-accel-buffering", "no");

    if let Some(kb) = extra_mem_kb
        && let Ok(val) = HeaderValue::from_str(&kb.to_string())
    {
        builder = builder.header(HeaderName::from_static("x-mesh-dev-mem-available-kb"), val);
    }

    builder
        .body(body)
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}
