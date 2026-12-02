//! Streaming SSE OpenAI inference producer and disconnect guards.

use std::collections::BTreeMap;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::header::{CACHE_CONTROL, CONTENT_TYPE};
use axum::http::{HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use futures_util::Stream;
use serde_json::{Value, json};
use tokio::sync::{OwnedSemaphorePermit, mpsc};
use tokio_stream::wrappers::ReceiverStream;

use crate::env_probe::probe_env;
use crate::inspector::{HttpOutcome, HttpRequestRecord, Inspector};
use crate::mem_probe::{MemorySnapshot, probe_memory};
use crate::models::{ResolvedBehavior, tool_call_edge};
use crate::server::AppState;
use crate::server::openai::{
    ApiSurface, SSE_DONE, chat_chunk, chat_usage_chunk, estimate_tokens, format_sse_json,
    text_completion_chunk,
};
use crate::server::routes::{
    NormalizedRequest, build_echo_payload, error_response, sleep_interruptible,
};

/// Drop guard attached to every streaming HTTP response body.
/// Ensures client TCP disconnects release the semaphore permit immediately and record
/// `HttpOutcome::ClientDisconnected` if the stream did not reach a terminal completion state.
struct CancelOnDrop {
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
    fn note_first_token(&mut self) {
        if self.ttft_ms.is_none() {
            self.ttft_ms = Some(self.started_at.elapsed().as_millis() as u64);
        }
    }

    fn note_tokens(&mut self, count: u64) {
        self.tokens_emitted += count;
    }

    fn finish(mut self, outcome: HttpOutcome) {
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

async fn send_frame(tx: &mpsc::Sender<io::Result<Bytes>>, frame: String) -> bool {
    tx.send(Ok(Bytes::from(frame))).await.is_ok()
}

async fn sleep_or_disconnect(
    state: &AppState,
    tx: &mpsc::Sender<io::Result<Bytes>>,
    duration_ms: u64,
) -> bool {
    if duration_ms == 0 {
        return !state.is_shutting_down();
    }
    tokio::select! {
        biased;
        _ = tx.closed() => false,
        ok = sleep_interruptible(state, Some(duration_ms)) => ok,
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "streaming handler forwards full fault and SSE context"
)]
fn emit_delta(
    surface: ApiSurface,
    req_id: &str,
    created: u64,
    model: &str,
    content: Option<&str>,
    role: Option<&str>,
    tool_calls: Option<Value>,
    finish_reason: Option<&str>,
    responses_started: &mut bool,
) -> String {
    match surface {
        ApiSurface::ChatCompletions => {
            let mut delta = serde_json::Map::new();
            if let Some(r) = role {
                delta.insert("role".into(), Value::String(r.to_string()));
            }
            if let Some(c) = content {
                delta.insert("content".into(), Value::String(c.to_string()));
            }
            if let Some(tc) = tool_calls {
                delta.insert("tool_calls".into(), tc);
            }
            format_sse_json(&chat_chunk(
                req_id,
                created,
                model,
                Value::Object(delta),
                finish_reason,
            ))
        }
        ApiSurface::Completions => format_sse_json(&text_completion_chunk(
            req_id,
            created,
            model,
            content.unwrap_or(""),
            finish_reason,
        )),
        ApiSurface::Responses => {
            let item_id = format!("msg_{req_id}");
            let mut frames = String::new();
            if !*responses_started {
                *responses_started = true;
                frames.push_str(&format_sse_json(&json!({
                    "type": "response.created",
                    "response": { "id": req_id, "status": "in_progress", "model": model }
                })));
                frames.push_str(&format_sse_json(&json!({
                    "type": "response.output_item.added",
                    "output_index": 0,
                    "item": { "id": item_id, "type": "message", "status": "in_progress", "role": "assistant", "content": [] }
                })));
                frames.push_str(&format_sse_json(&json!({
                    "type": "response.content_part.added",
                    "item_id": item_id,
                    "output_index": 0,
                    "content_index": 0,
                    "part": { "type": "output_text", "text": "" }
                })));
            }
            if let Some(c) = content {
                frames.push_str(&format_sse_json(&json!({
                    "type": "response.output_text.delta",
                    "item_id": item_id,
                    "output_index": 0,
                    "content_index": 0,
                    "delta": c,
                })));
            }
            if finish_reason.is_some() {
                frames.push_str(&format_sse_json(&json!({
                    "type": "response.output_text.done",
                    "item_id": item_id,
                    "output_index": 0,
                    "content_index": 0,
                })));
                frames.push_str(&format_sse_json(&json!({
                    "type": "response.content_part.done",
                    "item_id": item_id,
                    "output_index": 0,
                    "content_index": 0,
                })));
                frames.push_str(&format_sse_json(&json!({
                    "type": "response.output_item.done",
                    "output_index": 0,
                    "item": { "id": item_id, "type": "message", "status": "completed", "role": "assistant" }
                })));
                frames.push_str(&format_sse_json(&json!({
                    "type": "response.completed",
                    "response": { "id": req_id, "status": "completed", "model": model }
                })));
            }
            frames
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "streaming handler forwards full fault and SSE context"
)]
async fn finish_healthy_stream(
    tx: &mpsc::Sender<io::Result<Bytes>>,
    guard: CancelOnDrop,
    req: &NormalizedRequest,
    req_id: &str,
    created: u64,
    prompt_tokens: u64,
    completion_tokens: u64,
    finish_reason: &str,
    responses_started: &mut bool,
) {
    if !send_frame(
        tx,
        emit_delta(
            req.surface,
            req_id,
            created,
            &req.model,
            None,
            None,
            None,
            Some(finish_reason),
            responses_started,
        ),
    )
    .await
    {
        return;
    }
    if req.include_usage {
        let usage_frame = match req.surface {
            ApiSurface::ChatCompletions => Some(format_sse_json(&chat_usage_chunk(
                req_id,
                created,
                &req.model,
                prompt_tokens,
                completion_tokens,
            ))),
            ApiSurface::Completions => Some(format_sse_json(&json!({
                "id": req_id,
                "object": "text_completion",
                "created": created,
                "model": req.model,
                "choices": [],
                "usage": {
                    "prompt_tokens": prompt_tokens,
                    "completion_tokens": completion_tokens,
                    "total_tokens": prompt_tokens + completion_tokens,
                }
            }))),
            ApiSurface::Responses => None,
        };
        if let Some(frame) = usage_frame
            && !send_frame(tx, frame).await
        {
            return;
        }
    }
    if !send_frame(tx, SSE_DONE.to_string()).await {
        return;
    }
    guard.finish(HttpOutcome::Completed);
}

#[expect(
    clippy::too_many_arguments,
    reason = "streaming handler forwards full fault and SSE context"
)]
async fn run_streaming_producer(
    state: AppState,
    tx: mpsc::Sender<io::Result<Bytes>>,
    mut guard: CancelOnDrop,
    req: NormalizedRequest,
    behavior: ResolvedBehavior,
    req_id: String,
    created: u64,
    timestamp_unix_ms: u64,
    started_at: Instant,
    captured_headers: BTreeMap<String, String>,
    prompt_tokens: u64,
    initial_mem_probe: Option<MemorySnapshot>,
) {
    let mut responses_started = false;

    match behavior {
        ResolvedBehavior::Echo {
            delay_ms,
            token_delay_ms,
        } => {
            if delay_ms > 0 && !sleep_or_disconnect(&state, &tx, delay_ms).await {
                return;
            }
            let payload = build_echo_payload(
                &state,
                &req,
                &req_id,
                timestamp_unix_ms,
                started_at,
                &captured_headers,
            )
            .to_string();
            let tokens = estimate_tokens(&payload);
            if token_delay_ms > 0 {
                // Stream payload in fixed-size chunks paced by `token_delay_ms` so callers
                // can simulate slow vs fast peers on `dev/echo` in spillover A/B tests.
                let chunk_count = req.max_tokens.unwrap_or(4).clamp(1, 64) as usize;
                let bytes = payload.as_bytes();
                let step = bytes.len().div_ceil(chunk_count).max(1);
                let mut offset = 0usize;
                let mut idx = 0usize;
                while offset < bytes.len() {
                    if idx > 0 && !sleep_or_disconnect(&state, &tx, token_delay_ms).await {
                        return;
                    }
                    let mut end = (offset + step).min(bytes.len());
                    while end < bytes.len() && !payload.is_char_boundary(end) {
                        end += 1;
                    }
                    let slice = &payload[offset..end];
                    guard.note_first_token();
                    guard.note_tokens(1);
                    let role = (idx == 0).then_some("assistant");
                    if !send_frame(
                        &tx,
                        emit_delta(
                            req.surface,
                            &req_id,
                            created,
                            &req.model,
                            Some(slice),
                            role,
                            None,
                            None,
                            &mut responses_started,
                        ),
                    )
                    .await
                    {
                        return;
                    }
                    offset = end;
                    idx += 1;
                }
            } else {
                guard.note_first_token();
                guard.note_tokens(tokens);
                if !send_frame(
                    &tx,
                    emit_delta(
                        req.surface,
                        &req_id,
                        created,
                        &req.model,
                        Some(&payload),
                        Some("assistant"),
                        None,
                        None,
                        &mut responses_started,
                    ),
                )
                .await
                {
                    return;
                }
            }
            finish_healthy_stream(
                &tx,
                guard,
                &req,
                &req_id,
                created,
                prompt_tokens,
                tokens,
                "stop",
                &mut responses_started,
            )
            .await;
        }

        ResolvedBehavior::SlowTtft {
            ttft_ms,
            after_headers,
        } => {
            if after_headers && !sleep_or_disconnect(&state, &tx, ttft_ms).await {
                return;
            }
            let payload = json!({
                "model": req.model,
                "request_id": req_id,
                "ttft_ms": started_at.elapsed().as_millis() as u64,
                "configured_ttft_ms": ttft_ms,
                "status": "completed",
            })
            .to_string();
            guard.note_first_token();
            guard.note_tokens(1);
            if !send_frame(
                &tx,
                emit_delta(
                    req.surface,
                    &req_id,
                    created,
                    &req.model,
                    Some(&payload),
                    Some("assistant"),
                    None,
                    None,
                    &mut responses_started,
                ),
            )
            .await
            {
                return;
            }
            finish_healthy_stream(
                &tx,
                guard,
                &req,
                &req_id,
                created,
                prompt_tokens,
                1,
                "stop",
                &mut responses_started,
            )
            .await;
        }

        ResolvedBehavior::SlowSse {
            interval_ms,
            token_count,
        } => {
            for idx in 1..=token_count {
                if idx > 1 && !sleep_or_disconnect(&state, &tx, interval_ms).await {
                    return;
                }
                let piece = format!("tok_{idx:03} ");
                guard.note_first_token();
                guard.note_tokens(1);
                let role = (idx == 1).then_some("assistant");
                if !send_frame(
                    &tx,
                    emit_delta(
                        req.surface,
                        &req_id,
                        created,
                        &req.model,
                        Some(&piece),
                        role,
                        None,
                        None,
                        &mut responses_started,
                    ),
                )
                .await
                {
                    return;
                }
            }
            finish_healthy_stream(
                &tx,
                guard,
                &req,
                &req_id,
                created,
                prompt_tokens,
                u64::from(token_count),
                "stop",
                &mut responses_started,
            )
            .await;
        }

        ResolvedBehavior::MidStreamDrop { chunks } => {
            for idx in 1..=chunks {
                guard.note_first_token();
                guard.note_tokens(1);
                let piece = format!("partial_{idx:02} ");
                let role = (idx == 1).then_some("assistant");
                if !send_frame(
                    &tx,
                    emit_delta(
                        req.surface,
                        &req_id,
                        created,
                        &req.model,
                        Some(&piece),
                        role,
                        None,
                        None,
                        &mut responses_started,
                    ),
                )
                .await
                {
                    return;
                }
                // Fault-fixture pause: Hyper coalesces back-to-back channel frames in a single poll,
                // so yielding 15 ms flushes each SSE chunk onto the TCP wire before aborting.
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
            if tx
                .send(Err(io::Error::new(
                    io::ErrorKind::ConnectionReset,
                    "mesh-dev injected mid-stream drop",
                )))
                .await
                .is_ok()
            {
                guard.finish(HttpOutcome::MidStreamDrop);
            }
        }

        ResolvedBehavior::MalformedSse => {
            guard.note_first_token();
            guard.note_tokens(1);
            if !send_frame(
                &tx,
                emit_delta(
                    req.surface,
                    &req_id,
                    created,
                    &req.model,
                    Some("before-corruption "),
                    Some("assistant"),
                    None,
                    None,
                    &mut responses_started,
                ),
            )
            .await
            {
                return;
            }
            if !send_frame(&tx, "data: {not-valid-json\n\n".to_string()).await {
                return;
            }
            if !send_frame(
                &tx,
                "data: {\"choices\":[{\"delta\":{\"content\":\"cut".to_string(),
            )
            .await
            {
                return;
            }
            guard.finish(HttpOutcome::MalformedSse);
        }

        ResolvedBehavior::ToolCallEdge { raw_tag_mode } => {
            let mut emitted_tokens = 0u64;
            let finish_reason = if raw_tag_mode || req.surface != ApiSurface::ChatCompletions {
                let chunks = tool_call_edge::raw_tag_chunks();
                for (idx, chunk) in chunks.iter().enumerate() {
                    guard.note_first_token();
                    guard.note_tokens(1);
                    emitted_tokens += 1;
                    let role = (idx == 0).then_some("assistant");
                    if !send_frame(
                        &tx,
                        emit_delta(
                            req.surface,
                            &req_id,
                            created,
                            &req.model,
                            Some(chunk),
                            role,
                            None,
                            None,
                            &mut responses_started,
                        ),
                    )
                    .await
                    {
                        return;
                    }
                }
                "stop"
            } else {
                for (idx, frag) in tool_call_edge::THINK_CHUNKS.iter().enumerate() {
                    guard.note_first_token();
                    guard.note_tokens(1);
                    emitted_tokens += 1;
                    let role = (idx == 0).then_some("assistant");
                    if !send_frame(
                        &tx,
                        emit_delta(
                            req.surface,
                            &req_id,
                            created,
                            &req.model,
                            Some(frag),
                            role,
                            None,
                            None,
                            &mut responses_started,
                        ),
                    )
                    .await
                    {
                        return;
                    }
                }
                for (idx, arg_frag) in tool_call_edge::TOOL_ARG_CHUNKS.iter().enumerate() {
                    guard.note_tokens(1);
                    emitted_tokens += 1;
                    let tc = if idx == 0 {
                        json!([{
                            "index": 0,
                            "id": tool_call_edge::TOOL_CALL_ID,
                            "type": "function",
                            "function": {
                                "name": tool_call_edge::TOOL_NAME,
                                "arguments": arg_frag,
                            }
                        }])
                    } else {
                        json!([{
                            "index": 0,
                            "function": {
                                "arguments": arg_frag,
                            }
                        }])
                    };
                    if !send_frame(
                        &tx,
                        emit_delta(
                            req.surface,
                            &req_id,
                            created,
                            &req.model,
                            None,
                            None,
                            Some(tc),
                            None,
                            &mut responses_started,
                        ),
                    )
                    .await
                    {
                        return;
                    }
                }
                "tool_calls"
            };
            finish_healthy_stream(
                &tx,
                guard,
                &req,
                &req_id,
                created,
                prompt_tokens,
                emitted_tokens,
                finish_reason,
                &mut responses_started,
            )
            .await;
        }

        ResolvedBehavior::MemProbe { hold_ms } => {
            let mode = state.defaults.gpu_probe;
            let before = match initial_mem_probe {
                Some(snap) => snap,
                None => tokio::task::spawn_blocking(move || probe_memory(mode))
                    .await
                    .unwrap_or_else(|_| probe_memory(mode)),
            };
            guard.note_first_token();
            guard.note_tokens(1);
            let mut emitted = 1u64;
            let first_text = if hold_ms > 0 {
                json!({"phase": "before", "hold_ms": hold_ms, "probe": before}).to_string()
            } else {
                serde_json::to_string(&before).unwrap_or_else(|_| "{}".to_string())
            };
            if !send_frame(
                &tx,
                emit_delta(
                    req.surface,
                    &req_id,
                    created,
                    &req.model,
                    Some(&first_text),
                    Some("assistant"),
                    None,
                    None,
                    &mut responses_started,
                ),
            )
            .await
            {
                return;
            }
            if hold_ms > 0 {
                if !sleep_or_disconnect(&state, &tx, hold_ms).await {
                    return;
                }
                let after = tokio::task::spawn_blocking(move || probe_memory(mode))
                    .await
                    .unwrap_or_else(|_| probe_memory(mode));
                guard.note_tokens(1);
                emitted += 1;
                let second_text = format!("\n{}", json!({"phase": "after", "probe": after}));
                if !send_frame(
                    &tx,
                    emit_delta(
                        req.surface,
                        &req_id,
                        created,
                        &req.model,
                        Some(&second_text),
                        None,
                        None,
                        None,
                        &mut responses_started,
                    ),
                )
                .await
                {
                    return;
                }
            }
            finish_healthy_stream(
                &tx,
                guard,
                &req,
                &req_id,
                created,
                prompt_tokens,
                emitted,
                "stop",
                &mut responses_started,
            )
            .await;
        }

        ResolvedBehavior::PartialGpu { gpu_ms, tail_ms } => {
            if gpu_ms > 0 && !sleep_or_disconnect(&state, &tx, gpu_ms).await {
                return;
            }
            guard.note_first_token();
            guard.note_tokens(1);
            let mut emitted = 1u64;
            let first_text = json!({"phase": "gpu_released", "gpu_ms": gpu_ms}).to_string();
            if !send_frame(
                &tx,
                emit_delta(
                    req.surface,
                    &req_id,
                    created,
                    &req.model,
                    Some(&first_text),
                    Some("assistant"),
                    None,
                    None,
                    &mut responses_started,
                ),
            )
            .await
            {
                return;
            }
            if tail_ms > 0 && !sleep_or_disconnect(&state, &tx, tail_ms).await {
                return;
            }
            guard.note_tokens(1);
            emitted += 1;
            let second_text = format!(
                "\n{}",
                json!({"phase": "tail_complete", "tail_ms": tail_ms, "gpu_active": false})
            );
            if !send_frame(
                &tx,
                emit_delta(
                    req.surface,
                    &req_id,
                    created,
                    &req.model,
                    Some(&second_text),
                    None,
                    None,
                    None,
                    &mut responses_started,
                ),
            )
            .await
            {
                return;
            }
            finish_healthy_stream(
                &tx,
                guard,
                &req,
                &req_id,
                created,
                prompt_tokens,
                emitted,
                "stop",
                &mut responses_started,
            )
            .await;
        }

        ResolvedBehavior::EnvProbe => {
            let payload = serde_json::to_string(&probe_env()).unwrap_or_else(|_| "{}".to_string());
            guard.note_first_token();
            guard.note_tokens(1);
            if !send_frame(
                &tx,
                emit_delta(
                    req.surface,
                    &req_id,
                    created,
                    &req.model,
                    Some(&payload),
                    Some("assistant"),
                    None,
                    None,
                    &mut responses_started,
                ),
            )
            .await
            {
                return;
            }
            finish_healthy_stream(
                &tx,
                guard,
                &req,
                &req_id,
                created,
                prompt_tokens,
                1,
                "stop",
                &mut responses_started,
            )
            .await;
        }

        ResolvedBehavior::HttpError { .. } => unreachable!("handled before streaming"),
    }
}
