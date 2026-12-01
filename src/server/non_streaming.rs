//! Non-streaming OpenAI inference response builder.

use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use axum::Json;
use axum::body::Body;
use axum::http::header::CONTENT_TYPE;
use axum::http::{HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use serde_json::{Value, json};
use tokio::sync::{OwnedSemaphorePermit, mpsc};
use tokio_stream::wrappers::ReceiverStream;

use crate::env_probe::probe_env;
use crate::inspector::{HttpOutcome, HttpRequestRecord, Inspector};
use crate::mem_probe::probe_memory;
use crate::models::{ResolvedBehavior, tool_call_edge};
use crate::server::AppState;
use crate::server::openai::{
    ApiSurface, TokenUsage, chat_completion_json, responses_json, text_completion_json,
};
use crate::server::routes::{
    NormalizedRequest, build_echo_payload, error_response, sleep_interruptible,
};

struct NonStreamCancelGuard {
    completed: Arc<AtomicBool>,
    inspector: Inspector,
    seq: u64,
    endpoint: &'static str,
    model: String,
    headers: BTreeMap<String, String>,
    prompt_preview: Option<String>,
    override_applied: Option<String>,
    started_at: Instant,
    timestamp_unix_ms: u64,
}

impl Drop for NonStreamCancelGuard {
    fn drop(&mut self) {
        if !self.completed.load(Ordering::Acquire) {
            self.inspector.finish_http_request(HttpRequestRecord {
                seq: self.seq,
                timestamp_unix_ms: self.timestamp_unix_ms,
                endpoint: self.endpoint.to_string(),
                model: self.model.clone(),
                stream: false,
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

#[expect(
    clippy::too_many_arguments,
    reason = "non-streaming handler forwards full fault and request context"
)]
pub(super) async fn handle_non_streaming(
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
    let completed = Arc::new(AtomicBool::new(false));
    let _cancel_guard = NonStreamCancelGuard {
        completed: completed.clone(),
        inspector: state.inspector.clone(),
        seq,
        endpoint: req.surface.path(),
        model: req.model.clone(),
        headers: captured_headers.clone(),
        prompt_preview: prompt_preview.clone(),
        override_applied: override_applied.clone(),
        started_at,
        timestamp_unix_ms,
    };

    let shutdown_503 = |detail: &str| -> Response {
        completed.store(true, Ordering::Release);
        state.inspector.finish_http_request(HttpRequestRecord {
            seq,
            timestamp_unix_ms,
            endpoint: req.surface.path().to_string(),
            model: req.model.clone(),
            stream: false,
            headers: captured_headers.clone(),
            http_status: 503,
            ttft_ms: None,
            duration_ms: started_at.elapsed().as_millis() as u64,
            tokens_emitted: 0,
            outcome: HttpOutcome::InjectedError,
            prompt_preview: prompt_preview.clone(),
            override_applied: override_applied.clone(),
        });
        error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            detail,
            "server_error",
            "shutting_down",
            None,
        )
    };

    let mut extra_headers: Vec<(HeaderName, HeaderValue)> = Vec::new();
    let mut tool_calls: Option<Value> = None;
    let mut finish_reason = "stop";
    let mut outcome = HttpOutcome::Completed;

    let content = match behavior {
        ResolvedBehavior::Echo {
            delay_ms,
            token_delay_ms,
        } => {
            let total_delay = delay_ms.saturating_add(token_delay_ms);
            if total_delay > 0 && !sleep_interruptible(&state, Some(total_delay)).await {
                drop(permit);
                return shutdown_503("mesh-dev shutting down");
            }
            build_echo_payload(
                &state,
                &req,
                &req_id,
                timestamp_unix_ms,
                started_at,
                &captured_headers,
            )
            .to_string()
        }
        ResolvedBehavior::SlowTtft { ttft_ms, .. } => {
            if !sleep_interruptible(&state, Some(ttft_ms)).await {
                drop(permit);
                return shutdown_503("mesh-dev shutting down during TTFT wait");
            }
            json!({
                "model": req.model,
                "request_id": req_id,
                "ttft_ms": started_at.elapsed().as_millis() as u64,
                "configured_ttft_ms": ttft_ms,
                "status": "completed",
            })
            .to_string()
        }
        ResolvedBehavior::SlowSse {
            interval_ms,
            token_count,
        } => {
            let mut parts = Vec::with_capacity(token_count as usize);
            for idx in 1..=token_count {
                if !sleep_interruptible(&state, Some(interval_ms)).await {
                    drop(permit);
                    return shutdown_503("mesh-dev shutting down during slow generation");
                }
                parts.push(format!("tok_{idx:03}"));
            }
            parts.join(" ")
        }
        ResolvedBehavior::MidStreamDrop { .. } => {
            // In non-streaming mode, simulate an aborted body transfer via streaming body error.
            // Yield briefly before sending the error so Hyper flushes the JSON prefix onto the
            // TCP wire instead of coalescing both frames into a single initial poll.
            completed.store(true, Ordering::Release);
            let (tx, rx) = mpsc::channel::<io::Result<Bytes>>(2);
            tokio::spawn(async move {
                if tx
                    .send(Ok(Bytes::from_static(br#"{"id":"partial","choices":[{"#)))
                    .await
                    .is_err()
                {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
                let _ = tx
                    .send(Err(io::Error::new(
                        io::ErrorKind::ConnectionReset,
                        "mesh-dev injected mid-stream drop",
                    )))
                    .await;
            });
            drop(permit);
            state.inspector.finish_http_request(HttpRequestRecord {
                seq,
                timestamp_unix_ms,
                endpoint: req.surface.path().to_string(),
                model: req.model.clone(),
                stream: false,
                headers: captured_headers,
                http_status: 200,
                ttft_ms: Some(started_at.elapsed().as_millis() as u64),
                duration_ms: started_at.elapsed().as_millis() as u64,
                tokens_emitted: 0,
                outcome: HttpOutcome::MidStreamDrop,
                prompt_preview,
                override_applied,
            });
            return Response::builder()
                .status(StatusCode::OK)
                .header(CONTENT_TYPE, "application/json")
                .body(Body::from_stream(ReceiverStream::new(rx)))
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
        }
        ResolvedBehavior::MalformedSse => {
            outcome = HttpOutcome::MalformedSse;
            "data: {malformed-non-stream-fallback".to_string()
        }
        ResolvedBehavior::ToolCallEdge { raw_tag_mode } => {
            if raw_tag_mode || req.surface != ApiSurface::ChatCompletions {
                tool_call_edge::raw_tag_chunks().concat()
            } else {
                tool_calls = Some(tool_call_edge::non_streaming_tool_calls());
                finish_reason = "tool_calls";
                tool_call_edge::full_think_content()
            }
        }
        ResolvedBehavior::MemProbe { hold_ms } => {
            let mode = state.defaults.gpu_probe;
            let before = tokio::task::spawn_blocking(move || probe_memory(mode))
                .await
                .unwrap_or_else(|_| probe_memory(mode));
            if let Some(kb) = before.mem_available_kb
                && let Ok(val) = HeaderValue::from_str(&kb.to_string())
            {
                extra_headers.push((HeaderName::from_static("x-mesh-dev-mem-available-kb"), val));
            }
            if hold_ms > 0 {
                if !sleep_interruptible(&state, Some(hold_ms)).await {
                    drop(permit);
                    return shutdown_503("mesh-dev shutting down during mem-probe hold");
                }
                let after = tokio::task::spawn_blocking(move || probe_memory(mode))
                    .await
                    .unwrap_or_else(|_| probe_memory(mode));
                json!({
                    "phase": "hold_complete",
                    "hold_ms": hold_ms,
                    "before": before,
                    "after": after,
                    "self_rss_kb": after.self_rss_kb,
                    "mem_available_kb": after.mem_available_kb,
                })
                .to_string()
            } else {
                serde_json::to_string(&before).unwrap_or_else(|_| "{}".to_string())
            }
        }
        ResolvedBehavior::PartialGpu { gpu_ms, tail_ms } => {
            if gpu_ms > 0 && !sleep_interruptible(&state, Some(gpu_ms)).await {
                drop(permit);
                return shutdown_503("mesh-dev shutting down during partial-gpu active phase");
            }
            if tail_ms > 0 && !sleep_interruptible(&state, Some(tail_ms)).await {
                drop(permit);
                return shutdown_503("mesh-dev shutting down during partial-gpu tail phase");
            }
            json!({
                "phase": "partial_gpu_complete",
                "gpu_ms": gpu_ms,
                "tail_ms": tail_ms,
                "gpu_active_during_tail": false,
            })
            .to_string()
        }
        ResolvedBehavior::EnvProbe => {
            serde_json::to_string(&probe_env()).unwrap_or_else(|_| "{}".to_string())
        }
        ResolvedBehavior::HttpError { .. } => unreachable!("handled before non_streaming"),
    };

    drop(permit);
    completed.store(true, Ordering::Release);

    let elapsed_ms = started_at.elapsed().as_millis() as u64;
    let completion_tokens = crate::server::openai::estimate_tokens(&content).max(1);
    let usage = TokenUsage {
        prompt_tokens,
        completion_tokens,
    };

    state.inspector.finish_http_request(HttpRequestRecord {
        seq,
        timestamp_unix_ms,
        endpoint: req.surface.path().to_string(),
        model: req.model.clone(),
        stream: false,
        headers: captured_headers,
        http_status: 200,
        ttft_ms: Some(elapsed_ms),
        duration_ms: elapsed_ms,
        tokens_emitted: completion_tokens,
        outcome,
        prompt_preview,
        override_applied,
    });

    let body = match req.surface {
        ApiSurface::ChatCompletions => chat_completion_json(
            &req_id,
            created,
            &req.model,
            &content,
            tool_calls,
            finish_reason,
            usage,
        ),
        ApiSurface::Completions => text_completion_json(
            &req_id,
            created,
            &req.model,
            &content,
            finish_reason,
            prompt_tokens,
            completion_tokens,
        ),
        ApiSurface::Responses => responses_json(
            &req_id,
            created,
            &req.model,
            &content,
            prompt_tokens,
            completion_tokens,
        ),
    };

    let mut resp = (StatusCode::OK, Json(body)).into_response();
    for (name, val) in extra_headers {
        resp.headers_mut().insert(name, val);
    }
    resp
}
