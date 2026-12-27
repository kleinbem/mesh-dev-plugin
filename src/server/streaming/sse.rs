//! SSE framing and terminal usage helpers for streaming inference responses.

use std::io;

use bytes::Bytes;
use serde_json::{Value, json};
use tokio::sync::mpsc;

use crate::inspector::HttpOutcome;
use crate::server::AppState;
use crate::server::openai::{
    ApiSurface, SSE_DONE, chat_chunk, chat_usage_chunk, format_sse_json, text_completion_chunk,
};
use crate::server::routes::{NormalizedRequest, sleep_interruptible};

use super::CancelOnDrop;

pub(super) async fn send_frame(tx: &mpsc::Sender<io::Result<Bytes>>, frame: String) -> bool {
    tx.send(Ok(Bytes::from(frame))).await.is_ok()
}

pub(super) async fn sleep_or_disconnect(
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
pub(super) fn emit_delta(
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
pub(super) async fn finish_healthy_stream(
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
