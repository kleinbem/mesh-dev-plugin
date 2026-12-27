//! Fault-aware SSE streaming producer task.

use std::collections::BTreeMap;
use std::io;
use std::time::{Duration, Instant};

use bytes::Bytes;
use serde_json::json;
use tokio::sync::mpsc;

use crate::env_probe::probe_env;
use crate::inspector::HttpOutcome;
use crate::mem_probe::{MemorySnapshot, probe_memory};
use crate::models::{ResolvedBehavior, tool_call_edge};
use crate::server::AppState;
use crate::server::openai::{ApiSurface, estimate_tokens};
use crate::server::routes::{NormalizedRequest, build_echo_payload};

use super::CancelOnDrop;
use super::sse::{emit_delta, finish_healthy_stream, send_frame, sleep_or_disconnect};

#[expect(
    clippy::too_many_arguments,
    reason = "streaming handler forwards full fault and SSE context"
)]
pub(super) async fn run_streaming_producer(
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
