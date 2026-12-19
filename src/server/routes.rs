//! Axum HTTP handlers for `/v1/models`, `/v1/chat/completions`, `/v1/completions`,
//! `/v1/responses`, and `/health`.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use axum::Json;
use axum::extract::State;
use axum::http::header::RETRY_AFTER;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use serde_json::{Value, json};

use crate::faults::HttpFaultMode;
use crate::inspector::{HttpOutcome, HttpRequestRecord, unix_now_ms};
use crate::models::{MODEL_ECHO, ResolvedBehavior, resolve_behavior};
use crate::server::AppState;
use crate::server::non_streaming::handle_non_streaming;
use crate::server::openai::{
    ApiSurface, ChatCompletionRequest, CompletionRequest, ResponsesRequest, capture_headers,
    content_value_to_string, estimate_tokens, extract_chat_prompt, openai_error_json,
};
use crate::server::streaming::handle_streaming;

pub(super) struct NormalizedRequest {
    pub surface: ApiSurface,
    pub model: String,
    pub prompt_text: String,
    pub message_count: usize,
    pub stream: bool,
    pub max_tokens: Option<u32>,
    pub include_usage: bool,
}

pub async fn health(State(state): State<AppState>) -> impl IntoResponse {
    let loading_remaining_ms = state.faults.loading_remaining_ms();
    let loading = loading_remaining_ms > 0;
    (
        StatusCode::OK,
        Json(json!({
            "status": if loading { "loading" } else { "ok" },
            "loading": loading,
            "loading_remaining_ms": loading_remaining_ms,
            "plugin": "mesh-dev",
            "instance_id": state.faults.instance_id(),
            "pid": state.faults.pid(),
            "models": if loading { 0 } else { state.enabled_models.len() },
            "max_concurrency": state.max_concurrency,
        })),
    )
}

pub async fn unload(State(state): State<AppState>) -> Response {
    if let Some(reason) = state.faults.keep_memory_reason() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({
                "unloaded": false,
                "reason": reason,
                "error": {
                    "message": reason,
                    "type": "server_error",
                    "code": "memory_retained",
                },
            })),
        )
            .into_response();
    }
    let unload_count = state.record_unload();
    (
        StatusCode::OK,
        Json(json!({
            "unloaded": true,
            "unload_count": unload_count,
        })),
    )
        .into_response()
}

pub async fn list_models(State(state): State<AppState>) -> Response {
    let loading_remaining_ms = state.faults.loading_remaining_ms();
    if loading_remaining_ms > 0 {
        return error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            &format!("mesh-dev loading ({loading_remaining_ms}ms remaining)"),
            "server_error",
            "loading",
            Some(1),
        );
    }

    match state.faults.http_fault() {
        HttpFaultMode::Ok => {}
        HttpFaultMode::Models503 { detail } => {
            return error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                &detail,
                "server_error",
                "models_probe_fault",
                Some(1),
            );
        }
        HttpFaultMode::ModelsEmpty => {
            return (
                StatusCode::OK,
                Json(json!({
                    "object": "list",
                    "data": [],
                })),
            )
                .into_response();
        }
        HttpFaultMode::ModelsHang { hang_ms } => {
            let _ = sleep_interruptible(&state, hang_ms).await;
            if state.is_shutting_down() {
                return error_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "mesh-dev shutting down",
                    "server_error",
                    "shutting_down",
                    None,
                );
            }
        }
    }

    let created = unix_now_ms() / 1000;
    let entry = |id: &str| {
        let mut entry = json!({
            "id": id,
            "object": "model",
            "created": created,
            "owned_by": "mesh-dev",
            "availability": "ready",
            "workload_class": "causal_generation",
        });
        if let Some(size) = state.model_sizes_b.get(id) {
            entry["parameter_count_b"] = json!(size);
        }
        entry
    };
    let mut data: Vec<Value> = state.enabled_models.iter().map(|id| entry(id)).collect();
    for m in state.prepared_models() {
        if !state.enabled_models.iter().any(|id| id == &m.advertised_id) {
            data.push(entry(&m.advertised_id));
        }
    }

    (
        StatusCode::OK,
        Json(json!({
            "object": "list",
            "data": data,
        })),
    )
        .into_response()
}

/// The model list of the optional `transcription_v1` endpoint (`--transcription-endpoint`).
pub async fn list_transcription_models() -> Response {
    (
        StatusCode::OK,
        Json(json!({
            "object": "list",
            "data": [{
                "id": TRANSCRIPTION_MODEL_ID,
                "object": "model",
                "created": unix_now_ms() / 1000,
                "owned_by": "mesh-dev",
                "availability": "ready",
                "workload_class": "speech_recognition",
            }],
        })),
    )
        .into_response()
}

pub const TRANSCRIPTION_MODEL_ID: &str = "dev/transcribe";

fn default_model_if_empty(state: &AppState, model: String) -> String {
    if model.trim().is_empty() {
        state
            .enabled_models
            .first()
            .cloned()
            .unwrap_or_else(|| MODEL_ECHO.to_string())
    } else {
        model
    }
}

pub async fn chat_completions(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<ChatCompletionRequest>,
) -> Response {
    if req.messages.is_empty() || req.messages.iter().any(|m| m.role.trim().is_empty()) {
        return error_response(
            StatusCode::BAD_REQUEST,
            "messages must be non-empty and every message must specify a non-empty role",
            "invalid_request_error",
            "invalid_messages",
            None,
        );
    }
    let prompt_text = extract_chat_prompt(&req.messages);
    let model = default_model_if_empty(&state, req.model);
    let norm = NormalizedRequest {
        surface: ApiSurface::ChatCompletions,
        model,
        prompt_text,
        message_count: req.messages.len(),
        stream: req.stream,
        max_tokens: req.max_completion_tokens.or(req.max_tokens),
        include_usage: req.stream_options.as_ref().is_some_and(|o| o.include_usage),
    };
    handle_inference(state, headers, norm).await
}

pub async fn completions(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<CompletionRequest>,
) -> Response {
    let message_count = match &req.prompt {
        Value::Array(items) => items.len().max(1),
        _ => 1,
    };
    let prompt_text = content_value_to_string(&req.prompt);
    let model = default_model_if_empty(&state, req.model);
    let norm = NormalizedRequest {
        surface: ApiSurface::Completions,
        model,
        prompt_text,
        message_count,
        stream: req.stream,
        max_tokens: req.max_tokens,
        include_usage: req.stream_options.as_ref().is_some_and(|o| o.include_usage),
    };
    handle_inference(state, headers, norm).await
}

pub async fn responses(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<ResponsesRequest>,
) -> Response {
    let prompt_text = content_value_to_string(&req.input);
    let model = default_model_if_empty(&state, req.model);
    let norm = NormalizedRequest {
        surface: ApiSurface::Responses,
        model,
        prompt_text,
        message_count: 1,
        stream: req.stream,
        max_tokens: req.max_output_tokens,
        include_usage: false,
    };
    handle_inference(state, headers, norm).await
}

async fn handle_inference(state: AppState, headers: HeaderMap, req: NormalizedRequest) -> Response {
    let started_at = Instant::now();
    let timestamp_unix_ms = unix_now_ms();
    let seq = state.inspector.begin_http_request();
    let captured_headers = capture_headers(&headers);
    let prompt_preview = (!req.prompt_text.is_empty()).then(|| truncate_preview(&req.prompt_text));

    // Acquire concurrency permit synchronously BEFORE returning any `200 OK` SSE headers.
    let permit = match state.permits.clone().try_acquire_owned() {
        Ok(permit) => permit,
        Err(_) => {
            state.inspector.finish_http_request(HttpRequestRecord {
                seq,
                timestamp_unix_ms,
                endpoint: req.surface.path().to_string(),
                model: req.model.clone(),
                stream: req.stream,
                headers: captured_headers,
                http_status: 503,
                ttft_ms: None,
                duration_ms: started_at.elapsed().as_millis() as u64,
                tokens_emitted: 0,
                outcome: HttpOutcome::Backpressure503,
                prompt_preview,
                override_applied: None,
            });
            return error_response(
                StatusCode::SERVICE_UNAVAILABLE,
                "mesh-dev concurrency limit reached",
                "server_error",
                "queue_full",
                Some(1),
            );
        }
    };

    if !state.is_model_supported(&req.model) {
        drop(permit);
        state.inspector.finish_http_request(HttpRequestRecord {
            seq,
            timestamp_unix_ms,
            endpoint: req.surface.path().to_string(),
            model: req.model.clone(),
            stream: req.stream,
            headers: captured_headers,
            http_status: 404,
            ttft_ms: None,
            duration_ms: started_at.elapsed().as_millis() as u64,
            tokens_emitted: 0,
            outcome: HttpOutcome::InjectedError,
            prompt_preview,
            override_applied: None,
        });
        return error_response(
            StatusCode::NOT_FOUND,
            &format!("unknown mesh-dev model '{}'", req.model),
            "invalid_request_error",
            "model_not_found",
            None,
        );
    }

    state.ensure_simulated_ram();

    let active_override = state.faults.take_model_override(&req.model);
    let override_applied = active_override
        .as_ref()
        .map(|ov| format!("{:?}", ov.behavior));
    let behavior = resolve_behavior(
        &req.model,
        &req.prompt_text,
        req.max_tokens,
        &headers,
        &state.defaults,
        active_override.as_ref(),
    );

    if let ResolvedBehavior::HttpError {
        status,
        err_type,
        code,
        message,
        retry_after,
    } = behavior
    {
        drop(permit);
        state.inspector.finish_http_request(HttpRequestRecord {
            seq,
            timestamp_unix_ms,
            endpoint: req.surface.path().to_string(),
            model: req.model.clone(),
            stream: req.stream,
            headers: captured_headers,
            http_status: status,
            ttft_ms: None,
            duration_ms: started_at.elapsed().as_millis() as u64,
            tokens_emitted: 0,
            outcome: HttpOutcome::InjectedError,
            prompt_preview,
            override_applied,
        });
        let http_status = StatusCode::from_u16(status).unwrap_or(StatusCode::SERVICE_UNAVAILABLE);
        return error_response(http_status, &message, err_type, code, retry_after);
    }

    let req_id = format!("meshdev-{seq}");
    let created = timestamp_unix_ms / 1000;
    let prompt_tokens = estimate_tokens(&req.prompt_text);

    if !req.stream {
        return handle_non_streaming(
            state,
            permit,
            req,
            behavior,
            seq,
            req_id,
            created,
            timestamp_unix_ms,
            started_at,
            captured_headers,
            prompt_preview,
            override_applied,
            prompt_tokens,
        )
        .await;
    }

    handle_streaming(
        state,
        permit,
        req,
        behavior,
        seq,
        req_id,
        created,
        timestamp_unix_ms,
        started_at,
        captured_headers,
        prompt_preview,
        override_applied,
        prompt_tokens,
    )
    .await
}

pub(super) fn build_echo_payload(
    state: &AppState,
    req: &NormalizedRequest,
    req_id: &str,
    timestamp_unix_ms: u64,
    started_at: Instant,
    headers: &BTreeMap<String, String>,
) -> Value {
    json!({
        "model": req.model,
        "endpoint": req.surface.path(),
        "stream": req.stream,
        "request_id": req_id,
        "received_at_unix_ms": timestamp_unix_ms,
        "elapsed_ms": started_at.elapsed().as_millis() as u64,
        "prompt": req.prompt_text,
        "message_count": req.message_count,
        "headers": headers,
        "plugin_pid": state.faults.pid(),
        "plugin_instance_id": state.faults.instance_id(),
    })
}

pub(super) fn error_response(
    status: StatusCode,
    message: &str,
    err_type: &str,
    code: &str,
    retry_after: Option<u64>,
) -> Response {
    let mut resp = (status, Json(openai_error_json(message, err_type, code))).into_response();
    if let Some(secs) = retry_after
        && let Ok(val) = HeaderValue::from_str(&secs.to_string())
    {
        resp.headers_mut().insert(RETRY_AFTER, val);
    }
    resp
}

pub(super) async fn sleep_interruptible(state: &AppState, duration_ms: Option<u64>) -> bool {
    if state.is_shutting_down() {
        return false;
    }
    match duration_ms {
        Some(0) => true,
        Some(ms) => tokio::select! {
            biased;
            _ = state.shutdown_notified() => false,
            _ = tokio::time::sleep(Duration::from_millis(ms)) => !state.is_shutting_down(),
        },
        None => {
            state.shutdown_notified().await;
            false
        }
    }
}

fn truncate_preview(input: &str) -> String {
    const MAX_CHARS: usize = 160;
    let mut chars = input.chars();
    let preview: String = chars.by_ref().take(MAX_CHARS).collect();
    if chars.next().is_some() {
        format!("{preview}...")
    } else {
        preview
    }
}
