//! Embedded OpenAI-compatible HTTP server (`127.0.0.1:0` in plugin mode or configurable in `serve` mode).

pub mod non_streaming;
pub mod openai;
pub mod routes;
pub mod streaming;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, RwLock as StdRwLock};

use anyhow::Result;
use axum::Router;
use axum::body::Body;
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::StatusCode;
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use tokio::net::TcpListener;
use tokio::sync::{Notify, Semaphore};

/// Maximum accepted HTTP request body size (4 MiB) to protect the `< 5 MB` dev plugin from OOM.
pub const MAX_HTTP_BODY_BYTES: usize = 4 * 1024 * 1024;
pub const WORKER_TOKEN_HEADER: &str = "x-mesh-dev-worker-token";

use crate::capabilities::constant_time_eq;
use crate::faults::FaultController;
use crate::inspector::Inspector;
use crate::managed_models::PreparedManagedModel;
use crate::models::{ModelDefaults, parse_dynamic_model};

#[derive(Clone)]
pub struct AppState {
    pub enabled_models: Vec<String>,
    pub allow_dynamic_models: bool,
    pub max_concurrency: usize,
    pub defaults: ModelDefaults,
    pub faults: FaultController,
    pub inspector: Inspector,
    pub permits: Arc<Semaphore>,
    pub simulate_ram_mb: usize,
    /// Sizes advertised as `parameter_count_b` in `/v1/models`, by model id.
    pub model_sizes_b: BTreeMap<String, f64>,
    prepared_models: Arc<StdRwLock<Vec<PreparedManagedModel>>>,
    unload_count: Arc<AtomicU64>,
    simulated_ram: Arc<StdMutex<Vec<u8>>>,
    shutdown: Arc<AtomicBool>,
    shutdown_notify: Arc<Notify>,
}

impl AppState {
    pub fn new(
        enabled_models: Vec<String>,
        allow_dynamic_models: bool,
        defaults: ModelDefaults,
        max_concurrency: usize,
        faults: FaultController,
        inspector: Inspector,
    ) -> Self {
        Self::with_simulated_ram(
            enabled_models,
            allow_dynamic_models,
            defaults,
            max_concurrency,
            faults,
            inspector,
            0,
        )
    }

    pub fn with_simulated_ram(
        enabled_models: Vec<String>,
        allow_dynamic_models: bool,
        defaults: ModelDefaults,
        max_concurrency: usize,
        faults: FaultController,
        inspector: Inspector,
        simulate_ram_mb: usize,
    ) -> Self {
        let max_concurrency = max_concurrency.max(1);
        Self {
            enabled_models,
            allow_dynamic_models,
            max_concurrency,
            defaults,
            faults,
            inspector,
            permits: Arc::new(Semaphore::new(max_concurrency)),
            simulate_ram_mb,
            model_sizes_b: BTreeMap::new(),
            prepared_models: Arc::new(StdRwLock::new(Vec::new())),
            unload_count: Arc::new(AtomicU64::new(0)),
            simulated_ram: Arc::new(StdMutex::new(Vec::new())),
            shutdown: Arc::new(AtomicBool::new(false)),
            shutdown_notify: Arc::new(Notify::new()),
        }
    }

    pub fn set_prepared_models(&self, models: Vec<PreparedManagedModel>) {
        if let Ok(mut guard) = self.prepared_models.write() {
            *guard = models;
        }
    }

    pub fn prepared_models(&self) -> Vec<PreparedManagedModel> {
        self.prepared_models
            .read()
            .map(|g| g.clone())
            .unwrap_or_default()
    }

    pub fn is_model_supported(&self, model: &str) -> bool {
        self.enabled_models.iter().any(|m| m == model)
            || self
                .prepared_models
                .read()
                .map(|g| g.iter().any(|m| m.advertised_id == model))
                .unwrap_or(false)
            || (self.allow_dynamic_models && parse_dynamic_model(model).is_some())
    }

    pub fn ensure_simulated_ram(&self) {
        if self.simulate_ram_mb == 0 {
            return;
        }
        let Ok(mut buf) = self.simulated_ram.lock() else {
            return;
        };
        if buf.is_empty() {
            let bytes = self.simulate_ram_mb.saturating_mul(1024 * 1024);
            buf.resize(bytes, 0);
            // Touch one byte per 4 KiB page so OS resident RSS reflects the allocation.
            for idx in (0..buf.len()).step_by(4096) {
                buf[idx] = 1;
            }
        }
    }

    pub fn record_unload(&self) -> u64 {
        if let Ok(mut buf) = self.simulated_ram.lock() {
            buf.clear();
            buf.shrink_to_fit();
        }
        self.unload_count.fetch_add(1, Ordering::Relaxed) + 1
    }

    pub fn unload_count(&self) -> u64 {
        self.unload_count.load(Ordering::Relaxed)
    }

    pub fn request_shutdown(&self) {
        self.shutdown.store(true, Ordering::SeqCst);
        self.shutdown_notify.notify_waiters();
    }

    pub fn is_shutting_down(&self) -> bool {
        self.shutdown.load(Ordering::SeqCst)
    }

    pub async fn shutdown_notified(&self) {
        let notified = self.shutdown_notify.notified();
        if self.is_shutting_down() {
            return;
        }
        notified.await;
    }
}

pub fn build_router(state: AppState) -> Router {
    build_router_with_api_key(state, None)
}

pub fn build_router_with_api_key(state: AppState, api_key: Option<String>) -> Router {
    let api = Router::new()
        .route("/v1/models", get(routes::list_models))
        .route(
            "/transcription/v1/models",
            get(routes::list_transcription_models),
        )
        .route("/v1/unload", post(routes::unload))
        .route("/v1/chat/completions", post(routes::chat_completions))
        .route("/v1/completions", post(routes::completions))
        .route("/v1/responses", post(routes::responses));

    let api = if let Some(expected) = api_key {
        let expected = Arc::new(expected);
        api.layer(middleware::from_fn_with_state(
            expected,
            require_bearer_auth,
        ))
    } else {
        api
    };

    Router::new()
        .route("/health", get(routes::health))
        .merge(api)
        .layer(DefaultBodyLimit::max(MAX_HTTP_BODY_BYTES))
        .with_state(state)
}

pub fn build_router_with_token(state: AppState, token: String) -> Router {
    let expected = Arc::new(token);
    build_router(state).layer(middleware::from_fn_with_state(
        expected,
        require_worker_token,
    ))
}

async fn require_bearer_auth(
    State(expected): State<Arc<String>>,
    req: Request<Body>,
    next: Next,
) -> Response {
    let authorized = req
        .headers()
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.split_once(' '))
        .is_some_and(|(scheme, tok)| {
            scheme.eq_ignore_ascii_case("Bearer")
                && constant_time_eq(tok.as_bytes(), expected.as_bytes())
        });
    if !authorized {
        return (
            StatusCode::UNAUTHORIZED,
            axum::Json(openai::openai_error_json(
                "invalid or missing Bearer API key",
                "invalid_request_error",
                "unauthorized",
            )),
        )
            .into_response();
    }
    next.run(req).await
}

async fn require_worker_token(
    State(expected): State<Arc<String>>,
    req: Request<Body>,
    next: Next,
) -> Response {
    let authorized = req
        .headers()
        .get(WORKER_TOKEN_HEADER)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|tok| constant_time_eq(tok.as_bytes(), expected.as_bytes()));
    if !authorized {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    next.run(req).await
}

pub async fn serve_with_state(listener: TcpListener, state: AppState) -> Result<()> {
    serve_with_state_and_api_key(listener, state, None).await
}

pub async fn serve_with_state_and_api_key(
    listener: TcpListener,
    state: AppState,
    api_key: Option<String>,
) -> Result<()> {
    let shutdown_state = state.clone();
    let app = build_router_with_api_key(state, api_key);
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            shutdown_state.shutdown_notified().await;
        })
        .await?;
    Ok(())
}

pub async fn serve_with_state_and_token(
    listener: TcpListener,
    state: AppState,
    token: String,
) -> Result<()> {
    let shutdown_state = state.clone();
    let app = build_router_with_token(state, token);
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            shutdown_state.shutdown_notified().await;
        })
        .await?;
    Ok(())
}
