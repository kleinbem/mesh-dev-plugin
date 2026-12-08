//! Opt-in isolated worker subprocess (`--isolated-worker` / hidden `_worker` entrypoint).
//!
//! Spawns a child `mesh-dev _worker` process on demand, proxies `/health` and `/v1/*`
//! over loopback with a CSPRNG per-worker token, and reaps the child synchronously on
//! `POST /v1/unload` (or when `--idle-timeout-secs 0` is set) so 100% of simulated
//! memory and process RSS is returned to the OS kernel.

use std::net::SocketAddr;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use axum::Router;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get, post};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::{Child, Command};
use tokio::sync::{Mutex as AsyncMutex, oneshot};
use uuid::Uuid;

use crate::cli::DevArgs;
use crate::mesh_adapter::build_app_state;
use crate::server::{AppState, WORKER_TOKEN_HEADER, serve_with_state_and_token};

const WORKER_READY_PREFIX: &str = "MESH_DEV_WORKER_READY ";
const WORKER_STARTUP_TIMEOUT: Duration = Duration::from_secs(15);
const WORKER_STOP_GRACE: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, Serialize, Deserialize)]
struct WorkerSpec {
    models: Vec<String>,
    allow_dynamic_models: bool,
    max_concurrency: usize,
    slow_ttft_ms: u64,
    slow_sse_interval_ms: u64,
    token_delay_ms: u64,
    mid_stream_chunks: u32,
    simulate_ram_mb: usize,
    worker_token: String,
}

/// Entrypoint for hidden `mesh-dev _worker` subprocess.
pub async fn run_worker_process() -> Result<()> {
    let mut stdin_reader = BufReader::new(tokio::io::stdin());
    let mut spec_line = String::new();
    let n = tokio::time::timeout(
        Duration::from_secs(10),
        stdin_reader.read_line(&mut spec_line),
    )
    .await
    .context("timed out waiting for worker spec on stdin")?
    .context("read worker spec from stdin")?;
    if n == 0 {
        bail!("stdin closed before worker spec was received");
    }
    let spec: WorkerSpec = serde_json::from_str(spec_line.trim()).context("parse worker spec")?;

    let mut args = DevArgs {
        models: spec.models,
        max_concurrency: spec.max_concurrency,
        token_delay_ms: spec.token_delay_ms,
        slow_ttft_ms: spec.slow_ttft_ms,
        slow_sse_interval_ms: spec.slow_sse_interval_ms,
        mid_stream_chunks: spec.mid_stream_chunks,
        simulate_ram_mb: spec.simulate_ram_mb,
        ..DevArgs::default()
    };
    if spec.allow_dynamic_models {
        args.models.clear();
    }
    let state = build_app_state(&args);

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .context("bind ephemeral worker port")?;
    let port = listener.local_addr()?.port();
    println!("{WORKER_READY_PREFIX}{port}");

    let shutdown_state = state.clone();
    tokio::spawn(async move {
        let mut buf = [0u8; 64];
        loop {
            match tokio::io::stdin().read(&mut buf).await {
                Ok(0) | Err(_) => {
                    shutdown_state.request_shutdown();
                    break;
                }
                Ok(_) => {}
            }
        }
    });

    serve_with_state_and_token(listener, state, spec.worker_token).await
}

struct ActiveWorker {
    child: Child,
    addr: SocketAddr,
    token: String,
}

#[derive(Clone)]
pub struct WorkerCoordinator {
    args: DevArgs,
    parent_state: AppState,
    worker: Arc<AsyncMutex<Option<ActiveWorker>>>,
    unload_count: Arc<AtomicU64>,
}

impl WorkerCoordinator {
    pub fn new(args: DevArgs, parent_state: AppState) -> Self {
        Self {
            args,
            parent_state,
            worker: Arc::new(AsyncMutex::new(None)),
            unload_count: Arc::new(AtomicU64::new(0)),
        }
    }

    pub async fn is_worker_running(&self) -> bool {
        let mut guard = self.worker.lock().await;
        if let Some(active) = guard.as_mut()
            && matches!(active.child.try_wait(), Ok(Some(_)))
        {
            *guard = None;
            return false;
        }
        guard.is_some()
    }

    pub async fn unload(&self) -> u64 {
        let active = self.worker.lock().await.take();
        if let Some(mut w) = active {
            reap_worker(&mut w.child).await;
        }
        self.parent_state.record_unload()
    }

    pub async fn shutdown_cleanly(&self) {
        self.parent_state.request_shutdown();
        let active = self.worker.lock().await.take();
        if let Some(mut w) = active {
            reap_worker(&mut w.child).await;
        }
    }

    async fn ensure_worker(&self) -> Result<(SocketAddr, String)> {
        let mut guard = self.worker.lock().await;
        if let Some(active) = guard.as_mut() {
            if matches!(active.child.try_wait(), Ok(Some(_))) {
                *guard = None;
            } else {
                return Ok((active.addr, active.token.clone()));
            }
        }

        let exe = std::env::current_exe().context("resolve current mesh-dev binary")?;
        let token = Uuid::new_v4().to_string();
        let spec = WorkerSpec {
            models: self.args.resolved_models(),
            allow_dynamic_models: self.args.models.is_empty(),
            max_concurrency: self.args.max_concurrency,
            slow_ttft_ms: self.args.slow_ttft_ms,
            slow_sse_interval_ms: self.args.slow_sse_interval_ms,
            token_delay_ms: self.args.token_delay_ms,
            mid_stream_chunks: self.args.mid_stream_chunks,
            simulate_ram_mb: self.args.simulate_ram_mb,
            worker_token: token.clone(),
        };

        let mut child = Command::new(exe)
            .arg("_worker")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .context("spawn isolated mesh-dev _worker")?;

        let mut stdin = child
            .stdin
            .take()
            .ok_or_else(|| anyhow!("missing worker stdin"))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| anyhow!("missing worker stdout"))?;

        let mut line = serde_json::to_vec(&spec)?;
        line.push(b'\n');
        stdin.write_all(&line).await?;
        stdin.flush().await?;
        // Keep stdin open (dropped on reap) so worker detects parent crash via EOF.
        let mut reader = BufReader::new(stdout);
        let port = tokio::time::timeout(WORKER_STARTUP_TIMEOUT, async {
            let mut buf = String::new();
            loop {
                buf.clear();
                let n = reader.read_line(&mut buf).await?;
                if n == 0 {
                    bail!("worker exited before reporting readiness");
                }
                if let Some(rest) = buf.trim().strip_prefix(WORKER_READY_PREFIX) {
                    let port: u16 = rest.trim().parse().context("parse worker port")?;
                    return Ok::<u16, anyhow::Error>(port);
                }
            }
        })
        .await
        .context("timed out waiting for isolated worker readiness")??;

        // Re-attach stdin by leaking? No: drop stdin? Wait: if we drop `stdin` here, the worker's
        // stdin reader sees EOF and shuts down immediately! Keep `stdin` inside `child`? We already
        // took `stdin`, so store it or spawn a task holding it until `child` exits.
        tokio::spawn(async move {
            let _keep_alive = stdin;
            std::future::pending::<()>().await;
        });

        let addr: SocketAddr = format!("127.0.0.1:{port}").parse()?;
        *guard = Some(ActiveWorker {
            child,
            addr,
            token: token.clone(),
        });
        Ok((addr, token))
    }
}

async fn reap_worker(child: &mut Child) {
    let _ = child.start_kill();
    let _ = tokio::time::timeout(WORKER_STOP_GRACE, child.wait()).await;
}

pub async fn serve_with_coordinator(listener: TcpListener, coord: WorkerCoordinator) -> Result<()> {
    let shutdown_coord = coord.clone();
    let app = Router::new()
        .route("/health", get(coord_health))
        .route("/v1/models", get(coord_models))
        .route("/v1/unload", post(coord_unload))
        .route("/v1/{*rest}", any(coord_proxy))
        .with_state(coord);

    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            shutdown_coord.parent_state.shutdown_notified().await;
        })
        .await?;
    Ok(())
}

async fn coord_health(State(coord): State<WorkerCoordinator>) -> Response {
    crate::server::routes::health(State(coord.parent_state))
        .await
        .into_response()
}

async fn coord_models(State(coord): State<WorkerCoordinator>) -> Response {
    crate::server::routes::list_models(State(coord.parent_state)).await
}

async fn coord_unload(State(coord): State<WorkerCoordinator>) -> Response {
    if let Some(reason) = coord.parent_state.faults.keep_memory_reason() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            axum::Json(json!({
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
    let count = coord.unload().await;
    coord.unload_count.store(count, Ordering::Relaxed);
    (
        StatusCode::OK,
        axum::Json(json!({ "unloaded": true, "unload_count": count })),
    )
        .into_response()
}

async fn coord_proxy(State(coord): State<WorkerCoordinator>, req: Request) -> Response {
    let (addr, token) = match coord.ensure_worker().await {
        Ok(v) => v,
        Err(err) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                axum::Json(json!({ "error": { "message": format!("worker spawn failed: {err:#}"), "type": "server_error" } })),
            )
                .into_response();
        }
    };

    let method = req.method().clone();
    let path_and_query = req
        .uri()
        .path_and_query()
        .map(|pq| pq.as_str().to_string())
        .unwrap_or_else(|| "/v1/chat/completions".to_string());
    let headers = req.headers().clone();
    let body_bytes =
        match axum::body::to_bytes(req.into_body(), crate::server::MAX_HTTP_BODY_BYTES).await {
            Ok(b) => b,
            Err(_) => return StatusCode::PAYLOAD_TOO_LARGE.into_response(),
        };

    let Ok(mut stream) = TcpStream::connect(addr).await else {
        return StatusCode::BAD_GATEWAY.into_response();
    };

    let mut wire = format!(
        "{method} {path_and_query} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n{WORKER_TOKEN_HEADER}: {token}\r\n"
    );
    for (k, v) in &headers {
        let name = k.as_str();
        if name.eq_ignore_ascii_case("host")
            || name.eq_ignore_ascii_case("connection")
            || name.eq_ignore_ascii_case("content-length")
            || name.eq_ignore_ascii_case(WORKER_TOKEN_HEADER)
        {
            continue;
        }
        if let Ok(vs) = v.to_str() {
            wire.push_str(&format!("{name}: {vs}\r\n"));
        }
    }
    wire.push_str(&format!("Content-Length: {}\r\n\r\n", body_bytes.len()));

    if stream.write_all(wire.as_bytes()).await.is_err()
        || stream.write_all(&body_bytes).await.is_err()
    {
        return StatusCode::BAD_GATEWAY.into_response();
    }

    let mut raw = Vec::new();
    if stream.read_to_end(&mut raw).await.is_err() {
        return StatusCode::BAD_GATEWAY.into_response();
    }

    let immediate_unload = coord.args.idle_timeout_secs == Some(0);
    if immediate_unload {
        let _ = coord.unload().await;
    }

    let sep = raw.windows(4).position(|w| w == b"\r\n\r\n");
    let Some(idx) = sep else {
        return StatusCode::BAD_GATEWAY.into_response();
    };
    let head = String::from_utf8_lossy(&raw[..idx]);
    let body = Bytes::copy_from_slice(&raw[idx + 4..]);
    let status_code = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .and_then(|c| StatusCode::from_u16(c).ok())
        .unwrap_or(StatusCode::OK);

    let mut builder = Response::builder().status(status_code);
    for line in head.lines().skip(1) {
        if let Some((k, v)) = line.split_once(':') {
            let k = k.trim();
            if k.eq_ignore_ascii_case("transfer-encoding") || k.eq_ignore_ascii_case("connection") {
                continue;
            }
            if let Ok(hv) = HeaderValue::from_str(v.trim()) {
                builder = builder.header(k, hv);
            }
        }
    }
    let _ = oneshot::channel::<()>();
    builder
        .body(Body::from(body))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}
