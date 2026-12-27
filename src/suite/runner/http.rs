//! Low-level HTTP/1.1 and MCP transport helpers for suite steps.

use std::collections::BTreeMap;
use std::time::Duration;

use anyhow::{Context, Result};
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::{sleep, timeout};

use super::super::assert::{
    check_response, decode_chunked, substitute_json, substitute_str, toml_to_json,
};
use super::super::spec::{HttpCallSpec, HttpResponse, RunCtx, StepSpec};

pub(super) async fn run_http_call(
    step: &StepSpec,
    call: &HttpCallSpec,
    port: u16,
    step_timeout: Duration,
    ctx: &mut RunCtx,
) -> Result<()> {
    let vars = &ctx.vars;
    let path = substitute_str(&call.path, vars);
    let mut headers = BTreeMap::new();
    for (k, v) in &call.headers {
        headers.insert(k.clone(), substitute_str(v, vars));
    }
    let body = match &call.body {
        Some(v) => Some(substitute_json(toml_to_json(v)?, vars).to_string()),
        None => None,
    };

    if let Some(name) = &call.background {
        anyhow::ensure!(
            !ctx.named_background.contains_key(name),
            "background request '{name}' is already running"
        );
        let method = call.method.clone();
        let reset = call.reset_on_drop;
        let handle = tokio::spawn(async move {
            http_request_with(
                port,
                &method,
                &path,
                &headers,
                body.as_deref(),
                step_timeout,
                reset,
            )
            .await
        });
        ctx.named_background.insert(name.clone(), handle);
        // Give the request time to reach the proxy before the next step runs.
        sleep(Duration::from_millis(150)).await;
        return Ok(());
    }

    if call.concurrent_background {
        let method = call.method.clone();
        let handle = tokio::spawn(async move {
            let _ = http_request(
                port,
                &method,
                &path,
                &headers,
                body.as_deref(),
                step_timeout,
            )
            .await;
        });
        ctx.background_handles.push(handle);
        sleep(Duration::from_millis(150)).await;
        return Ok(());
    }

    let resp = http_request(
        port,
        &call.method,
        &path,
        &headers,
        body.as_deref(),
        step_timeout,
    )
    .await?;
    check_response(step, &resp, &mut ctx.vars)
}

pub(super) async fn ensure_mcp_session(
    console_port: u16,
    session_id: &mut Option<String>,
    req_id: &mut u64,
) -> Result<()> {
    if session_id.is_some() {
        return Ok(());
    }
    let id = *req_id;
    *req_id += 1;
    let init_body = json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-03-26",
            "capabilities": {
                "extensions": {
                    "io.modelcontextprotocol/tasks": {}
                }
            },
            "clientInfo": { "name": "mesh-dev-suite", "version": env!("CARGO_PKG_VERSION") }
        }
    })
    .to_string();
    let mut headers = BTreeMap::new();
    headers.insert(
        "Accept".into(),
        "application/json, text/event-stream".into(),
    );
    let resp = http_request(
        console_port,
        "POST",
        "/mcp",
        &headers,
        Some(&init_body),
        Duration::from_secs(10),
    )
    .await?;
    anyhow::ensure!(
        (200..300).contains(&resp.status),
        "MCP initialize failed ({}): {}",
        resp.status,
        resp.body
    );
    let sid = resp.headers.get("mcp-session-id").cloned();
    if let Some(ref s) = sid {
        let mut notify_headers = headers;
        notify_headers.insert("Mcp-Session-Id".into(), s.clone());
        let notif = json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized",
            "params": {}
        })
        .to_string();
        let _ = http_request(
            console_port,
            "POST",
            "/mcp",
            &notify_headers,
            Some(&notif),
            Duration::from_secs(5),
        )
        .await;
    }
    *session_id = sid.or_else(|| Some(String::new()));
    Ok(())
}

pub(super) fn unwrap_mcp_response_body(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.starts_with('{') {
        return trimmed.to_string();
    }
    // Streamable HTTP MCP returns `data: {...}` SSE events.
    let mut last_json = None;
    for line in trimmed.lines() {
        if let Some(data) = line.strip_prefix("data:") {
            let candidate = data.trim();
            if candidate.starts_with('{') {
                last_json = Some(candidate.to_string());
            }
        }
    }
    last_json.unwrap_or_else(|| raw.to_string())
}

pub(in crate::suite) async fn http_request(
    port: u16,
    method: &str,
    path: &str,
    extra_headers: &BTreeMap<String, String>,
    body: Option<&str>,
    limit: Duration,
) -> Result<HttpResponse> {
    http_request_with(port, method, path, extra_headers, body, limit, false).await
}

async fn http_request_with(
    port: u16,
    method: &str,
    path: &str,
    extra_headers: &BTreeMap<String, String>,
    body: Option<&str>,
    limit: Duration,
    reset_on_drop: bool,
) -> Result<HttpResponse> {
    let mut stream = timeout(limit, TcpStream::connect(("127.0.0.1", port)))
        .await
        .context("HTTP connect timeout")??;
    if reset_on_drop {
        stream.set_zero_linger()?;
    }
    let mut req =
        format!("{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n");
    for (k, v) in extra_headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    if let Some(body) = body {
        if !extra_headers
            .keys()
            .any(|k| k.eq_ignore_ascii_case("content-type"))
        {
            req.push_str("Content-Type: application/json\r\n");
        }
        req.push_str(&format!("Content-Length: {}\r\n\r\n{body}", body.len()));
    } else {
        req.push_str("\r\n");
    }
    timeout(limit, stream.write_all(req.as_bytes())).await??;

    let mut raw = Vec::new();
    let _ = timeout(limit, stream.read_to_end(&mut raw)).await?;
    let text = String::from_utf8_lossy(&raw).into_owned();
    let (head, body_raw) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
    let status = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    let mut headers = BTreeMap::new();
    for line in head.lines().skip(1) {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }
    let body = if headers
        .get("transfer-encoding")
        .is_some_and(|v| v.to_ascii_lowercase().contains("chunked"))
    {
        decode_chunked(body_raw)
    } else {
        body_raw.to_string()
    };
    Ok(HttpResponse {
        status,
        headers,
        body,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn steps_see_the_resolved_repo_root_even_when_a_suite_lists_it() {
        let mesh = crate::suite::spec::MeshSuiteConfig {
            requires_env: vec!["REPO_ROOT".into(), "GGUF".into()],
            env_defaults: BTreeMap::from([
                ("REPO_ROOT".to_string(), "/default".to_string()),
                ("TOKENS".to_string(), "96".to_string()),
            ]),
            ..Default::default()
        };
        let env = |var: &str| match var {
            "REPO_ROOT" => Some(" /checkout ".to_string()),
            "GGUF" => Some("/models/tiny.gguf".to_string()),
            _ => None,
        };

        let mut vars = BTreeMap::new();
        crate::suite::runner::seed_runner_vars(&mut vars, &mesh, "/checkout", env);

        assert_eq!(vars["REPO_ROOT"], "/checkout");
        assert_eq!(vars["GGUF"], "/models/tiny.gguf");
        assert_eq!(vars["TOKENS"], "96");
    }
}
