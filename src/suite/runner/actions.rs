//! Suite step dispatch and polling execution.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use serde_json::{Value, json};
use tokio::time::{sleep, timeout};

use super::super::assert::{
    check_log, check_response, step_has_log_checks, substitute_json, substitute_str, toml_to_json,
};
use super::super::process::wait_for_model;
use super::super::spec::{RunCtx, StepSpec};
use super::http::{ensure_mcp_session, http_request, run_http_call, unwrap_mcp_response_body};

pub(super) async fn execute_step_polled(step: &StepSpec, ctx: &mut RunCtx) -> Result<()> {
    if !step.poll {
        return execute_step(step, ctx).await;
    }
    let deadline = Instant::now() + Duration::from_millis(step.timeout_ms.unwrap_or(20_000));
    loop {
        match execute_step(step, ctx).await {
            Ok(()) => return Ok(()),
            Err(err) if Instant::now() >= deadline => {
                return Err(err.context("condition not reached before timeout_ms"));
            }
            Err(_) => sleep(Duration::from_millis(200)).await,
        }
    }
}

async fn execute_step(step: &StepSpec, ctx: &mut RunCtx) -> Result<()> {
    execute_action(step, ctx).await?;
    check_log(step, ctx)?;
    if let Some(mark) = &step.log_mark {
        let log_path = &ctx.resolve_node(step.node.as_deref())?.log_path;
        let len = std::fs::read_to_string(log_path)
            .map(|s| s.len())
            .unwrap_or(0);
        ctx.log_marks.insert(mark.clone(), len);
    }
    Ok(())
}

async fn execute_action(step: &StepSpec, ctx: &mut RunCtx) -> Result<()> {
    let step_timeout = Duration::from_millis(step.timeout_ms.unwrap_or(20_000));
    let target = ctx.resolve_node(step.node.as_deref())?.clone();
    let target_port = target.port;
    let target_console_port = target.console_port;

    if let Some(ms) = step.sleep_ms {
        sleep(Duration::from_millis(ms)).await;
        return Ok(());
    }

    if let Some(name) = &step.await_background {
        let handle = ctx
            .named_background
            .remove(name)
            .ok_or_else(|| anyhow!("no background request named '{name}'"))?;
        let resp = match timeout(step_timeout, handle).await {
            Ok(joined) => joined.context("background request task panicked")??,
            Err(_) => bail!("background request '{name}' did not finish within {step_timeout:?}"),
        };
        return check_response(step, &resp, &mut ctx.vars);
    }

    if let Some(spec) = &step.read_file {
        let path = substitute_str(&spec.path, &ctx.vars);
        let content = std::fs::read_to_string(&path).with_context(|| format!("read {path}"))?;
        ctx.vars
            .insert(spec.var.clone(), content.trim().to_string());
        return Ok(());
    }

    if let Some(name) = &step.expect_pending {
        let handle = ctx
            .named_background
            .get(name)
            .ok_or_else(|| anyhow!("no background request named '{name}'"))?;
        anyhow::ensure!(
            !handle.is_finished(),
            "background request '{name}' already finished; expected it to be waiting"
        );
        return Ok(());
    }

    if let Some(name) = &step.drop_background {
        let handle = ctx
            .named_background
            .remove(name)
            .ok_or_else(|| anyhow!("no background request named '{name}'"))?;
        anyhow::ensure!(
            !handle.is_finished(),
            "background request '{name}' already finished before the disconnect"
        );
        handle.abort();
        let _ = handle.await;
        return Ok(());
    }

    if let Some(model) = &step.wait_model {
        let model = substitute_str(model, &ctx.vars);
        wait_for_model(target_port, &model, step_timeout).await?;
        return Ok(());
    }

    if let Some(var_name) = &step.wait_restart_from {
        let old_instance = ctx
            .vars
            .get(var_name)
            .cloned()
            .ok_or_else(|| anyhow!("wait_restart_from variable '{var_name}' not saved"))?;
        let deadline = Instant::now() + step_timeout;
        loop {
            let body = json!({
                "model": "dev/echo",
                "messages": [{"role": "user", "content": "wait-restart"}],
                "stream": false
            })
            .to_string();
            if let Ok(resp) = http_request(
                target_port,
                "POST",
                "/v1/chat/completions",
                &BTreeMap::new(),
                Some(&body),
                Duration::from_secs(3),
            )
            .await
                && resp.status == 200
                && let Ok(v) = serde_json::from_str::<Value>(&resp.body)
                && let Some(content) = v["choices"][0]["message"]["content"].as_str()
                && let Ok(inner) = serde_json::from_str::<Value>(content)
                && let Some(new_id) = inner["plugin_instance_id"].as_str()
                && new_id != old_instance
            {
                ctx.vars
                    .insert("restarted_instance_id".into(), new_id.to_string());
                return Ok(());
            }
            if Instant::now() >= deadline {
                bail!(
                    "plugin did not restart with new instance_id (still {old_instance}) within {step_timeout:?}"
                );
            }
            sleep(Duration::from_millis(300)).await;
        }
    }

    if let Some(limit_mib) = step.expect_gpu_memory_below_mib {
        match crate::mem_probe::probe_nvidia_used_mib() {
            None => {
                println!(
                    "    [SKIP] {} (expect_gpu_memory_below_mib={limit_mib}: no NVIDIA GPU)",
                    step.name
                );
            }
            Some(used_mib) => {
                anyhow::ensure!(
                    used_mib < limit_mib,
                    "NVIDIA GPU VRAM used {used_mib} MiB >= limit {limit_mib} MiB"
                );
            }
        }
        if step.alternate.is_none()
            && step.op.is_none()
            && step.openai.is_none()
            && step.console_http.is_none()
            && step.mcp.is_none()
        {
            return Ok(());
        }
    }

    if let Some(alt) = &step.alternate {
        let native_model = substitute_str(&alt.native_model, &ctx.vars);
        let plugin_model = substitute_str(&alt.plugin_model, &ctx.vars);
        let prompt = substitute_str(&alt.prompt, &ctx.vars);
        let mut native_latencies_ms = Vec::with_capacity(alt.rounds as usize);
        let mut plugin_latencies_ms = Vec::with_capacity(alt.rounds as usize);
        let headers = BTreeMap::new();

        for round in 1..=alt.rounds {
            for (kind, model, max_tokens, latencies) in [
                (
                    "native",
                    &native_model,
                    alt.native_max_tokens,
                    &mut native_latencies_ms,
                ),
                (
                    "plugin",
                    &plugin_model,
                    alt.plugin_max_tokens,
                    &mut plugin_latencies_ms,
                ),
            ] {
                let body = json!({
                    "model": model,
                    "messages": [{"role": "user", "content": prompt}],
                    "max_tokens": max_tokens,
                    "stream": false,
                })
                .to_string();
                let t0 = Instant::now();
                let resp = http_request(
                    target_port,
                    "POST",
                    "/v1/chat/completions",
                    &headers,
                    Some(&body),
                    step_timeout,
                )
                .await?;
                let ms = t0.elapsed().as_millis() as u64;
                anyhow::ensure!(
                    resp.status == 200,
                    "alternate round {round} ({kind} {model}) returned HTTP {}: {}",
                    resp.status,
                    resp.body
                );
                latencies.push(ms);
                if let Some(gap) = alt.sleep_between_ms
                    && gap > 0
                {
                    sleep(Duration::from_millis(gap)).await;
                }
            }
        }

        let status_resp = http_request(
            target_console_port,
            "POST",
            "/api/plugins/mesh-dev/tools/status",
            &headers,
            Some("{}"),
            step_timeout,
        )
        .await;
        let unload_count = status_resp
            .ok()
            .and_then(|r| serde_json::from_str::<Value>(&r.body).ok())
            .and_then(|v| v["unload_count"].as_u64())
            .unwrap_or(0);
        println!(
            "    alternate summary ({} rounds): native={:?}ms plugin={:?}ms unload_count={}",
            alt.rounds, native_latencies_ms, plugin_latencies_ms, unload_count
        );
        if let Some(min_unloads) = alt.expect_min_unloads {
            anyhow::ensure!(
                unload_count >= min_unloads,
                "alternate expected at least {min_unloads} unloads, observed {unload_count}"
            );
        }
        return Ok(());
    }

    if let Some(op) = &step.op {
        let input_json = match &step.input {
            Some(v) => substitute_json(toml_to_json(v)?, &ctx.vars).to_string(),
            None => "{}".to_string(),
        };
        let path = format!("/api/plugins/mesh-dev/tools/{op}");
        let resp = http_request(
            target_console_port,
            "POST",
            &path,
            &BTreeMap::new(),
            Some(&input_json),
            step_timeout,
        )
        .await?;
        return check_response(step, &resp, &mut ctx.vars);
    }

    if let Some(call) = &step.openai {
        return run_http_call(step, call, target_port, step_timeout, ctx).await;
    }

    if let Some(call) = &step.console_http {
        return run_http_call(step, call, target_console_port, step_timeout, ctx).await;
    }

    if let Some(mcp) = &step.mcp {
        let node_key = ctx.node_name(step.node.as_deref()).to_string();
        let mut session_id = ctx.mcp_sessions.get(&node_key).cloned();
        ensure_mcp_session(target_console_port, &mut session_id, &mut ctx.mcp_req_id).await?;
        if let Some(sid) = session_id.clone() {
            ctx.mcp_sessions.insert(node_key, sid);
        }
        let id = ctx.mcp_req_id;
        ctx.mcp_req_id += 1;
        let params = match &mcp.params {
            Some(v) => substitute_json(toml_to_json(v)?, &ctx.vars),
            None => json!({}),
        };
        let body = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": mcp.method,
            "params": params,
        })
        .to_string();
        let mut headers = BTreeMap::new();
        headers.insert(
            "Accept".into(),
            "application/json, text/event-stream".into(),
        );
        if let Some(sid) = &session_id
            && !sid.is_empty()
        {
            headers.insert("Mcp-Session-Id".into(), sid.clone());
        }
        let mut resp = http_request(
            target_console_port,
            "POST",
            "/mcp",
            &headers,
            Some(&body),
            step_timeout,
        )
        .await?;
        resp.body = unwrap_mcp_response_body(&resp.body);
        return check_response(step, &resp, &mut ctx.vars);
    }

    if step_has_log_checks(step) {
        return Ok(());
    }
    bail!(
        "step '{}' has no action (op, openai, console_http, mcp, sleep_ms, wait_model, wait_restart_from, await_background, drop_background, expect_pending, read_file, or log checks)",
        step.name
    );
}
