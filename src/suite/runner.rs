//! Suite step execution, HTTP/MCP transport, and background request orchestration.

use std::collections::BTreeMap;
use std::process::Stdio;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::process::Command;
use tokio::time::{sleep, timeout};

use super::assert::{
    check_log, check_response, decode_chunked, resolve_suite_repo_root, step_has_log_checks,
    substitute_json, substitute_str, toml_to_json,
};
use super::process::{
    TempDirGuard, allocate_free_port, build_local_archive, create_temp_home, fetch_invite_token,
    keep_log, native_runtime_cache_dir, owner_control_token_path, render_mesh_config, stop_node,
    tail_file, wait_console_ready, wait_for_model,
};
use super::spec::{
    HttpCallSpec, HttpResponse, MeshSuiteConfig, NodeEndpoint, NodeSpec, RunCtx, StepFailureError,
    StepSpec, SuiteOutcome, SuiteRunOptions, SuiteSpec,
};

pub(super) async fn run_single_suite(
    spec: &SuiteSpec,
    suite_path: &std::path::Path,
    opts: &SuiteRunOptions,
) -> Result<SuiteOutcome> {
    let missing: Vec<&str> = spec
        .mesh
        .requires_env
        .iter()
        .filter(|var| std::env::var_os(var).is_none_or(|v| v.is_empty()))
        .map(String::as_str)
        .collect();
    if !missing.is_empty() {
        return Ok(SuiteOutcome::Skipped(format!(
            "unset: {}",
            missing.join(", ")
        )));
    }

    let repo_root = resolve_suite_repo_root(Some(suite_path));
    let tmp_home = create_temp_home(&spec.name)?;
    let _cleanup = TempDirGuard(tmp_home.clone());
    let archive_path = match &opts.archive {
        Some(path) => path.clone(),
        None => build_local_archive(&tmp_home).await?,
    };

    let node_specs: Vec<NodeSpec> = if spec.mesh.nodes.is_empty() {
        vec![NodeSpec {
            name: "default".to_string(),
            serve: spec.mesh.serve,
            exclusive_gpu: spec.mesh.exclusive_gpu,
            skip_mesh_dev: spec.mesh.skip_mesh_dev,
            skip_initial_model_wait: spec.mesh.skip_initial_model_wait,
            plugin_args: spec.mesh.plugin_args.clone(),
            plugin_env: spec.mesh.plugin_env.clone(),
            extra_plugins: spec.mesh.extra_plugins.clone(),
            models: spec.mesh.models.clone(),
            config: spec.mesh.config.clone(),
            node_env: spec.mesh.node_env.clone(),
            join_node: None,
        }]
    } else {
        spec.mesh.nodes.clone()
    };

    let ready_limit = Duration::from_millis(spec.mesh.ready_timeout_ms.unwrap_or(30_000));
    let mut children: Vec<tokio::process::Child> = Vec::with_capacity(node_specs.len());
    let mut endpoints: BTreeMap<String, NodeEndpoint> = BTreeMap::new();
    let mut invite_tokens: BTreeMap<String, String> = BTreeMap::new();
    let mut extra_vars: BTreeMap<String, String> = BTreeMap::new();
    let default_node = node_specs[0].name.clone();

    for (idx, node) in node_specs.iter().enumerate() {
        let node_home = if spec.mesh.nodes.is_empty() {
            tmp_home.clone()
        } else {
            tmp_home.join("nodes").join(&node.name)
        };
        let mesh_dir = node_home.join(".mesh-llm");
        std::fs::create_dir_all(&mesh_dir)?;

        if !node.skip_mesh_dev {
            let install = Command::new(&opts.mesh_llm_bin)
                .args([
                    "plugins",
                    "install",
                    "--archive",
                    &archive_path.display().to_string(),
                    "--name",
                    "mesh-dev",
                ])
                .env("HOME", &node_home)
                .env("XDG_CONFIG_HOME", node_home.join(".config"))
                .env("XDG_DATA_HOME", node_home.join(".local/share"))
                .env("XDG_CACHE_HOME", node_home.join(".cache"))
                .output()
                .await
                .with_context(|| format!("install mesh-dev archive for node '{}'", node.name))?;
            if !install.status.success() {
                for c in &mut children {
                    stop_node(c).await;
                }
                bail!(
                    "mesh-llm plugins install failed for node '{}':\nstdout:\n{}\nstderr:\n{}",
                    node.name,
                    String::from_utf8_lossy(&install.stdout),
                    String::from_utf8_lossy(&install.stderr)
                );
            }
        }

        let mut node_cfg = MeshSuiteConfig {
            plugin_args: node.plugin_args.clone(),
            plugin_env: node.plugin_env.clone(),
            allow_inference_observation: spec.mesh.allow_inference_observation,
            allow_peer_blocks: spec.mesh.allow_peer_blocks,
            settings: spec.mesh.settings.clone(),
            openai_exchange_grant: spec.mesh.openai_exchange_grant.clone(),
            skip_mesh_dev: node.skip_mesh_dev,
            skip_initial_model_wait: node.skip_initial_model_wait,
            exclusive_gpu: node.exclusive_gpu,
            serve: node.serve,
            models: node.models.clone(),
            config: node.config.clone(),
            node_env: node.node_env.clone(),
            requires_env: Vec::new(),
            env_defaults: BTreeMap::new(),
            ready_timeout_ms: spec.mesh.ready_timeout_ms,
            extra_plugins: node.extra_plugins.clone(),
            nodes: Vec::new(),
        };
        if spec.mesh.nodes.is_empty() {
            node_cfg = spec.mesh.clone();
        }
        let config_toml = render_mesh_config(&node_cfg, None, &repo_root)?;
        let config_path = mesh_dir.join("config.toml");
        std::fs::write(&config_path, &config_toml)?;

        let validate = Command::new(&opts.mesh_llm_bin)
            .args([
                "config",
                "validate",
                "--config-path",
                &config_path.display().to_string(),
            ])
            .env("HOME", &node_home)
            .env("XDG_CONFIG_HOME", node_home.join(".config"))
            .env("XDG_DATA_HOME", node_home.join(".local/share"))
            .env("XDG_CACHE_HOME", node_home.join(".cache"))
            .output()
            .await
            .with_context(|| format!("validate mesh-llm config for node '{}'", node.name))?;
        if !validate.status.success() {
            for c in &mut children {
                stop_node(c).await;
            }
            bail!(
                "mesh-llm config validate failed for node '{}':\nstdout:\n{}\nstderr:\n{}\nConfig was:\n{config_toml}",
                node.name,
                String::from_utf8_lossy(&validate.stdout),
                String::from_utf8_lossy(&validate.stderr)
            );
        }

        let (port, console_port, bind_port) = if idx == 0 {
            (opts.port, opts.console_port, opts.bind_port)
        } else {
            (
                allocate_free_port()?,
                allocate_free_port()?,
                allocate_free_port()?,
            )
        };

        let stderr_log = node_home.join("mesh-llm.err");
        let stderr_file = std::fs::File::create(&stderr_log)?;
        let mut node_args = Vec::new();
        if !node.serve {
            node_args.push("client".to_string());
        }
        node_args.extend([
            "--config".to_string(),
            config_path.display().to_string(),
            "--port".to_string(),
            port.to_string(),
            "--console".to_string(),
            console_port.to_string(),
            "--bind-port".to_string(),
            bind_port.to_string(),
        ]);
        if let Some(target_name) = &node.join_node {
            let token = invite_tokens.get(target_name).ok_or_else(|| {
                anyhow!(
                    "node '{}' references join_node '{target_name}' which has not started yet",
                    node.name
                )
            })?;
            node_args.push("--join".to_string());
            node_args.push(token.clone());
        }

        let mut cmd = Command::new(&opts.mesh_llm_bin);
        cmd.args(&node_args);
        for key in [
            "HF_HUB_CACHE",
            "HF_XET_CACHE",
            "HF_HOME",
            "HUGGINGFACE_HUB_CACHE",
            "HTTP_PROXY",
            "HTTPS_PROXY",
            "ALL_PROXY",
            "NO_PROXY",
            "http_proxy",
            "https_proxy",
            "all_proxy",
            "no_proxy",
        ] {
            cmd.env_remove(key);
        }
        for (key, _) in std::env::vars() {
            if key.starts_with("MESH_LLM_") {
                cmd.env_remove(key);
            }
        }
        // Before node_env, so a suite can still point the node elsewhere.
        if let Some(dir) =
            native_runtime_cache_dir(|key| std::env::var(key).ok(), dirs::cache_dir())
        {
            cmd.env("MESH_LLM_NATIVE_RUNTIME_CACHE_DIR", dir);
        }
        let child = cmd
            .envs(&node.plugin_env)
            .envs(&node.node_env)
            .env("HOME", &node_home)
            .env("XDG_CONFIG_HOME", node_home.join(".config"))
            .env("XDG_DATA_HOME", node_home.join(".local/share"))
            .env("XDG_CACHE_HOME", node_home.join(".cache"))
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::from(stderr_file))
            .kill_on_drop(true)
            .spawn()
            .with_context(|| format!("spawn {} for node '{}'", opts.mesh_llm_bin, node.name))?;
        children.push(child);

        let mut ready = wait_console_ready(console_port, !node.skip_mesh_dev, ready_limit).await;
        if ready.is_ok() && !node.skip_mesh_dev && !node.skip_initial_model_wait {
            ready = wait_for_model(port, "dev/echo", ready_limit).await;
        }
        if let Err(err) = ready {
            for c in &mut children {
                stop_node(c).await;
            }
            if let Some(dir) = &opts.keep_logs {
                keep_log(dir, &spec.name, &stderr_log);
            }
            let tail = tail_file(&stderr_log, 40);
            return Err(err.context(format!(
                "node '{}' did not start\n--- mesh-llm stderr tail ---\n{tail}",
                node.name
            )));
        }

        if !spec.mesh.nodes.is_empty()
            && let Ok(tok) = fetch_invite_token(console_port, ready_limit).await
        {
            let upper = node.name.to_ascii_uppercase().replace('-', "_");
            extra_vars.insert(format!("NODE_{upper}_TOKEN"), tok.clone());
            invite_tokens.insert(node.name.clone(), tok);
        }

        let upper = node.name.to_ascii_uppercase().replace('-', "_");
        extra_vars.insert(format!("NODE_{upper}_PORT"), port.to_string());
        extra_vars.insert(
            format!("NODE_{upper}_CONSOLE_PORT"),
            console_port.to_string(),
        );
        extra_vars.insert(
            format!("NODE_{upper}_HOME"),
            node_home.display().to_string(),
        );

        endpoints.insert(
            node.name.clone(),
            NodeEndpoint {
                port,
                console_port,
                log_path: stderr_log,
            },
        );
    }

    let default_log = endpoints
        .get(&default_node)
        .map(|e| e.log_path.clone())
        .unwrap_or_else(|| tmp_home.join("mesh-llm.err"));

    let result = async {
        let mut ctx = RunCtx::new(default_node.clone(), endpoints);
        ctx.vars.extend(extra_vars);
        ctx.vars
            .insert("NODE_HOME".into(), tmp_home.display().to_string());
        ctx.vars.insert(
            "OWNER_CONTROL_TOKEN".into(),
            owner_control_token_path(&tmp_home).display().to_string(),
        );
        seed_runner_vars(&mut ctx.vars, &spec.mesh, &repo_root, |var| {
            std::env::var(var).ok()
        });
        for (idx, step) in spec.steps.iter().enumerate() {
            let step_num = idx + 1;
            let t0 = Instant::now();
            let step_res = execute_step_polled(step, &mut ctx).await;

            match (step_res, &step.expect_failure_note) {
                (Ok(()), None) => {
                    println!(
                        "  [PASS {step_num:02}/{}] {} ({}ms)",
                        spec.steps.len(),
                        step.name,
                        t0.elapsed().as_millis()
                    );
                }
                (Ok(()), Some(note)) => {
                    println!(
                        "  [XPASS {step_num:02}/{}] {} ({}ms) — previously noted: {note}",
                        spec.steps.len(),
                        step.name,
                        t0.elapsed().as_millis()
                    );
                }
                (Err(err), Some(note)) => {
                    println!(
                        "  [XFAIL {step_num:02}/{}] {} ({}ms) — {note} ({err})",
                        spec.steps.len(),
                        step.name,
                        t0.elapsed().as_millis()
                    );
                }
                (Err(err), None) => {
                    ctx.abort_all();
                    let err_str = format!("{err:#}");
                    let first_line = err_str.lines().next().unwrap_or(&err_str).to_string();
                    let log_for_err = ctx
                        .resolve_node(step.node.as_deref())
                        .map(|n| n.log_path.clone())
                        .unwrap_or_else(|_| default_log.clone());
                    let tail = tail_file(&log_for_err, 40);
                    let wrapped = err.context(format!(
                        "step {step_num} '{}' failed\n--- mesh-llm stderr tail ---\n{tail}",
                        step.name
                    ));
                    return Err(anyhow::Error::new(StepFailureError {
                        step_name: step.name.clone(),
                        first_line,
                        source: wrapped,
                    }));
                }
            }
        }

        ctx.abort_all();
        Ok(spec.steps.len())
    }
    .await;

    for c in &mut children {
        stop_node(c).await;
    }
    if let (Err(_), Some(dir)) = (&result, &opts.keep_logs) {
        keep_log(dir, &spec.name, &default_log);
    }
    result.map(SuiteOutcome::Passed)
}

/// Makes the suite's `requires_env` and `env_defaults` runner variables usable as `${VAR}` in steps.
fn seed_runner_vars(
    vars: &mut BTreeMap<String, String>,
    mesh: &MeshSuiteConfig,
    repo_root: &str,
    env: impl Fn(&str) -> Option<String>,
) {
    for var in &mesh.requires_env {
        if let Some(value) = env(var) {
            vars.insert(var.clone(), value);
        }
    }
    for (var, default) in &mesh.env_defaults {
        let value = env(var).unwrap_or_else(|| default.clone());
        vars.insert(var.clone(), value);
    }
    // Last, so a suite that lists `REPO_ROOT` still gets the root config expansion used.
    vars.insert("REPO_ROOT".into(), repo_root.to_string());
}

async fn execute_step_polled(step: &StepSpec, ctx: &mut RunCtx) -> Result<()> {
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

async fn run_http_call(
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

async fn ensure_mcp_session(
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

fn unwrap_mcp_response_body(raw: &str) -> String {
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

pub(super) async fn http_request(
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
        let mesh = MeshSuiteConfig {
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
        seed_runner_vars(&mut vars, &mesh, "/checkout", env);

        assert_eq!(vars["REPO_ROOT"], "/checkout");
        assert_eq!(vars["GGUF"], "/models/tiny.gguf");
        assert_eq!(vars["TOKENS"], "96");
    }
}
