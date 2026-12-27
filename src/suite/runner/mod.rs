//! Suite orchestration: spawning mesh nodes, executing steps, and collecting outcomes.

mod actions;
mod http;

use std::collections::BTreeMap;
use std::process::Stdio;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use tokio::process::Command;

use super::assert::resolve_suite_repo_root;
use super::process::{
    TempDirGuard, allocate_free_port, build_local_archive, create_temp_home, fetch_invite_token,
    keep_log, native_runtime_cache_dir, owner_control_token_path, render_mesh_config, stop_node,
    tail_file, wait_console_ready, wait_for_model,
};
use super::spec::{
    MeshSuiteConfig, NodeEndpoint, NodeSpec, RunCtx, StepFailureError, SuiteOutcome,
    SuiteRunOptions, SuiteSpec,
};

use actions::execute_step_polled;
pub(super) use http::http_request;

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
pub(super) fn seed_runner_vars(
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
