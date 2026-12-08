//! Isolated `mesh-llm` process lifecycle, config generation, and archive staging.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use tokio::process::Command;
use tokio::time::{sleep, timeout};

use super::assert::expand_env_toml;
use super::runner::http_request;
use super::spec::MeshSuiteConfig;

/// Where the node writes its owner-control token. mesh-llm finds its home with
/// `dirs::home_dir()`, which on Windows is the real user profile, not `HOME`.
pub(super) fn owner_control_token_path(node_home: &Path) -> PathBuf {
    let home = if cfg!(windows) {
        std::env::var_os("USERPROFILE")
            .map(PathBuf::from)
            .unwrap_or_else(|| node_home.to_path_buf())
    } else {
        node_home.to_path_buf()
    };
    home.join(".mesh-llm").join("owner-control-token-v2")
}

/// Stop mesh-llm with SIGTERM so it shuts down cleanly (and an instrumented build
/// writes its coverage profile); SIGKILL only if it hasn't exited after 15s.
pub(super) async fn stop_node(child: &mut tokio::process::Child) {
    if let Some(pid) = child.id() {
        let _ = Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status()
            .await;
        if timeout(Duration::from_secs(15), child.wait()).await.is_ok() {
            return;
        }
    }
    let _ = child.kill().await;
    let _ = timeout(Duration::from_secs(3), child.wait()).await;
}

pub(super) async fn build_local_archive(tmp_home: &Path) -> Result<PathBuf> {
    let stage = tmp_home.join("stage");
    let pkg_dir = stage.join("mesh-dev");
    std::fs::create_dir_all(&pkg_dir)?;

    let exe = std::env::current_exe().context("resolve current mesh-dev binary")?;
    let bin_name = format!("mesh-dev{}", std::env::consts::EXE_SUFFIX);
    std::fs::copy(&exe, pkg_dir.join(&bin_name))
        .context("copy current mesh-dev binary into staged archive")?;

    let plugin_toml = format!(
        "name = \"mesh-dev\"\nversion = \"{}\"\ndescription = \"Lightweight zero-GPU developer & test plugin for Mesh-LLM\"\ncommand = \"mesh-dev\"\n",
        crate::mesh_adapter::VERSION
    );
    std::fs::write(pkg_dir.join("plugin.toml"), plugin_toml)?;

    let manifest = crate::mesh_adapter::build_manifest("http://127.0.0.1:0/v1");
    let pkg_manifest = mesh_llm_plugin::package_manifest_json(&manifest)
        .context("serialize plugin-manifest.json")?;
    std::fs::write(pkg_dir.join("plugin-manifest.json"), pkg_manifest)?;

    let web_ui_dir = pkg_dir.join("web-ui");
    std::fs::create_dir_all(&web_ui_dir)?;
    std::fs::write(
        web_ui_dir.join("register-mesh-plugin-ui.js"),
        include_str!("../../web-ui/register-mesh-plugin-ui.js"),
    )?;

    let archive = tmp_home.join("mesh-dev-local.tar.gz");
    let tar = Command::new("tar")
        .args([
            "-czf",
            &archive.display().to_string(),
            "-C",
            &stage.display().to_string(),
            "mesh-dev",
        ])
        .output()
        .await
        .context("run tar to create local plugin archive")?;
    anyhow::ensure!(
        tar.status.success(),
        "tar failed: {}",
        String::from_utf8_lossy(&tar.stderr)
    );
    Ok(archive)
}

pub(super) fn render_mesh_config(
    cfg: &MeshSuiteConfig,
    command: Option<&str>,
    repo_root: &str,
) -> Result<String> {
    let mut root = toml::Table::new();
    root.insert("version".into(), toml::Value::Integer(1));

    let mut plugins = Vec::new();
    if !cfg.skip_mesh_dev {
        let mut plugin = toml::Table::new();
        plugin.insert("name".into(), toml::Value::String("mesh-dev".into()));
        if let Some(cmd) = command {
            plugin.insert("command".into(), toml::Value::String(cmd.to_string()));
        }
        if !cfg.plugin_args.is_empty() {
            plugin.insert(
                "args".into(),
                toml::Value::Array(
                    cfg.plugin_args
                        .iter()
                        .map(|s| toml::Value::String(s.clone()))
                        .collect(),
                ),
            );
        }
        if cfg.allow_inference_observation {
            plugin.insert(
                "allow_inference_observation".into(),
                toml::Value::Boolean(true),
            );
        }
        if cfg.allow_peer_blocks {
            plugin.insert("allow_peer_blocks".into(), toml::Value::Boolean(true));
        }
        if let Some(settings) = &cfg.settings {
            plugin.insert("settings".into(), toml::Value::Table(settings.clone()));
        }
        if let Some(grant) = &cfg.openai_exchange_grant {
            plugin.insert(
                "openai_exchange_grant".into(),
                toml::Value::Table(grant.clone()),
            );
        }
        if cfg.exclusive_gpu {
            plugin.insert("exclusive_gpu".into(), toml::Value::Boolean(true));
        }
        plugins.push(toml::Value::Table(plugin));
    }
    for extra in &cfg.extra_plugins {
        let mut entry = toml::Table::new();
        entry.insert("name".into(), toml::Value::String(extra.name.clone()));
        if let Some(cmd) = &extra.command {
            entry.insert(
                "command".into(),
                expand_env_toml(toml::Value::String(cmd.clone()), repo_root)?,
            );
        }
        if !extra.args.is_empty() {
            let args = extra
                .args
                .iter()
                .map(|s| expand_env_toml(toml::Value::String(s.clone()), repo_root))
                .collect::<Result<Vec<_>>>()?;
            entry.insert("args".into(), toml::Value::Array(args));
        }
        if !extra.env.is_empty() {
            let mut env_tbl = toml::Table::new();
            for (k, v) in &extra.env {
                env_tbl.insert(
                    k.clone(),
                    expand_env_toml(toml::Value::String(v.clone()), repo_root)?,
                );
            }
            entry.insert("env".into(), toml::Value::Table(env_tbl));
        }
        if extra.exclusive_gpu {
            entry.insert("exclusive_gpu".into(), toml::Value::Boolean(true));
        }
        if extra.allow_inference_observation {
            entry.insert(
                "allow_inference_observation".into(),
                toml::Value::Boolean(true),
            );
        }
        plugins.push(toml::Value::Table(entry));
    }

    if !plugins.is_empty() {
        root.insert("plugin".into(), toml::Value::Array(plugins));
    }
    if !cfg.models.is_empty() {
        let models = cfg
            .models
            .iter()
            .map(|m| expand_env_toml(toml::Value::Table(m.clone()), repo_root))
            .collect::<Result<Vec<_>>>()?;
        root.insert("models".into(), toml::Value::Array(models));
    }
    if let Some(extra) = &cfg.config {
        for (key, value) in extra {
            anyhow::ensure!(
                !root.contains_key(key),
                "suite config table '{key}' collides with a generated key"
            );
            root.insert(key.clone(), expand_env_toml(value.clone(), repo_root)?);
        }
    }
    toml::to_string_pretty(&root).context("serialize generated mesh-llm config.toml")
}

/// Native runtime cache the node should use. The node runs with a temp `HOME` and
/// `XDG_CACHE_HOME`, so it would never see a runtime installed by `mesh-llm runtime install`.
/// An explicit `MESH_LLM_NATIVE_RUNTIME_CACHE_DIR` wins, then the invoking user's default
/// `<cache>/skippy/native-runtimes`. `None` when `SKIPPY_NATIVE_RUNTIME_CACHE_DIR` is set:
/// that one is inherited as is.
pub(super) fn native_runtime_cache_dir(
    env: impl Fn(&str) -> Option<String>,
    user_cache_dir: Option<PathBuf>,
) -> Option<PathBuf> {
    let set = |key: &str| env(key).filter(|v| !v.is_empty());
    if set("SKIPPY_NATIVE_RUNTIME_CACHE_DIR").is_some() {
        return None;
    }
    if let Some(dir) = set("MESH_LLM_NATIVE_RUNTIME_CACHE_DIR") {
        return Some(PathBuf::from(dir));
    }
    user_cache_dir
        .map(|cache| cache.join("skippy").join("native-runtimes"))
        .filter(|dir| dir.is_dir())
}

pub(super) fn keep_log(dir: &Path, suite_name: &str, log: &Path) {
    let safe: String = suite_name
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let _ = std::fs::create_dir_all(dir);
    let dest = dir.join(format!("{safe}-{nanos}.log"));
    if std::fs::copy(log, &dest).is_ok() {
        eprintln!("    mesh-llm log kept at {}", dest.display());
    }
}

pub(super) async fn wait_console_ready(
    console_port: u16,
    require_mesh_dev: bool,
    limit: Duration,
) -> Result<()> {
    let deadline = Instant::now() + limit;
    loop {
        if let Ok(resp) = http_request(
            console_port,
            "GET",
            "/api/plugins",
            &BTreeMap::new(),
            None,
            Duration::from_secs(2),
        )
        .await
            && resp.status == 200
            && (!require_mesh_dev || resp.body.contains("mesh-dev"))
        {
            return Ok(());
        }
        if Instant::now() >= deadline {
            bail!("mesh-llm console port {console_port} did not become ready within {limit:?}");
        }
        sleep(Duration::from_millis(250)).await;
    }
}

pub(super) async fn fetch_invite_token(console_port: u16, limit: Duration) -> Result<String> {
    let deadline = Instant::now() + limit;
    loop {
        if let Ok(resp) = http_request(
            console_port,
            "GET",
            "/api/status",
            &BTreeMap::new(),
            None,
            Duration::from_secs(2),
        )
        .await
            && resp.status == 200
            && let Ok(v) = serde_json::from_str::<serde_json::Value>(&resp.body)
            && let Some(tok) = v["token"].as_str()
            && !tok.is_empty()
        {
            return Ok(tok.to_string());
        }
        if Instant::now() >= deadline {
            bail!(
                "mesh-llm console port {console_port} did not publish invite token within {limit:?}"
            );
        }
        sleep(Duration::from_millis(200)).await;
    }
}

pub(super) fn allocate_free_port() -> Result<u16> {
    let listener =
        std::net::TcpListener::bind("127.0.0.1:0").context("bind ephemeral port for suite node")?;
    Ok(listener.local_addr()?.port())
}

pub(super) async fn wait_for_model(port: u16, model: &str, limit: Duration) -> Result<()> {
    let deadline = Instant::now() + limit;
    loop {
        if let Ok(resp) = http_request(
            port,
            "GET",
            "/v1/models",
            &BTreeMap::new(),
            None,
            Duration::from_secs(2),
        )
        .await
            && resp.status == 200
            && resp.body.contains(model)
        {
            return Ok(());
        }
        if Instant::now() >= deadline {
            bail!("model '{model}' not advertised on port {port} within {limit:?}");
        }
        sleep(Duration::from_millis(250)).await;
    }
}

pub(super) fn create_temp_home(suite_name: &str) -> Result<PathBuf> {
    let safe: String = suite_name
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let dir = std::env::temp_dir().join(format!(
        "mesh-dev-suite-{safe}-{}-{:x}",
        std::process::id(),
        nanos & 0xffff_ffff
    ));
    std::fs::create_dir_all(&dir)?;
    Ok(dir)
}

pub(super) struct TempDirGuard(pub PathBuf);
impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

pub(super) fn tail_file(path: &Path, lines: usize) -> String {
    let Ok(content) = std::fs::read_to_string(path) else {
        return String::new();
    };
    let all: Vec<&str> = content.lines().collect();
    let start = all.len().saturating_sub(lines);
    all[start..].join("\n")
}
