use std::time::Duration;

use anyhow::{Context, Result};
use clap::Parser;
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

use mesh_dev::cli::{Cli, Command};
use mesh_dev::mem_probe::{probe_memory, recommended_native_long_tokens};
use mesh_dev::mesh_adapter::{build_app_state, build_manifest_with_options, run_mesh_plugin};
use mesh_dev::server::serve_with_state_and_api_key;
use mesh_dev::suite::{SuiteRunOptions, run_suites};
use mesh_dev::worker::run_worker_process;

fn main() -> Result<()> {
    // Log strictly to stderr so stdout stays clean for Mesh-LLM plugin IPC and CLI JSON output.
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();

    if cli.print_package_manifest {
        let dev = match &cli.command {
            Some(
                Command::Plugin { dev } | Command::Manifest { dev } | Command::Serve { dev, .. },
            ) => dev,
            _ => &cli.plugin_args,
        };
        let manifest =
            build_manifest_with_options("http://127.0.0.1:0/v1", dev.resolved_plugin_name(), dev);
        println!("{}", mesh_llm_plugin::package_manifest_json(&manifest)?);
        return Ok(());
    }

    if let Some(Command::Manifest { dev }) = cli.command {
        let manifest =
            build_manifest_with_options("http://127.0.0.1:0/v1", dev.resolved_plugin_name(), &dev);
        println!("{}", mesh_llm_plugin::package_manifest_json(&manifest)?);
        return Ok(());
    }

    if let Some(Command::MemProbe { gpu_probe }) = cli.command {
        let snap = probe_memory(gpu_probe);
        println!("{}", serde_json::to_string_pretty(&snap)?);
        return Ok(());
    }

    if let Some(Command::Check {
        mesh_llm,
        gpu_probe,
        json,
    }) = cli.command
    {
        return run_check_command(&mesh_llm, gpu_probe, json);
    }

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .context("build tokio runtime")?;

    let result = rt.block_on(async move {
        match cli.command {
            Some(Command::TestSuite {
                suites,
                mesh_llm,
                archive,
                port,
                console_port,
                bind_port,
                repeat,
                keep_logs,
            }) => {
                let opts = SuiteRunOptions {
                    mesh_llm_bin: mesh_llm,
                    archive,
                    port,
                    console_port,
                    bind_port,
                    repeat,
                    keep_logs,
                };
                run_suites(&suites, &opts).await
            }
            Some(Command::Serve { host, port, dev }) => {
                let state = build_app_state(&dev);
                let addr = format!("{host}:{port}");
                let listener = TcpListener::bind(&addr)
                    .await
                    .with_context(|| format!("bind standalone HTTP listener on {addr}"))?;
                let bound = listener.local_addr()?;
                tracing::info!(
                    addr = %bound,
                    models = state.enabled_models.len(),
                    "starting standalone mesh-dev OpenAI server"
                );
                let shutdown_state = state.clone();
                tokio::spawn(async move {
                    let _ = tokio::signal::ctrl_c().await;
                    shutdown_state.request_shutdown();
                });
                serve_with_state_and_api_key(listener, state, dev.api_key).await
            }
            Some(Command::Plugin { dev }) => run_mesh_plugin(dev).await,
            Some(Command::Worker) => run_worker_process().await,
            None => run_mesh_plugin(cli.plugin_args).await,
            Some(Command::Manifest { .. } | Command::MemProbe { .. } | Command::Check { .. }) => {
                unreachable!()
            }
        }
    });

    // Bound runtime teardown so host EOF / SIGTERM always exits promptly.
    rt.shutdown_timeout(Duration::from_secs(2));
    result
}

fn find_ca_bundle() -> Option<String> {
    if let Ok(p) = std::env::var("SSL_CERT_FILE")
        && std::path::Path::new(&p).is_file()
    {
        return Some(p);
    }
    for candidate in [
        "/etc/ssl/certs/ca-certificates.crt",
        "/etc/pki/tls/certs/ca-bundle.crt",
        "/etc/ssl/cert.pem",
    ] {
        if std::path::Path::new(candidate).is_file() {
            return Some(candidate.to_string());
        }
    }
    None
}

fn run_check_command(
    mesh_llm: &str,
    gpu_probe: mesh_dev::cli::GpuProbeMode,
    json_out: bool,
) -> Result<()> {
    let snap = probe_memory(gpu_probe);
    let recommended_tokens = recommended_native_long_tokens(&snap);
    let mesh_version = std::process::Command::new(mesh_llm)
        .arg("--version")
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string());
    let ca_bundle = find_ca_bundle();
    let report = serde_json::json!({
        "mesh_llm_bin": mesh_llm,
        "mesh_llm_version": mesh_version,
        "ca_bundle": ca_bundle,
        "recommended_native_long_tokens": recommended_tokens,
        "memory": snap,
    });
    if json_out {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        println!(
            "mesh-dev check: tier={:?} topology={:?} mem_avail_mb={:?} zram_kb={:?} disk_swap_kb={:?}",
            snap.tier,
            snap.topology,
            snap.mem_available_kb.map(|k| k / 1024),
            snap.zram_swap_kb,
            snap.disk_swap_kb,
        );
        println!(
            "  mesh-llm: {}",
            mesh_version
                .as_deref()
                .unwrap_or("NOT FOUND (pass --mesh-llm)")
        );
        println!(
            "  ca_bundle: {}",
            ca_bundle.as_deref().unwrap_or(
                "NONE (needed for HTTPS probes, and plain-HTTP probes on mesh-llm <= 0.80.0 before Mesh-LLM/mesh-llm#3196)"
            )
        );
        println!("  recommended MESH_DEV_NATIVE_LONG_TOKENS={recommended_tokens}");
    }
    Ok(())
}
