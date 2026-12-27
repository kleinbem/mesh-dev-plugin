//! Native Mesh-LLM v3 plugin adapter hosting the embedded OpenAI-compatible dev server,
//! supervision fault-injection operations, live inference observation subscriber,
//! OpenAI exchange lifecycle observer (with admission & sha256-v1 side streams),
//! config schema, stapled HTTP routes, full MCP projection (tools/resources/prompts/completions/tasks),
//! virtual model orchestration, optional request transforms, plugin keys, peer blocks,
//! local channels, and mesh events.

mod args;
mod manifest;
mod observation;
mod ops;
mod plugin;

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use mesh_llm_plugin::PluginRuntime;
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;

use crate::cli::DevArgs;
use crate::faults::FaultController;
use crate::inspector::Inspector;
use crate::managed_models::load_managed_model_plans;
use crate::models::ModelDefaults;
use crate::server::AppState;
use crate::worker::WorkerCoordinator;

pub use crate::faults::{ExchangePolicy, TransformPolicy};
pub use manifest::{build_manifest, build_manifest_with_options};
pub use plugin::{build_plugin, build_plugin_with_managed};

pub const VERSION: &str = env!("CARGO_PKG_VERSION");
pub const DEFAULT_PLUGIN_NAME: &str = "mesh-dev";
const ENDPOINT_ID: &str = "mesh-dev";
const TRANSCRIPTION_ENDPOINT_ID: &str = "mesh-dev-transcription";

/// Aborts a spawned background task automatically when dropped.
pub struct AbortOnDrop(Option<JoinHandle<()>>);

impl AbortOnDrop {
    pub(super) fn new(handle: JoinHandle<()>) -> Self {
        Self(Some(handle))
    }

    pub(super) fn take(&mut self) -> Option<JoinHandle<()>> {
        self.0.take()
    }
}

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
        }
    }
}

pub fn build_app_state(args: &DevArgs) -> AppState {
    let enabled_models = args.resolved_models();
    let allow_dynamic_models = args.models.is_empty();
    let defaults = ModelDefaults {
        slow_ttft_ms: args.slow_ttft_ms,
        slow_sse_interval_ms: args.slow_sse_interval_ms,
        token_delay_ms: args.token_delay_ms,
        mid_stream_chunks: args.mid_stream_chunks,
        gpu_probe: args.gpu_probe,
    };
    let faults = FaultController::new(args.unhealthy_on_start.clone(), args.total_startup_delay());
    let inspector = Inspector::new(args.ring_capacity);
    let mut state = AppState::with_simulated_ram(
        enabled_models,
        allow_dynamic_models,
        defaults,
        args.max_concurrency,
        faults,
        inspector,
        args.simulate_ram_mb,
    );
    state.model_sizes_b = args.model_sizes_b.iter().cloned().collect();
    state
}

pub async fn run_mesh_plugin(dev_args: DevArgs) -> Result<()> {
    if let Some(code) = dev_args.exit_on_start {
        tracing::warn!(exit_code = code, "exiting on start as requested");
        std::process::exit(code);
    }

    let (managed_plans, managed_config_error) = match load_managed_model_plans() {
        Ok(plans) => (plans, None),
        Err(err) => (Vec::new(), Some(format!("{err:#}"))),
    };

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .context("bind ephemeral loopback port for mesh-dev plugin")?;
    let port = listener.local_addr()?.port();
    let endpoint_base = format!("http://127.0.0.1:{port}/v1");

    let state = build_app_state(&dev_args);
    let worker_coord = dev_args
        .isolated_worker
        .then(|| WorkerCoordinator::new(dev_args.clone(), state.clone()));
    let listener_slot = Arc::new(Mutex::new(Some(listener)));
    let server_handle_slot = Arc::new(Mutex::new(None));
    let observation_handle_slot = Arc::new(Mutex::new(None));

    let plugin = build_plugin_with_managed(
        endpoint_base,
        state.clone(),
        dev_args,
        listener_slot,
        server_handle_slot.clone(),
        observation_handle_slot.clone(),
        managed_plans,
        managed_config_error,
        worker_coord.clone(),
    );

    let result = tokio::select! {
        res = PluginRuntime::run(plugin) => res,
        sig = shutdown_signal() => sig.map_err(anyhow::Error::msg),
    };

    // Signal shutdown immediately so in-flight streams and background tasks exit promptly.
    state.request_shutdown();
    if let Some(coord) = worker_coord {
        coord.shutdown_cleanly().await;
    }
    if let Some(mut obs_guard) = observation_handle_slot.lock().await.take()
        && let Some(handle) = obs_guard.take()
    {
        handle.abort();
        let _ = handle.await;
    }
    if let Some(mut server_guard) = server_handle_slot.lock().await.take()
        && let Some(mut handle) = server_guard.take()
        && tokio::time::timeout(Duration::from_secs(2), &mut handle)
            .await
            .is_err()
    {
        tracing::warn!("mesh-dev HTTP server drain timed out after 2s; aborting");
        handle.abort();
        let _ = handle.await;
    }
    result
}

async fn shutdown_signal() -> Result<(), String> {
    #[cfg(unix)]
    {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut term) => {
                tokio::select! {
                    _ = term.recv() => return Ok(()),
                    res = tokio::signal::ctrl_c() => {
                        match res {
                            Ok(()) => return Ok(()),
                            Err(err) => {
                                tracing::warn!("failed to register Ctrl-C handler; waiting on SIGTERM: {err}");
                                let _ = term.recv().await;
                                return Ok(());
                            }
                        }
                    }
                }
            }
            Err(err) => {
                tracing::warn!("failed to register SIGTERM handler; falling back to Ctrl-C: {err}");
            }
        }
    }
    tokio::signal::ctrl_c()
        .await
        .map_err(|err| format!("failed to register shutdown signal handler: {err}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::capabilities::VIRTUAL_MODEL_ID;
    use mesh_llm_plugin::Plugin;

    #[test]
    fn transcription_endpoint_is_declared_only_when_asked_for() {
        let base = "http://127.0.0.1:1/v1";
        let plain = build_manifest_with_options(base, DEFAULT_PLUGIN_NAME, &DevArgs::default());
        assert_eq!(plain.endpoints.len(), 1);

        let args = DevArgs {
            transcription_endpoint: true,
            ..DevArgs::default()
        };
        let manifest = build_manifest_with_options(base, DEFAULT_PLUGIN_NAME, &args);
        let endpoint = manifest
            .endpoints
            .iter()
            .find(|e| e.endpoint_id == TRANSCRIPTION_ENDPOINT_ID)
            .expect("transcription endpoint");
        assert_eq!(endpoint.protocol.as_deref(), Some("transcription_v1"));
        assert_eq!(
            endpoint.address.as_deref(),
            Some("http://127.0.0.1:1/transcription/v1")
        );
    }

    #[test]
    fn manifest_declares_managed_openai_endpoint_and_full_contract_surfaces() {
        let state = build_app_state(&DevArgs::default());
        let plugin = build_plugin(
            "http://127.0.0.1:1/v1".to_string(),
            state,
            DevArgs::default(),
            Arc::new(Mutex::new(None)),
            Arc::new(Mutex::new(None)),
            Arc::new(Mutex::new(None)),
        );
        let manifest = plugin.manifest().expect("manifest");
        assert_eq!(manifest.endpoints.len(), 1);
        assert!(manifest.endpoints[0].managed_by_plugin);
        assert_eq!(
            manifest.endpoints[0].protocol.as_deref(),
            Some("openai_compatible")
        );
        let schema = manifest.config_schema.as_ref().expect("config_schema");
        assert!(schema.settings.iter().any(|s| s.key == "endpoint_url"));
        let web_ui = manifest.web_ui.as_ref().expect("web_ui");
        assert_eq!(web_ui.bundles.len(), 1);
        assert_eq!(web_ui.pages.len(), 1);
        assert_eq!(web_ui.config_sections.len(), 1);
        assert_eq!(manifest.http_bindings.len(), 3);
        assert_eq!(manifest.resources.len(), 2);
        assert_eq!(manifest.resource_templates.len(), 1);
        assert_eq!(manifest.prompts.len(), 1);
        assert_eq!(manifest.completions.len(), 1);
        assert_eq!(manifest.virtual_models.len(), 1);
        assert_eq!(manifest.virtual_models[0].model_id, VIRTUAL_MODEL_ID);
        assert!(manifest.inference_observation.is_some());
        assert!(!manifest.inference_observation.as_ref().unwrap().required);
        assert!(manifest.openai_exchange_hook.is_some());
        assert!(!manifest.openai_exchange_hook.as_ref().unwrap().required);
        assert!(manifest.plugin_status.is_some());
        assert!(!manifest.plugin_status.as_ref().unwrap().required);
        assert!(
            manifest
                .operations
                .iter()
                .any(|op| op.name == "inject_crash")
        );
        assert!(
            manifest
                .operations
                .iter()
                .any(|op| op.name == "inspect_recent")
        );
        assert!(
            manifest
                .operations
                .iter()
                .any(|op| op.name == "create_task")
        );
        assert!(
            manifest
                .operations
                .iter()
                .any(|op| op.name == "set_keep_memory")
        );
        assert_eq!(manifest.operations.len(), 22);
        assert!(manifest.peer_evidence_verifier.is_none());

        let verifier_args = DevArgs {
            enable_peer_evidence_verifier: true,
            ..DevArgs::default()
        };
        let verifier_manifest = build_manifest_with_options(
            "http://127.0.0.1:0/v1",
            DEFAULT_PLUGIN_NAME,
            &verifier_args,
        );
        let verifier = mesh_llm_plugin::peer_evidence::validate_manifest(&verifier_manifest)
            .expect("valid peer_evidence_verifier")
            .expect("peer_evidence_verifier present");
        assert_eq!(verifier.namespace, "mesh-dev.evidence.v1");
        assert_eq!(verifier.handler, "verify_peer_evidence");
    }
}
