//! Mesh-LLM SimplePlugin wiring: lifecycle hooks, MCP routers, and fault-injected probes.

use std::sync::Arc;
use std::time::Duration;

use mesh_llm_plugin::models::ASSET_CAPABILITY;
use mesh_llm_plugin::openai_exchange::{
    OpenAiAdmissionDecision, OpenAiExchangeDecision, OpenAiExchangeEvent,
};
use mesh_llm_plugin::{
    MeshVisibility, OperationRouter, PROTOCOL_VERSION, PluginError, PluginMetadata,
    PluginStartupPolicy, SimplePlugin, TaskStore, host_capabilities, plugin_server_info_full,
};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;

use crate::capabilities::{
    SharedTaskStore, apply_request_transform, build_completion_router, build_prompt_router,
    build_resource_router, build_task_router, build_virtual_model_router, handle_open_stream,
};
use crate::cli::DevArgs;
use crate::faults::{ExchangePolicyDecision, HealthFaultMode};
use crate::managed_models::{ManagedModelPlan, prepare_managed_models};
use crate::mem_probe::read_self_rss_kb;
use crate::server::{AppState, serve_with_state_and_api_key};
use crate::worker::{WorkerCoordinator, serve_with_coordinator};

use super::args::NegotiatedCaps;
use super::manifest::build_manifest_with_options;
use super::observation::spawn_observation_task;
use super::ops::register_operations;
use super::{AbortOnDrop, VERSION};

pub fn build_plugin(
    endpoint_base: String,
    state: AppState,
    dev_args: DevArgs,
    listener_slot: Arc<Mutex<Option<TcpListener>>>,
    server_handle_slot: Arc<Mutex<Option<AbortOnDrop>>>,
    observation_handle_slot: Arc<Mutex<Option<AbortOnDrop>>>,
) -> SimplePlugin {
    build_plugin_with_managed(
        endpoint_base,
        state,
        dev_args,
        listener_slot,
        server_handle_slot,
        observation_handle_slot,
        Vec::new(),
        None,
        None,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "plugin adapter wiring takes all subsystem handles"
)]
pub fn build_plugin_with_managed(
    endpoint_base: String,
    state: AppState,
    dev_args: DevArgs,
    listener_slot: Arc<Mutex<Option<TcpListener>>>,
    server_handle_slot: Arc<Mutex<Option<AbortOnDrop>>>,
    observation_handle_slot: Arc<Mutex<Option<AbortOnDrop>>>,
    managed_plans: Vec<ManagedModelPlan>,
    managed_config_error: Option<String>,
    worker_coord: Option<WorkerCoordinator>,
) -> SimplePlugin {
    let plugin_name = dev_args.resolved_plugin_name().to_string();
    let manifest = build_manifest_with_options(&endpoint_base, &plugin_name, &dev_args);
    let capabilities = manifest.capabilities.clone();
    let metadata = PluginMetadata::new(
        plugin_name.clone(),
        VERSION,
        plugin_server_info_full(
            plugin_name.clone(),
            VERSION,
            "Mesh-LLM Developer & Test Plugin",
            "Zero-GPU programmable fake OpenAI models, supervision fault injection, full plugin-contract exerciser, and live inspector.",
            Some(
                "Configure [[plugin]] name = \"mesh-dev\" (optionally with allow_inference_observation = true, allow_peer_blocks = true, [plugin.settings], and [plugin.openai_exchange_grant]).",
            ),
        ),
    )
    .with_startup_policy(PluginStartupPolicy::Any)
    .with_capabilities(capabilities)
    .with_manifest(manifest);

    let negotiated_caps = Arc::new(Mutex::new(NegotiatedCaps {
        inference_observation: false,
        openai_exchange: false,
        plugin_status: false,
        plugin_keys: false,
        peer_blocks: false,
        request_transform: false,
        local_channels: false,
    }));
    let task_store: SharedTaskStore = Arc::new(Mutex::new(TaskStore::default()));

    let mut router = OperationRouter::new();
    register_operations(
        &mut router,
        &plugin_name,
        &endpoint_base,
        state.clone(),
        negotiated_caps.clone(),
        observation_handle_slot.clone(),
        task_store.clone(),
        dev_args.enable_request_transform,
    );

    let init_startup_disabled = dev_args.startup_disabled.clone();
    let init_delay_ms = dev_args.init_delay_ms;
    let init_allow_public_mesh = dev_args.allow_public_mesh;
    let startup_delay = dev_args.total_startup_delay();
    let has_managed_models = !managed_plans.is_empty();
    let init_managed_error = managed_config_error;
    let init_caps = negotiated_caps;
    let init_state = state.clone();

    let health_state = state.clone();
    let health_endpoint = endpoint_base;
    let health_server_slot = server_handle_slot.clone();

    let on_init_state = state.clone();
    let on_init_obs_slot = observation_handle_slot;
    let on_init_api_key = dev_args.api_key.clone();
    let on_init_plans = Arc::new(Mutex::new(Some(managed_plans)));
    let on_init_coord = worker_coord;

    let exchange_state = state.clone();
    let transform_state = state.clone();
    let stream_state = state.clone();
    let mesh_event_state = state.clone();
    let channel_state = state.clone();

    let mut plugin = SimplePlugin::new(metadata)
        .with_operation_router(router)
        .with_resource_router(build_resource_router(state.clone()))
        .with_prompt_router(build_prompt_router())
        .with_completion_router(build_completion_router(state.clone()))
        .with_task_router(build_task_router(task_store))
        .with_virtual_model_router(build_virtual_model_router(state))
        .on_initialize(move |request, _| {
            let startup_disabled = init_startup_disabled.clone();
            let init_managed_error = init_managed_error.clone();
            let init_caps = init_caps.clone();
            let init_state = init_state.clone();
            Box::pin(async move {
                if init_delay_ms > 0 {
                    tokio::select! {
                        biased;
                        _ = init_state.shutdown_notified() => {},
                        _ = tokio::time::sleep(Duration::from_millis(init_delay_ms)) => {},
                    }
                }
                if request.host_protocol_version != PROTOCOL_VERSION {
                    return Err(PluginError::startup_disabled(format!(
                        "incompatible Mesh plugin protocol: host={}, plugin={PROTOCOL_VERSION}",
                        request.host_protocol_version
                    )));
                }
                if request.mesh_visibility == MeshVisibility::Public && !init_allow_public_mesh {
                    return Err(PluginError::startup_disabled(
                        "mesh-dev refuses public meshes by default (pass --allow-public-mesh to override)",
                    ));
                }
                if let Some(reason) = startup_disabled {
                    return Err(PluginError::startup_disabled(reason));
                }
                if let Some(err) = init_managed_error {
                    return Err(PluginError::startup_disabled(format!(
                        "invalid managed model configuration: {err}"
                    )));
                }
                if has_managed_models
                    && !request
                        .host_capabilities
                        .iter()
                        .any(|cap| cap == ASSET_CAPABILITY)
                {
                    return Err(PluginError::startup_disabled(format!(
                        "managed models require host capability {ASSET_CAPABILITY}"
                    )));
                }
                if !request.settings_json.trim().is_empty()
                    && let Ok(parsed) = serde_json::from_str::<Value>(&request.settings_json)
                {
                    init_state.faults.set_received_settings(Some(parsed));
                }
                let has = |cap: &str| request.host_capabilities.iter().any(|c| c == cap);
                let mut caps = init_caps.lock().await;
                caps.inference_observation = has(host_capabilities::LOCAL_INFERENCE_OBSERVATION);
                caps.openai_exchange = has(host_capabilities::OPENAI_EXCHANGE);
                caps.plugin_status = has(host_capabilities::PLUGIN_STATUS);
                caps.plugin_keys = has(host_capabilities::PLUGIN_KEYS);
                caps.peer_blocks = has(host_capabilities::PEER_BLOCKS);
                caps.request_transform = has(host_capabilities::REQUEST_TRANSFORM);
                caps.local_channels = has(host_capabilities::LOCAL_CHANNELS);
                Ok(())
            })
        })
        .on_initialized(move |context| {
            let state = on_init_state.clone();
            let listener_slot = listener_slot.clone();
            let server_handle_slot = server_handle_slot.clone();
            let obs_slot = on_init_obs_slot.clone();
            let on_init_api_key = on_init_api_key.clone();
            let on_init_coord = on_init_coord.clone();
            let on_init_plans = on_init_plans.clone();
            let owned_ctx = context.owned();
            Box::pin(async move {
                // Arm startup loading delay after initialization completes so `--init-delay-ms`
                // does not consume the loading window before `/v1/models` is served.
                if !startup_delay.is_zero() {
                    state.faults.set_loading_delay(startup_delay);
                }

                if !owned_ctx.host_supports(host_capabilities::LOCAL_INFERENCE_OBSERVATION) {
                    state.inspector.set_observation_status(
                        "unsupported",
                        Some("host does not advertise local_inference_observation.v1".into()),
                    );
                } else {
                    state
                        .inspector
                        .set_observation_status("subscribing", None);
                }

                if let Some(listener) = listener_slot.lock().await.take() {
                    let serve_state = state.clone();
                    let api_key = on_init_api_key.clone();
                    let coord = on_init_coord.clone();
                    let handle = tokio::spawn(async move {
                        let res = if let Some(coord) = coord {
                            serve_with_coordinator(listener, coord).await
                        } else {
                            serve_with_state_and_api_key(listener, serve_state, api_key).await
                        };
                        if let Err(err) = res {
                            tracing::error!("mesh-dev HTTP server exited with error: {err:#}");
                        }
                    });
                    *server_handle_slot.lock().await = Some(AbortOnDrop::new(handle));
                }

                if let Some(plans) = on_init_plans.lock().await.take()
                    && !plans.is_empty()
                {
                    let prep_state = state.clone();
                    let prep_ctx = owned_ctx.clone();
                    tokio::spawn(async move {
                        match prepare_managed_models(&prep_ctx, &plans).await {
                            Ok(prepared) => {
                                tracing::info!(count = prepared.len(), "prepared managed model assets");
                                prep_state.set_prepared_models(prepared);
                            }
                            Err(err) => {
                                tracing::error!("failed to prepare managed model assets: {err:#}");
                            }
                        }
                    });
                }

                if owned_ctx.host_supports(host_capabilities::LOCAL_INFERENCE_OBSERVATION) {
                    let obs_handle = spawn_observation_task(owned_ctx, state.clone());
                    *obs_slot.lock().await = Some(AbortOnDrop::new(obs_handle));
                }

                Ok(())
            })
        })
        .with_health(move |_context| {
            let state = health_state.clone();
            let endpoint = health_endpoint.clone();
            let server_slot = health_server_slot.clone();
            Box::pin(async move {
                match state.faults.health_mode() {
                    HealthFaultMode::Ok => {}
                    HealthFaultMode::Error { detail } => {
                        anyhow::bail!("{detail}");
                    }
                    HealthFaultMode::Hang { hang_ms } => match hang_ms {
                        Some(ms) => {
                            tokio::select! {
                                biased;
                                _ = state.shutdown_notified() => {
                                    anyhow::bail!("mesh-dev shutting down during health hang");
                                }
                                _ = tokio::time::sleep(Duration::from_millis(ms)) => {}
                            }
                        }
                        None => {
                            state.shutdown_notified().await;
                            anyhow::bail!("mesh-dev shutting down during health hang");
                        }
                    },
                }

                if let Some(guard) = server_slot.lock().await.as_ref()
                    && guard.0.as_ref().is_some_and(JoinHandle::is_finished)
                {
                    anyhow::bail!("mesh-dev HTTP server task exited unexpectedly");
                }

                let rss_kb = read_self_rss_kb().unwrap_or(0);
                let loading_remaining_ms = state.faults.loading_remaining_ms();
                if loading_remaining_ms > 0 {
                    return Ok(format!(
                        "endpoint={endpoint} instance={} pid={} models=0 state=loading remaining_ms={loading_remaining_ms} rss_kb={rss_kb}",
                        state.faults.instance_id(),
                        state.faults.pid(),
                    ));
                }
                Ok(format!(
                    "endpoint={endpoint} instance={} pid={} models={} state=ready rss_kb={rss_kb}",
                    state.faults.instance_id(),
                    state.faults.pid(),
                    state.enabled_models.len()
                ))
            })
        })
        .with_openai_exchange_handler(move |_handler_name, event_json, _context| {
            let state = exchange_state.clone();
            Box::pin(async move {
                let parsed = match OpenAiExchangeEvent::parse(&event_json) {
                    Ok(event) => {
                        state.inspector.record_exchange_event(&event);
                        Some(event)
                    }
                    Err(err) => {
                        tracing::warn!("failed to parse OpenAiExchangeEvent: {err}");
                        None
                    }
                };
                let policy = state.faults.exchange_policy();
                let is_pre_dispatch = parsed.as_ref().is_some_and(|e| {
                    e.phase == "request_received" || e.phase == "backend_selected"
                });
                let matches_deny_model = policy.deny_model.as_deref().is_none_or(|target| {
                    parsed
                        .as_ref()
                        .and_then(|e| e.model.as_deref())
                        .is_some_and(|m| m == target)
                });
                let matches_deny_phase = policy.deny_phase.as_deref().is_none_or(|phase| {
                    parsed.as_ref().is_some_and(|e| e.phase == phase)
                });
                let (decision, reason) = match policy.decision {
                    ExchangePolicyDecision::Abstain => (OpenAiAdmissionDecision::Abstain, None),
                    ExchangePolicyDecision::Allow => {
                        if is_pre_dispatch {
                            (OpenAiAdmissionDecision::Allow, None)
                        } else {
                            (OpenAiAdmissionDecision::Abstain, None)
                        }
                    }
                    ExchangePolicyDecision::Deny => {
                        if is_pre_dispatch && matches_deny_model && matches_deny_phase {
                            (
                                OpenAiAdmissionDecision::Deny,
                                Some(
                                    policy
                                        .reason
                                        .unwrap_or_else(|| "denied by mesh-dev exchange policy".into()),
                                ),
                            )
                        } else {
                            (OpenAiAdmissionDecision::Abstain, None)
                        }
                    }
                };
                let is_request_received = parsed
                    .as_ref()
                    .is_some_and(|e| e.phase == "request_received");
                let (annotations, response_headers) = if is_request_received {
                    (policy.annotations, policy.response_headers)
                } else {
                    (Vec::new(), Vec::new())
                };
                Ok(OpenAiExchangeDecision {
                    decision,
                    reason,
                    annotations,
                    response_headers,
                    ..Default::default()
                })
            })
        })
        .on_open_stream(move |request, _ctx| {
            let state = stream_state.clone();
            Box::pin(async move { handle_open_stream(request, state).await })
        })
        .on_mesh_event(move |event, _ctx| {
            let state = mesh_event_state.clone();
            Box::pin(async move {
                state.inspector.record_runtime_event(
                    "mesh_event",
                    format!("{:?}", event.kind),
                    json!({
                        "mesh_id": event.mesh_id,
                        "peer": event.peer.map(|p| p.peer_id),
                    }),
                );
                Ok(())
            })
        })
        .on_channel_message(move |message, _ctx| {
            let state = channel_state.clone();
            Box::pin(async move {
                let text = String::from_utf8_lossy(&message.body).into_owned();
                state.inspector.record_runtime_event(
                    "channel_message",
                    message.channel,
                    json!({
                        "source_peer_id": message.source_peer_id,
                        "message_kind": message.message_kind,
                        "payload": text,
                    }),
                );
                Ok(())
            })
        });

    if dev_args.enable_request_transform {
        plugin = plugin.with_request_transform(move |input, _ctx| {
            let state = transform_state.clone();
            Box::pin(async move { apply_request_transform(&state, input) })
        });
    }

    plugin
}
