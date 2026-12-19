//! Native Mesh-LLM v3 plugin adapter hosting the embedded OpenAI-compatible dev server,
//! supervision fault-injection operations, live inference observation subscriber,
//! OpenAI exchange lifecycle observer (with admission & sha256-v1 side streams),
//! config schema, stapled HTTP routes, full MCP projection (tools/resources/prompts/completions/tasks),
//! virtual model orchestration, optional request transforms, plugin keys, peer blocks,
//! local channels, and mesh events.

mod args;
mod observation;
mod ops;

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use mesh_llm_plugin::inference_observation::inference_observation;
use mesh_llm_plugin::models::ASSET_CAPABILITY;
use mesh_llm_plugin::openai_exchange::{
    OpenAiAdmissionDecision, OpenAiExchangeDecision, OpenAiExchangeEvent, openai_exchange_hook,
};
use mesh_llm_plugin::peer_evidence::{PeerEvidenceVerificationRequest, peer_evidence_verifier};
use mesh_llm_plugin::plugin_status::plugin_status;
use mesh_llm_plugin::request_transform::request_transform;
use mesh_llm_plugin::{
    MeshVisibility, OperationRouter, PROTOCOL_VERSION, PluginError, PluginMetadata, PluginRuntime,
    PluginStartupPolicy, SimplePlugin, TaskStore, capability, completion, host_capabilities,
    http_get, http_post, local_channel, mesh_event_local_accepting, mesh_event_local_standby,
    mesh_event_mesh_id_updated, mesh_event_peer_down, mesh_event_peer_up, mesh_event_peer_updated,
    openai_http_inference_endpoint, operation, plugin_manifest, plugin_server_info_full,
    prompt_service, proto, resource, resource_template_service, virtual_model,
};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;

use crate::capabilities::{
    LOCAL_BUS_CHANNEL, SharedTaskStore, VIRTUAL_MODEL_HANDLER, VIRTUAL_MODEL_ID,
    apply_request_transform, build_completion_router, build_config_schema, build_prompt_router,
    build_resource_router, build_task_router, build_virtual_model_router, build_web_ui,
    handle_open_stream,
};
use crate::cli::DevArgs;
use crate::faults::{ExchangePolicyDecision, FaultController, HealthFaultMode};
use crate::inspector::Inspector;
use crate::managed_models::{ManagedModelPlan, load_managed_model_plans, prepare_managed_models};
use crate::mem_probe::read_self_rss_kb;
use crate::models::ModelDefaults;
use crate::server::{AppState, serve_with_state_and_api_key};
use crate::worker::{WorkerCoordinator, serve_with_coordinator};

use args::{
    AnnounceKeyArgs, ClearArgs, CreateTaskArgs, EmptyArgs, InjectCrashArgs, InjectHealthArgs,
    InjectHttpFaultArgs, InspectRecentArgs, NegotiatedCaps, PeerBlockArgs, PublishStatusArgs,
    SendChannelArgs, SetKeepMemoryArgs, SetModelOverrideArgs,
};
use observation::spawn_observation_task;
use ops::register_operations;

pub use crate::faults::{ExchangePolicy, TransformPolicy};

pub const VERSION: &str = env!("CARGO_PKG_VERSION");
pub const DEFAULT_PLUGIN_NAME: &str = "mesh-dev";
const ENDPOINT_ID: &str = "mesh-dev";
const TRANSCRIPTION_ENDPOINT_ID: &str = "mesh-dev-transcription";

/// Aborts a spawned background task automatically when dropped.
pub struct AbortOnDrop(Option<JoinHandle<()>>);

impl AbortOnDrop {
    fn new(handle: JoinHandle<()>) -> Self {
        Self(Some(handle))
    }

    fn take(&mut self) -> Option<JoinHandle<()>> {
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

/// Build the static `PluginManifest` for `mesh-dev`.
pub fn build_manifest(endpoint_base: &str) -> proto::PluginManifest {
    build_manifest_with_options(endpoint_base, DEFAULT_PLUGIN_NAME, &DevArgs::default())
}

pub fn build_manifest_with_options(
    endpoint_base: &str,
    plugin_name: &str,
    dev_args: &DevArgs,
) -> proto::PluginManifest {
    let mut exchange_hook = openai_exchange_hook("observe");
    exchange_hook.required = false;
    exchange_hook.admission = true;
    exchange_hook.request_body = true;
    exchange_hook.effective_request_body = true;
    exchange_hook.response_body = true;
    exchange_hook.metadata = true;
    let plugin_hook_header = format!("x-plugin-{}-hook", hex::encode(plugin_name.as_bytes()));
    exchange_hook.headers = vec![
        "x-mesh-target".into(),
        "x-mesh-exclude".into(),
        "x-request-id".into(),
        "x-mesh-nonce".into(),
        "x-mesh-dev-nonce".into(),
        plugin_hook_header,
    ];

    let mut builder = plugin_manifest()
        .item(capability("endpoint:inference"))
        .item(capability("endpoint:inference/openai_compatible"))
        .item(capability("backend:mesh-dev"))
        .item(build_config_schema(plugin_name))
        .item(build_web_ui())
        .item(
            openai_http_inference_endpoint(ENDPOINT_ID, endpoint_base)
                .managed_by_plugin(true)
                .supports_streaming(true)
                .protocol("openai_compatible"),
        )
        .item(inference_observation().required(false))
        .item(exchange_hook)
        .item(plugin_status(1).required(false))
        .item(local_channel(LOCAL_BUS_CHANNEL))
        .item(mesh_event_local_accepting())
        .item(mesh_event_local_standby())
        .item(mesh_event_mesh_id_updated())
        .item(mesh_event_peer_up())
        .item(mesh_event_peer_down())
        .item(mesh_event_peer_updated())
        .item(http_get("/ping", "http_ping"))
        .item(http_post("/echo", "http_echo"))
        .item(http_get("/stream", "http_stream").streamed_response())
        .item(
            resource("mesh-dev://status", "mesh-dev-status")
                .description("Live mesh-dev plugin status JSON")
                .mime_type("application/json"),
        )
        .item(
            resource("mesh-dev://models", "mesh-dev-models")
                .description("Advertised dev/* models JSON")
                .mime_type("application/json"),
        )
        .item(
            resource_template_service("mesh-dev://inspect/{source}", "mesh-dev-inspect")
                .description("Inspect bounded ring buffers by source")
                .mime_type("application/json"),
        )
        .item(
            prompt_service("diagnose_model")
                .description("Generate a diagnostic prompt for a mesh-dev model"),
        )
        .item(
            completion("prompt.diagnose_model.model")
                .description("Complete dev/* model IDs for diagnose_model prompt"),
        )
        .item(operation::<EmptyArgs>(
            "status",
            "Return mesh-dev instance metadata, RSS, settings, active faults, overrides, and negotiated capabilities.",
        ))
        .item(operation::<InjectCrashArgs>(
            "inject_crash",
            "Trigger a controllable process exit or abort to test host supervision and restart backoff.",
        ))
        .item(operation::<InjectHealthArgs>(
            "inject_health",
            "Switch HealthRequest between ok, error, and hang modes to test /api/status degradation and restart.",
        ))
        .item(operation::<InjectHttpFaultArgs>(
            "inject_http_fault",
            "Inject /v1/models endpoint faults (ok, models_503, models_empty, models_hang) to test gossip withdrawal.",
        ))
        .item(operation::<SetModelOverrideArgs>(
            "set_model_override",
            "Override a dev/* model's behavior permanently or for the next N requests.",
        ))
        .item(operation::<ExchangePolicy>(
            "set_exchange_policy",
            "Configure OpenAI exchange hook decision (abstain/allow/deny), response_headers, and annotations.",
        ))
        .item(operation::<SetKeepMemoryArgs>(
            "set_keep_memory",
            "Retain plugin memory after inference so POST /v1/unload immediately returns HTTP 503 with reason instead of unloading.",
        ))
        .item(operation::<TransformPolicy>(
            "set_transform_policy",
            "Configure request_transform.v1 behavior (unchanged, tag_system, reject, corrupt_model).",
        ))
        .item(operation::<PublishStatusArgs>(
            "publish_status",
            "Publish or withdraw a plugin_status.v1 snapshot in /api/status.",
        ))
        .item(operation::<EmptyArgs>(
            "resubscribe_observation",
            "Re-attempt subscribing to the host local inference observation feed.",
        ))
        .item(operation::<EmptyArgs>(
            "reset_faults",
            "Reset all injected health, HTTP probe, loading, exchange, transform, and model overrides.",
        ))
        .item(operation::<InspectRecentArgs>(
            "inspect_recent",
            "Inspect recent HTTP requests, local inference observations, OpenAI exchanges, and runtime events.",
        ))
        .item(operation::<EmptyArgs>(
            "stats",
            "Return aggregated request, observation, exchange, events, and memory statistics.",
        ))
        .item(operation::<EmptyArgs>(
            "env_probe",
            "Report strictly allowlisted non-secret MESH_LLM_* and cache-path environment variables.",
        ))
        .item(operation::<CreateTaskArgs>(
            "create_task",
            "Create a tracked SEP-2663 task queryable via MCP tasks/get, tasks/update, and tasks/cancel.",
        ))
        .item(operation::<AnnounceKeyArgs>(
            "announce_key",
            "Announce, replace, or withdraw a 32-byte Ed25519 plugin public key via plugin_keys.v1.",
        ))
        .item(operation::<PeerBlockArgs>(
            "peer_block",
            "Request blocking or unblocking a peer via peer_blocks.v1 (requires allow_peer_blocks = true).",
        ))
        .item(operation::<SendChannelArgs>(
            "send_channel",
            "Broadcast a JSON message on a declared local channel (default: mesh-dev/bus).",
        ))
        .item(operation::<Value>(
            "http_ping",
            "Stapled HTTP GET /ping handler returning plugin identity, greeting, and query echo.",
        ))
        .item(operation::<Value>(
            "http_echo",
            "Stapled HTTP POST /echo handler echoing JSON body and query parameters.",
        ))
        .item(operation::<ClearArgs>(
            "clear",
            "Clear bounded inspector ring buffers and reset counters for the selected source.",
        ))
        .item(operation::<PeerEvidenceVerificationRequest>(
            "verify_peer_evidence",
            "Verify peer evidence (rejects null or {\"reject\": true}; accepts otherwise).",
        ));

    if !dev_args.no_virtual_model {
        builder = builder.item(
            virtual_model(VIRTUAL_MODEL_ID, VIRTUAL_MODEL_HANDLER)
                .supports_streaming(true)
                .supports_tools(true)
                .progress_lines(["mesh-dev virtual model orchestrating..."]),
        );
    }

    if dev_args.enable_request_transform {
        builder = builder.item(request_transform());
    }

    if dev_args.transcription_endpoint {
        let base = endpoint_base.strip_suffix("/v1").unwrap_or(endpoint_base);
        builder = builder.item(
            openai_http_inference_endpoint(
                TRANSCRIPTION_ENDPOINT_ID,
                format!("{base}/transcription/v1"),
            )
            .managed_by_plugin(true)
            .protocol("transcription_v1"),
        );
    }

    if dev_args.enable_peer_evidence_verifier {
        builder = builder.item(peer_evidence_verifier(
            "mesh-dev.evidence.v1",
            "verify_peer_evidence",
        ));
    }

    builder.build()
}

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
