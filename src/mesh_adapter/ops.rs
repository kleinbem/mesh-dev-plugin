//! Operation handlers (`mesh-llm plugins call mesh-dev <op>` and MCP tools).

use std::sync::Arc;
use std::time::Duration;

use mesh_llm_plugin::peer_evidence::{
    PeerEvidenceVerificationRequest, PeerEvidenceVerificationResult,
};
use mesh_llm_plugin::{
    OperationRouter, PluginError, host_capabilities, json_channel_message, json_schema_operation,
    proto,
};
use serde_json::{Value, json};
use tokio::sync::{Mutex, oneshot};

use super::AbortOnDrop;
use super::VERSION;
use super::args::{
    AnnounceKeyArgs, ClearArgs, CreateTaskArgs, EmptyArgs, InjectCrashArgs, InjectHealthArgs,
    InjectHttpFaultArgs, InspectRecentArgs, NegotiatedCaps, PeerBlockArgs, PublishStatusArgs,
    SendChannelArgs, SetKeepMemoryArgs, SetModelOverrideArgs,
};
use super::observation::spawn_observation_task_with_ack;
use crate::capabilities::{RFC8032_DEMO_KEY, SharedTaskStore, create_tracked_task};
use crate::env_probe::probe_env;
use crate::faults::{
    ExchangePolicy, HealthFaultMode, HttpFaultMode, ModelOverride, OverrideBehavior, TransformMode,
    TransformPolicy,
};
use crate::mem_probe::read_self_rss_kb;
use crate::server::AppState;

#[expect(
    clippy::too_many_arguments,
    reason = "operation router builder takes shared plugin services"
)]
pub(super) fn register_operations(
    router: &mut OperationRouter,
    plugin_name: &str,
    endpoint_base: &str,
    state: AppState,
    negotiated_caps: Arc<Mutex<NegotiatedCaps>>,
    observation_handle_slot: Arc<Mutex<Option<AbortOnDrop>>>,
    task_store: SharedTaskStore,
    enable_request_transform: bool,
) {
    // status
    {
        let state = state.clone();
        let plugin_name = plugin_name.to_string();
        let endpoint_base = endpoint_base.to_string();
        let caps = negotiated_caps;
        router.add_json_default::<EmptyArgs, Value, _>(
            json_schema_operation::<EmptyArgs>(
                "status",
                "Return mesh-dev instance metadata, RSS, settings, active faults, overrides, and negotiated capabilities.",
            ),
            move |_args, _ctx| {
                let state = state.clone();
                let plugin_name = plugin_name.clone();
                let endpoint_base = endpoint_base.clone();
                let caps = caps.clone();
                Box::pin(async move {
                    let negotiated = caps.lock().await.clone();
                    let loading_remaining_ms = state.faults.loading_remaining_ms();
                    let stats = state.inspector.stats();
                    Ok(json!({
                        "plugin_name": plugin_name,
                        "version": VERSION,
                        "pid": state.faults.pid(),
                        "instance_id": state.faults.instance_id(),
                        "uptime_ms": state.faults.uptime_ms(),
                        "self_rss_kb": read_self_rss_kb(),
                        "endpoint_url": endpoint_base,
                        "loading": loading_remaining_ms > 0,
                        "loading_remaining_ms": loading_remaining_ms,
                        "max_concurrency": state.max_concurrency,
                        "in_flight": stats.http.in_flight,
                        "models": state.enabled_models,
                        "prepared_models": state.prepared_models(),
                        "unload_count": state.unload_count(),
                        "received_settings": state.faults.received_settings(),
                        "faults": state.faults.snapshot(),
                        "negotiated_capabilities": negotiated,
                        "observation_status": stats.observation.status,
                    }))
                })
            },
        );
    }

    // inject_crash
    {
        let state = state.clone();
        router.add_json_default::<InjectCrashArgs, Value, _>(
            json_schema_operation::<InjectCrashArgs>(
                "inject_crash",
                "Trigger a controllable process exit or abort to test host supervision and restart backoff.",
            ),
            move |args, _ctx| {
                let state = state.clone();
                Box::pin(async move {
                    tracing::warn!(
                        exit_code = args.exit_code,
                        delay_ms = args.delay_ms,
                        immediate = args.immediate,
                        abort = args.abort,
                        "mesh-dev inject_crash triggered"
                    );
                    if args.immediate {
                        if args.abort {
                            std::process::abort();
                        } else {
                            std::process::exit(args.exit_code);
                        }
                    }
                    let exit_code = args.exit_code;
                    let delay_ms = args.delay_ms;
                    let abort = args.abort;
                    let instance_id = state.faults.instance_id().to_string();
                    let pid = state.faults.pid();
                    tokio::spawn(async move {
                        if delay_ms > 0 {
                            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                        }
                        if abort {
                            std::process::abort();
                        } else {
                            std::process::exit(exit_code);
                        }
                    });
                    Ok(json!({
                        "scheduled": true,
                        "pid": pid,
                        "instance_id": instance_id,
                        "exit_code": exit_code,
                        "delay_ms": delay_ms,
                        "abort": abort,
                    }))
                })
            },
        );
    }

    // inject_health
    {
        let state = state.clone();
        router.add_json_default::<InjectHealthArgs, Value, _>(
            json_schema_operation::<InjectHealthArgs>(
                "inject_health",
                "Switch HealthRequest between ok, error, and hang modes.",
            ),
            move |args, _ctx| {
                let state = state.clone();
                Box::pin(async move {
                    let mode = match args.mode.to_ascii_lowercase().as_str() {
                        "ok" | "healthy" => HealthFaultMode::Ok,
                        "error" | "unhealthy" | "fail" => HealthFaultMode::Error {
                            detail: args
                                .detail
                                .unwrap_or_else(|| "injected health check failure".into()),
                        },
                        "hang" | "sleep" => HealthFaultMode::Hang {
                            hang_ms: args.hang_ms,
                        },
                        other => {
                            return Err(PluginError::invalid_params(format!(
                                "invalid inject_health mode '{other}'; expected ok, error, or hang"
                            )));
                        }
                    };
                    state.faults.set_health_mode(mode.clone());
                    Ok(json!({
                        "applied": true,
                        "health": mode,
                    }))
                })
            },
        );
    }

    // inject_http_fault
    {
        let state = state.clone();
        router.add_json_default::<InjectHttpFaultArgs, Value, _>(
            json_schema_operation::<InjectHttpFaultArgs>(
                "inject_http_fault",
                "Inject /v1/models endpoint faults (ok, models_503, models_empty, models_hang).",
            ),
            move |args, _ctx| {
                let state = state.clone();
                Box::pin(async move {
                    let mode = match args.mode.to_ascii_lowercase().as_str() {
                        "ok" => HttpFaultMode::Ok,
                        "models_503" | "503" => HttpFaultMode::Models503 {
                            detail: args
                                .detail
                                .unwrap_or_else(|| "injected /v1/models 503 failure".into()),
                        },
                        "models_empty" | "empty" => HttpFaultMode::ModelsEmpty,
                        "models_hang" | "hang" => HttpFaultMode::ModelsHang {
                            hang_ms: args.hang_ms,
                        },
                        other => {
                            return Err(PluginError::invalid_params(format!(
                                "invalid inject_http_fault mode '{other}'; expected ok, models_503, models_empty, or models_hang"
                            )));
                        }
                    };
                    state.faults.set_http_fault(mode.clone());
                    Ok(json!({
                        "applied": true,
                        "http": mode,
                    }))
                })
            },
        );
    }

    // set_model_override
    {
        let state = state.clone();
        router.add_json_default::<SetModelOverrideArgs, Value, _>(
            json_schema_operation::<SetModelOverrideArgs>(
                "set_model_override",
                "Override a dev/* model's behavior permanently or for the next N requests.",
            ),
            move |args, _ctx| {
                let state = state.clone();
                Box::pin(async move {
                    if args.model.trim().is_empty() {
                        return Err(PluginError::invalid_params("model must be non-empty"));
                    }
                    if args.behavior != OverrideBehavior::Default && args.count == Some(0) {
                        return Err(PluginError::invalid_params(
                            "count must be >= 1 for active overrides (or omit count for unlimited)",
                        ));
                    }
                    let ov = if args.behavior == OverrideBehavior::Default {
                        None
                    } else {
                        Some(ModelOverride {
                            behavior: args.behavior,
                            remaining: args.count,
                            delay_ms: args.delay_ms,
                            chunks: args.chunks,
                        })
                    };
                    state
                        .faults
                        .set_model_override(args.model.clone(), ov.clone());
                    Ok(json!({
                        "applied": true,
                        "model": args.model,
                        "override": ov,
                    }))
                })
            },
        );
    }

    // set_exchange_policy
    {
        let state = state.clone();
        router.add_json_default::<ExchangePolicy, Value, _>(
            json_schema_operation::<ExchangePolicy>(
                "set_exchange_policy",
                "Configure OpenAI exchange hook decision (abstain/allow/deny), response_headers, and annotations.",
            ),
            move |args, _ctx| {
                let state = state.clone();
                Box::pin(async move {
                    state.faults.set_exchange_policy(args.clone());
                    Ok(json!({
                        "applied": true,
                        "exchange_policy": args,
                    }))
                })
            },
        );
    }

    // set_keep_memory
    {
        let state = state.clone();
        router.add_json_default::<SetKeepMemoryArgs, Value, _>(
            json_schema_operation::<SetKeepMemoryArgs>(
                "set_keep_memory",
                "Retain plugin memory after inference so POST /v1/unload immediately returns HTTP 503 with reason instead of unloading.",
            ),
            move |args, _ctx| {
                let state = state.clone();
                Box::pin(async move {
                    state
                        .faults
                        .set_keep_memory(args.enabled, args.reason.clone());
                    Ok(json!({
                        "applied": true,
                        "keep_memory": args.enabled,
                        "reason": state.faults.keep_memory_reason(),
                    }))
                })
            },
        );
    }

    // set_transform_policy
    {
        let state = state.clone();
        router.add_json_default::<TransformPolicy, Value, _>(
            json_schema_operation::<TransformPolicy>(
                "set_transform_policy",
                "Configure request_transform.v1 behavior (unchanged, tag_system, reject, corrupt_model).",
            ),
            move |args, _ctx| {
                let state = state.clone();
                Box::pin(async move {
                    if !enable_request_transform {
                        return Err(PluginError::invalid_request(
                            "request_transform.v1 is disabled; restart with --enable-request-transform",
                        ));
                    }
                    let policy = TransformPolicy {
                        mode: args.mode,
                        tag: if args.tag.is_empty() {
                            "[mesh-dev-transformed]".into()
                        } else {
                            args.tag
                        },
                        reason: if args.reason.is_empty() {
                            "rejected by mesh-dev request transform".into()
                        } else {
                            args.reason
                        },
                    };
                    let mode_label = match policy.mode {
                        TransformMode::Unchanged => "unchanged",
                        TransformMode::TagSystem => "tag_system",
                        TransformMode::Reject => "reject",
                        TransformMode::CorruptModel => "corrupt_model",
                    };
                    state.faults.set_transform_policy(policy.clone());
                    Ok(json!({
                        "applied": true,
                        "mode": mode_label,
                        "transform_policy": policy,
                    }))
                })
            },
        );
    }

    // publish_status
    {
        let state = state.clone();
        router.add_json_default::<PublishStatusArgs, Value, _>(
            json_schema_operation::<PublishStatusArgs>(
                "publish_status",
                "Publish or withdraw a plugin_status.v1 snapshot in /api/status.",
            ),
            move |args, ctx| {
                let state = state.clone();
                Box::pin(async move {
                    if !ctx.host_supports(host_capabilities::PLUGIN_STATUS) {
                        return Err(PluginError::invalid_request(
                            "host does not advertise plugin_status.v1",
                        ));
                    }
                    if args.withdraw {
                        ctx.withdraw_status()
                            .await
                            .map_err(|e| PluginError::internal(e.to_string()))?;
                        return Ok(json!({ "withdrawn": true }));
                    }
                    let payload = args.payload.unwrap_or_else(|| {
                        json!({
                            "instance_id": state.faults.instance_id(),
                            "pid": state.faults.pid(),
                            "faults": state.faults.snapshot(),
                            "stats": state.inspector.stats(),
                        })
                    });
                    let resp = ctx
                        .publish_status(&payload, Duration::from_millis(args.fresh_for_ms))
                        .await
                        .map_err(|e| PluginError::internal(e.to_string()))?;
                    Ok(json!({
                        "published": true,
                        "received_at_unix_ms": resp.received_at_unix_ms,
                        "fresh_until_unix_ms": resp.fresh_until_unix_ms,
                    }))
                })
            },
        );
    }

    // resubscribe_observation
    {
        let state = state.clone();
        let obs_slot = observation_handle_slot;
        router.add_json_default::<EmptyArgs, Value, _>(
            json_schema_operation::<EmptyArgs>(
                "resubscribe_observation",
                "Re-attempt subscribing to the host local inference observation feed.",
            ),
            move |_args, ctx| {
                let state = state.clone();
                let obs_slot = obs_slot.clone();
                let owned_ctx = ctx.owned();
                Box::pin(async move {
                    if !owned_ctx.host_supports(host_capabilities::LOCAL_INFERENCE_OBSERVATION) {
                        state.inspector.set_observation_status(
                            "unsupported",
                            Some("host does not advertise local_inference_observation.v1".into()),
                        );
                        return Ok(json!({
                            "subscribed": false,
                            "status": "unsupported",
                        }));
                    }
                    // Stop any previous observation worker before starting a new one so its
                    // shutdown/cleanup cannot race with the new subscription.
                    if let Some(mut prev) = obs_slot.lock().await.take()
                        && let Some(prev_handle) = prev.take()
                    {
                        prev_handle.abort();
                        let _ = prev_handle.await;
                    }
                    let (result_tx, result_rx) = oneshot::channel();
                    let handle =
                        spawn_observation_task_with_ack(owned_ctx, state.clone(), Some(result_tx));
                    *obs_slot.lock().await = Some(AbortOnDrop::new(handle));
                    match tokio::time::timeout(Duration::from_secs(5), result_rx).await {
                        Ok(Ok(Ok(()))) => Ok(json!({
                            "subscribed": true,
                            "status": "subscribed",
                        })),
                        Ok(Ok(Err(reason))) => Ok(json!({
                            "subscribed": false,
                            "status": "not_granted",
                            "detail": reason,
                        })),
                        _ => Ok(json!({
                            "subscribed": false,
                            "status": "pending",
                        })),
                    }
                })
            },
        );
    }

    // reset_faults
    {
        let state = state.clone();
        router.add_json_default::<EmptyArgs, Value, _>(
            json_schema_operation::<EmptyArgs>(
                "reset_faults",
                "Reset all injected health, HTTP probe, loading, exchange, transform, and model overrides.",
            ),
            move |_args, _ctx| {
                let state = state.clone();
                Box::pin(async move {
                    state.faults.reset_all();
                    Ok(json!({
                        "reset": true,
                        "faults": state.faults.snapshot(),
                    }))
                })
            },
        );
    }

    // inspect_recent
    {
        let state = state.clone();
        router.add_json_default::<InspectRecentArgs, Value, _>(
            json_schema_operation::<InspectRecentArgs>(
                "inspect_recent",
                "Inspect recent HTTP requests, local inference observations, OpenAI exchanges, and runtime events.",
            ),
            move |args, _ctx| {
                let state = state.clone();
                Box::pin(async move {
                    let resp =
                        state
                            .inspector
                            .inspect_recent(args.source, args.limit, args.model.as_deref());
                    serde_json::to_value(resp).map_err(|e| PluginError::internal(e.to_string()))
                })
            },
        );
    }

    // stats
    {
        let state = state.clone();
        router.add_json_default::<EmptyArgs, Value, _>(
            json_schema_operation::<EmptyArgs>(
                "stats",
                "Return aggregated request, observation, exchange, events, and memory statistics.",
            ),
            move |_args, _ctx| {
                let state = state.clone();
                Box::pin(async move {
                    Ok(json!({
                        "instance_id": state.faults.instance_id(),
                        "pid": state.faults.pid(),
                        "uptime_ms": state.faults.uptime_ms(),
                        "self_rss_kb": read_self_rss_kb(),
                        "inspector": state.inspector.stats(),
                    }))
                })
            },
        );
    }

    // env_probe
    {
        router.add_json_default::<EmptyArgs, Value, _>(
            json_schema_operation::<EmptyArgs>(
                "env_probe",
                "Report strictly allowlisted non-secret MESH_LLM_* and cache-path environment variables.",
            ),
            move |_args, _ctx| {
                Box::pin(async move {
                    serde_json::to_value(probe_env())
                        .map_err(|e| PluginError::internal(e.to_string()))
                })
            },
        );
    }

    // create_task
    {
        let store = task_store;
        router.add_json_default::<CreateTaskArgs, Value, _>(
            json_schema_operation::<CreateTaskArgs>(
                "create_task",
                "Create a tracked SEP-2663 task queryable via MCP tasks/get, tasks/update, and tasks/cancel.",
            ),
            move |args, _ctx| {
                let store = store.clone();
                Box::pin(async move { create_tracked_task(&store, args.label).await })
            },
        );
    }

    // announce_key
    {
        router.add_json_default::<AnnounceKeyArgs, Value, _>(
            json_schema_operation::<AnnounceKeyArgs>(
                "announce_key",
                "Announce, replace, or withdraw a 32-byte Ed25519 plugin public key via plugin_keys.v1.",
            ),
            move |args, ctx| {
                Box::pin(async move {
                    let bytes = match args.public_key_hex {
                        None => RFC8032_DEMO_KEY.to_vec(),
                        Some(ref s) if s.trim().is_empty() => Vec::new(),
                        Some(ref s) => hex::decode(s.trim()).map_err(|e| {
                            PluginError::invalid_params(format!("invalid public_key_hex: {e}"))
                        })?,
                    };
                    let resp = ctx
                        .announce_plugin_key(bytes.clone())
                        .await
                        .map_err(|e| PluginError::internal(e.to_string()))?;
                    Ok(json!({
                        "announced": !bytes.is_empty(),
                        "withdrawn": bytes.is_empty(),
                        "public_key_hex": hex::encode(&bytes),
                        "node_id": resp.node_id,
                        "binding_signature_len": resp.binding_signature.len(),
                    }))
                })
            },
        );
    }

    // peer_block
    {
        router.add_json_default::<PeerBlockArgs, Value, _>(
            json_schema_operation::<PeerBlockArgs>(
                "peer_block",
                "Request blocking or unblocking a peer via peer_blocks.v1.",
            ),
            move |args, ctx| {
                Box::pin(async move {
                    let change = match args.action.to_ascii_lowercase().as_str() {
                        "block" => proto::peer_block_request::Change::Block as i32,
                        "unblock" => proto::peer_block_request::Change::Unblock as i32,
                        other => {
                            return Err(PluginError::invalid_params(format!(
                                "invalid peer_block action '{other}'; expected block or unblock"
                            )));
                        }
                    };
                    let length = match args.length.to_ascii_lowercase().as_str() {
                        "seven_days" => proto::peer_block_request::Length::SevenDays as i32,
                        "until_undone" => proto::peer_block_request::Length::UntilUndone as i32,
                        other => {
                            return Err(PluginError::invalid_params(format!(
                                "invalid peer_block length '{other}'; expected seven_days or until_undone"
                            )));
                        }
                    };
                    let req = proto::PeerBlockRequest {
                        change,
                        peer_id: args.peer_id,
                        length,
                        reason_json: args.reason.map(|v| v.to_string()),
                    };
                    let resp = ctx
                        .request_peer_block(req)
                        .await
                        .map_err(|e| PluginError::internal(e.to_string()))?;
                    let choice: Value = serde_json::from_str(&resp.choice_json)
                        .unwrap_or(Value::String(resp.choice_json));
                    Ok(json!({ "choice": choice }))
                })
            },
        );
    }

    // send_channel
    {
        router.add_json_default::<SendChannelArgs, Value, _>(
            json_schema_operation::<SendChannelArgs>(
                "send_channel",
                "Broadcast a JSON message on a declared local channel.",
            ),
            move |args, ctx| {
                Box::pin(async move {
                    let msg =
                        json_channel_message(args.channel.clone(), "", "dev.ping", &args.payload)
                            .map_err(|e| PluginError::invalid_params(e.to_string()))?;
                    ctx.send_channel_message(msg)
                        .await
                        .map_err(|e| PluginError::internal(e.to_string()))?;
                    Ok(json!({
                        "sent": true,
                        "channel": args.channel,
                    }))
                })
            },
        );
    }

    // http_ping (stapled GET /api/plugins/mesh-dev/http/ping)
    {
        let state = state.clone();
        router.add_json_default::<Value, Value, _>(
            json_schema_operation::<Value>(
                "http_ping",
                "Stapled HTTP GET /ping handler returning plugin identity, greeting, and query echo.",
            ),
            move |args, _ctx| {
                let state = state.clone();
                Box::pin(async move {
                    let greeting = state
                        .faults
                        .received_settings()
                        .and_then(|s| s.get("greeting").and_then(Value::as_str).map(str::to_string))
                        .unwrap_or_else(|| "hello-mesh-dev".to_string());
                    Ok(json!({
                        "ok": true,
                        "route": "GET /ping",
                        "instance_id": state.faults.instance_id(),
                        "greeting": greeting,
                        "args": args,
                    }))
                })
            },
        );
    }

    // http_echo (stapled POST /api/plugins/mesh-dev/http/echo)
    {
        let state = state.clone();
        router.add_json_default::<Value, Value, _>(
            json_schema_operation::<Value>(
                "http_echo",
                "Stapled HTTP POST /echo handler echoing JSON body and query parameters.",
            ),
            move |args, _ctx| {
                let state = state.clone();
                Box::pin(async move {
                    Ok(json!({
                        "ok": true,
                        "route": "POST /echo",
                        "instance_id": state.faults.instance_id(),
                        "echo": args,
                    }))
                })
            },
        );
    }

    // clear
    {
        router.add_json_default::<ClearArgs, Value, _>(
            json_schema_operation::<ClearArgs>(
                "clear",
                "Clear bounded inspector ring buffers and reset counters for the selected source.",
            ),
            move |args, _ctx| {
                let state = state.clone();
                Box::pin(async move {
                    state.inspector.clear(args.source);
                    Ok(json!({
                        "cleared": true,
                        "source": args.source,
                    }))
                })
            },
        );
    }

    // verify_peer_evidence
    {
        router.add_json::<PeerEvidenceVerificationRequest, PeerEvidenceVerificationResult, _>(
            json_schema_operation::<PeerEvidenceVerificationRequest>(
                "verify_peer_evidence",
                "Verify peer evidence (rejects null or {\"reject\": true}; accepts otherwise).",
            ),
            move |args, _ctx| {
                Box::pin(async move {
                    const FAR_FUTURE_UNIX_SECS: u64 = 4_102_444_800;
                    let reject = args.evidence.is_null()
                        || args
                            .evidence
                            .get("reject")
                            .and_then(Value::as_bool)
                            .unwrap_or(false);
                    Ok(PeerEvidenceVerificationResult {
                        accepted: !reject,
                        valid_until: FAR_FUTURE_UNIX_SECS,
                        reason: reject.then(|| "rejected by mesh-dev test verifier".to_string()),
                    })
                })
            },
        );
    }
}
