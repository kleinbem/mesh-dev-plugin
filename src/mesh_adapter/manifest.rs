//! Static Mesh-LLM v3 plugin manifest builder for `mesh-dev`.

use mesh_llm_plugin::inference_observation::inference_observation;
use mesh_llm_plugin::openai_exchange::openai_exchange_hook;
use mesh_llm_plugin::peer_evidence::{PeerEvidenceVerificationRequest, peer_evidence_verifier};
use mesh_llm_plugin::plugin_status::plugin_status;
use mesh_llm_plugin::request_transform::request_transform;
use mesh_llm_plugin::{
    capability, completion, http_get, http_post, local_channel, mesh_event_local_accepting,
    mesh_event_local_standby, mesh_event_mesh_id_updated, mesh_event_peer_down, mesh_event_peer_up,
    mesh_event_peer_updated, openai_http_inference_endpoint, operation, plugin_manifest,
    prompt_service, proto, resource, resource_template_service, virtual_model,
};
use serde_json::Value;

use crate::capabilities::{
    LOCAL_BUS_CHANNEL, VIRTUAL_MODEL_HANDLER, VIRTUAL_MODEL_ID, build_config_schema, build_web_ui,
};
use crate::cli::DevArgs;
use crate::faults::{ExchangePolicy, TransformPolicy};

use super::args::{
    AnnounceKeyArgs, ClearArgs, CreateTaskArgs, EmptyArgs, InjectCrashArgs, InjectHealthArgs,
    InjectHttpFaultArgs, InspectRecentArgs, PeerBlockArgs, PublishStatusArgs, SendChannelArgs,
    SetKeepMemoryArgs, SetModelOverrideArgs,
};
use super::{DEFAULT_PLUGIN_NAME, ENDPOINT_ID, TRANSCRIPTION_ENDPOINT_ID};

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
