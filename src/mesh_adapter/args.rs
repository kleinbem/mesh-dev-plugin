//! JSON-schema operation argument types and negotiated capability state.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::capabilities::LOCAL_BUS_CHANNEL;
use crate::faults::OverrideBehavior;
use crate::inspector::InspectSource;

#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
pub struct EmptyArgs {}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
pub struct InjectCrashArgs {
    /// Process exit code (default: `1`).
    #[serde(default = "default_exit_code")]
    pub exit_code: i32,
    /// Delay in milliseconds before exiting so the RPC response flushes first (default: `50`).
    #[serde(default = "default_crash_delay_ms")]
    pub delay_ms: u64,
    /// Exit synchronously before sending an RPC response.
    #[serde(default)]
    pub immediate: bool,
    /// Terminate via `std::process::abort()` instead of `std::process::exit()`.
    #[serde(default)]
    pub abort: bool,
}

impl Default for InjectCrashArgs {
    fn default() -> Self {
        Self {
            exit_code: default_exit_code(),
            delay_ms: default_crash_delay_ms(),
            immediate: false,
            abort: false,
        }
    }
}

fn default_exit_code() -> i32 {
    1
}

fn default_crash_delay_ms() -> u64 {
    50
}

#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
pub struct InjectHealthArgs {
    /// Target health mode: `"ok"`, `"error"`, or `"hang"`.
    #[serde(default = "default_mode_ok")]
    pub mode: String,
    /// Error detail when `mode == "error"`.
    #[serde(default)]
    pub detail: Option<String>,
    /// Hang duration in milliseconds when `mode == "hang"` (`null` hangs until shutdown).
    #[serde(default)]
    pub hang_ms: Option<u64>,
}

#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
pub struct InjectHttpFaultArgs {
    /// Target `/v1/models` fault mode: `"ok"`, `"models_503"`, `"models_empty"`, or `"models_hang"`.
    #[serde(default = "default_mode_ok")]
    pub mode: String,
    /// Error detail when `mode == "models_503"`.
    #[serde(default)]
    pub detail: Option<String>,
    /// Hang duration in milliseconds when `mode == "models_hang"`.
    #[serde(default)]
    pub hang_ms: Option<u64>,
}

fn default_mode_ok() -> String {
    "ok".to_string()
}

#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
pub struct SetKeepMemoryArgs {
    /// Whether `/v1/unload` should refuse to release memory and return HTTP 503.
    #[serde(default)]
    pub enabled: bool,
    /// Optional reason string returned in the 503 payload.
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
pub struct SetModelOverrideArgs {
    /// Model ID to override (e.g. `"dev/echo"`).
    pub model: String,
    /// Behavior override (`default`, `echo`, `http_503`, `http_429`, `mid_stream_drop`, `malformed_sse`, `slow_ttft`, `slow_sse`).
    #[serde(default)]
    pub behavior: OverrideBehavior,
    /// Optional number of requests to apply this override before auto-reverting.
    #[serde(default)]
    pub count: Option<u32>,
    /// Optional delay/interval in milliseconds (used by `slow_ttft`, `slow_sse`, `echo`).
    #[serde(default)]
    pub delay_ms: Option<u64>,
    /// Optional chunk count before drop (used by `mid_stream_drop`).
    #[serde(default)]
    pub chunks: Option<u32>,
}

#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
pub struct PublishStatusArgs {
    /// JSON object published under `/api/status` (`plugin_status.mesh-dev`).
    #[serde(default)]
    pub payload: Option<Value>,
    /// Freshness TTL in milliseconds (default: `5000`).
    #[serde(default = "default_fresh_for_ms")]
    pub fresh_for_ms: u64,
    /// Withdraw the previously published status snapshot instead of publishing.
    #[serde(default)]
    pub withdraw: bool,
}

fn default_fresh_for_ms() -> u64 {
    5_000
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
pub struct InspectRecentArgs {
    /// Source to inspect: `"all"`, `"http"`, `"observation"`, `"exchange"`, or `"events"`.
    #[serde(default)]
    pub source: InspectSource,
    /// Maximum records returned per source (default: `20`).
    #[serde(default = "default_inspect_limit")]
    pub limit: usize,
    /// Optional exact model ID filter.
    #[serde(default)]
    pub model: Option<String>,
}

impl Default for InspectRecentArgs {
    fn default() -> Self {
        Self {
            source: InspectSource::All,
            limit: default_inspect_limit(),
            model: None,
        }
    }
}

fn default_inspect_limit() -> usize {
    20
}

#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
pub struct ClearArgs {
    /// Source to clear: `"all"`, `"http"`, `"observation"`, `"exchange"`, or `"events"`.
    #[serde(default)]
    pub source: InspectSource,
}

#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
pub struct CreateTaskArgs {
    /// Label stored on the tracked SEP-2663 task.
    #[serde(default = "default_task_label")]
    pub label: String,
}

fn default_task_label() -> String {
    "mesh-dev-task".to_string()
}

#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
pub struct AnnounceKeyArgs {
    /// 64-char hex Ed25519 public key (omit for RFC 8032 demo key; empty string `""` withdraws).
    #[serde(default)]
    pub public_key_hex: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
pub struct PeerBlockArgs {
    /// `"block"` or `"unblock"`.
    #[serde(default = "default_block_action")]
    pub action: String,
    /// 64-char hex peer endpoint ID.
    pub peer_id: String,
    /// `"seven_days"` or `"until_undone"` (default: `"until_undone"`).
    #[serde(default = "default_block_length")]
    pub length: String,
    /// Optional opaque JSON reason.
    #[serde(default)]
    pub reason: Option<Value>,
}

fn default_block_action() -> String {
    "block".to_string()
}

fn default_block_length() -> String {
    "until_undone".to_string()
}

#[derive(Debug, Clone, Default, Deserialize, JsonSchema)]
pub struct SendChannelArgs {
    /// Channel name (defaults to `"mesh-dev/bus"`).
    #[serde(default = "default_channel_name")]
    pub channel: String,
    /// JSON payload to publish.
    #[serde(default)]
    pub payload: Value,
}

fn default_channel_name() -> String {
    LOCAL_BUS_CHANNEL.to_string()
}

#[derive(Debug, Clone, Serialize)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "serialized status snapshot of independent host capabilities"
)]
pub(super) struct NegotiatedCaps {
    pub inference_observation: bool,
    pub openai_exchange: bool,
    pub plugin_status: bool,
    pub plugin_keys: bool,
    pub peer_blocks: bool,
    pub request_transform: bool,
    pub local_channels: bool,
}
