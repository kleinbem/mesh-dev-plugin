//! Public and serializable telemetry record types for the live inspector.

use std::collections::BTreeMap;
use std::time::Instant;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum InspectSource {
    #[default]
    All,
    Http,
    Observation,
    Exchange,
    Events,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SideStreamReceipt {
    pub kind: String,
    pub sha256: String,
    pub byte_count: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RuntimeEventRecord {
    pub timestamp_unix_ms: u64,
    pub category: String,
    pub name: String,
    pub detail: serde_json::Value,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum HttpOutcome {
    Completed,
    ClientDisconnected,
    InjectedError,
    MidStreamDrop,
    MalformedSse,
    Backpressure503,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HttpRequestRecord {
    pub seq: u64,
    pub timestamp_unix_ms: u64,
    pub endpoint: String,
    pub model: String,
    pub stream: bool,
    pub headers: BTreeMap<String, String>,
    pub http_status: u16,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ttft_ms: Option<u64>,
    pub duration_ms: u64,
    pub tokens_emitted: u64,
    pub outcome: HttpOutcome,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prompt_preview: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub override_applied: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ObservationExecutionRecord {
    pub execution_id: u64,
    pub host_generation: u64,
    pub model: String,
    pub operation: String,
    pub streaming: bool,
    pub started_at_unix_ns: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub first_output_at_unix_ns: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compute_finished_at_unix_ns: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ended_at_unix_ns: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ttft_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prompt_tokens: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cached_prompt_tokens: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub completion_tokens: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub outcome: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModelLifecycleEvent {
    pub sequence: u64,
    pub at_unix_ns: u64,
    pub event: String,
    pub model: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExchangeRecord {
    pub exchange_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub served_exchange_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub served_attempt: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub served_target_peer_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observation_id: Option<String>,
    pub endpoint: String,
    pub observation_point: String,
    pub method: String,
    pub path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    pub headers: BTreeMap<String, String>,
    pub phases_seen: Vec<String>,
    pub first_seen_unix_ms: u64,
    pub last_seen_unix_ms: u64,
    #[serde(skip)]
    pub first_seen_instant: Option<Instant>,
    pub latency_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub execution_outcome: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub admission_denied: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub evidence_complete: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observer_evidence_complete: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_wire_digest: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub effective_request_wire_digest: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub response_wire_commitment: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub side_streams: Vec<SideStreamReceipt>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InspectRecentResponse {
    pub source: InspectSource,
    pub capacity: usize,
    pub in_flight: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub http: Option<Vec<HttpRequestRecord>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observation: Option<ObservationInspectSlice>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exchange: Option<Vec<ExchangeRecord>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub events: Option<Vec<RuntimeEventRecord>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ObservationInspectSlice {
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    pub active: Vec<ObservationExecutionRecord>,
    pub recent_finished: Vec<ObservationExecutionRecord>,
    pub recent_model_events: Vec<ModelLifecycleEvent>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HttpStats {
    pub total_requests: u64,
    pub in_flight: u64,
    pub completed: u64,
    pub client_disconnected: u64,
    /// Alias of `client_disconnected` for A/B timeout/cancellation assertions.
    pub cancelled_count: u64,
    pub injected_errors: u64,
    pub mid_stream_drops: u64,
    pub malformed_sse: u64,
    pub backpressure_503: u64,
    pub buffered_records: usize,
    pub per_model: BTreeMap<String, u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub avg_ttft_ms: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub avg_duration_ms: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ObservationStats {
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    pub host_generation: u64,
    pub active_executions: usize,
    pub finished_executions: u64,
    pub ready_models: Vec<String>,
    pub events_received: u64,
    pub lost_events: u64,
    pub feed_overflows: u64,
    pub watermark_unix_ns: u64,
    pub buffered_records: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExchangeStats {
    pub total_events: u64,
    pub distinct_exchanges: u64,
    pub buffered_records: usize,
    pub denied_count: u64,
    pub side_streams_verified: u64,
    pub outcomes: BTreeMap<String, u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RuntimeEventsStats {
    pub total_events: u64,
    pub buffered_records: usize,
    pub by_category: BTreeMap<String, u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InspectorStats {
    pub capacity: usize,
    pub http: HttpStats,
    pub observation: ObservationStats,
    pub exchange: ExchangeStats,
    pub events: RuntimeEventsStats,
    pub side_streams: SideStreamStats,
}

/// Where this plugin bound its side-stream sockets, so suites can check the host's
/// path choice (private dir, long or empty `$TMPDIR`) on a live run.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SideStreamStats {
    pub bound: u64,
    pub last_endpoint: Option<String>,
    /// A path, or a Windows pipe name; never relative to the working directory.
    pub last_endpoint_absolute: Option<bool>,
}
