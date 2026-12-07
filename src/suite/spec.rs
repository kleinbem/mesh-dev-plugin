//! Declarative TOML suite specification and runtime state types.

use std::collections::BTreeMap;
use std::path::PathBuf;

use anyhow::Result;
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
pub struct SuiteSpec {
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub mesh: MeshSuiteConfig,
    #[serde(default, rename = "step")]
    pub steps: Vec<StepSpec>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "TOML suite schema maps independent boolean test options"
)]
pub struct MeshSuiteConfig {
    /// Extra CLI arguments passed to `mesh-dev` via `[[plugin]] args = [...]`.
    #[serde(default)]
    pub plugin_args: Vec<String>,
    /// Extra environment variables passed to `mesh-dev` via `[plugin.env]`.
    #[serde(default)]
    pub plugin_env: BTreeMap<String, String>,
    #[serde(default)]
    pub allow_inference_observation: bool,
    #[serde(default)]
    pub allow_peer_blocks: bool,
    /// Optional `[plugin.settings]` table validated against `mesh-dev`'s `config_schema`.
    #[serde(default)]
    pub settings: Option<toml::Table>,
    /// Optional `[plugin.openai_exchange_grant]` table.
    #[serde(default)]
    pub openai_exchange_grant: Option<toml::Table>,
    /// Omit installing and configuring the built-in `mesh-dev` plugin on this node.
    #[serde(default)]
    pub skip_mesh_dev: bool,
    /// Skip waiting for `dev/echo` on `/v1/models` before step 1 (e.g. for `--startup-delay-secs` tests).
    #[serde(default)]
    pub skip_initial_model_wait: bool,
    /// Set `exclusive_gpu = true` on the `mesh-dev` plugin entry.
    #[serde(default)]
    pub exclusive_gpu: bool,
    /// Start a serving node instead of `--client`, so `[[models]]` load on this host.
    #[serde(default)]
    pub serve: bool,
    /// Raw `[[models]]` entries; `${VAR}` in strings expands from the runner's environment.
    #[serde(default)]
    pub models: Vec<toml::Table>,
    /// Extra top-level tables merged into the generated `config.toml`.
    #[serde(default)]
    pub config: Option<toml::Table>,
    /// Extra environment for the `mesh-llm` process (for example `RUST_LOG`).
    #[serde(default)]
    pub node_env: BTreeMap<String, String>,
    /// Skip the suite instead of failing it when one of these runner variables is unset.
    #[serde(default)]
    pub requires_env: Vec<String>,
    /// Runner variables usable as `${VAR}` in steps, with the value used when the variable is unset
    /// (lets a runner tune a step to its hardware, such as a GPU much faster than CPU runners).
    #[serde(default)]
    pub env_defaults: BTreeMap<String, String>,
    /// How long to wait for the console to come up (native runtimes start slower).
    #[serde(default)]
    pub ready_timeout_ms: Option<u64>,
    /// Additional `[[plugin]]` entries registered alongside `mesh-dev` (for example `layerstream`).
    #[serde(default)]
    pub extra_plugins: Vec<ExtraPluginSpec>,
    /// Multi-node private mesh topology (`[[mesh.nodes]]`). When empty, a single node is
    /// launched from `[mesh]` itself.
    #[serde(default)]
    pub nodes: Vec<NodeSpec>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "TOML node spec maps independent boolean node options"
)]
pub struct NodeSpec {
    pub name: String,
    #[serde(default)]
    pub serve: bool,
    #[serde(default)]
    pub exclusive_gpu: bool,
    #[serde(default)]
    pub skip_mesh_dev: bool,
    #[serde(default)]
    pub skip_initial_model_wait: bool,
    #[serde(default)]
    pub plugin_args: Vec<String>,
    #[serde(default)]
    pub plugin_env: BTreeMap<String, String>,
    #[serde(default)]
    pub extra_plugins: Vec<ExtraPluginSpec>,
    #[serde(default)]
    pub models: Vec<toml::Table>,
    #[serde(default)]
    pub config: Option<toml::Table>,
    #[serde(default)]
    pub node_env: BTreeMap<String, String>,
    /// Name of an earlier `[[mesh.nodes]]` entry whose invite token this node joins via `--join`.
    #[serde(default)]
    pub join_node: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct ExtraPluginSpec {
    pub name: String,
    #[serde(default)]
    pub command: Option<String>,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default)]
    pub exclusive_gpu: bool,
    #[serde(default)]
    pub allow_inference_observation: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct AlternateLoadSpec {
    pub native_model: String,
    pub plugin_model: String,
    #[serde(default = "default_alternate_rounds")]
    pub rounds: u32,
    #[serde(default = "default_alternate_max_tokens")]
    pub native_max_tokens: u32,
    #[serde(default = "default_alternate_max_tokens")]
    pub plugin_max_tokens: u32,
    #[serde(default = "default_alternate_prompt")]
    pub prompt: String,
    #[serde(default)]
    pub sleep_between_ms: Option<u64>,
    #[serde(default)]
    pub expect_min_unloads: Option<u64>,
}

fn default_alternate_rounds() -> u32 {
    3
}

fn default_alternate_max_tokens() -> u32 {
    16
}

fn default_alternate_prompt() -> String {
    "Reply with ok.".to_string()
}

#[derive(Debug, Clone, Deserialize)]
pub struct StepSpec {
    pub name: String,
    /// Optional target node name when `[[mesh.nodes]]` is configured (defaults to the first node).
    #[serde(default)]
    pub node: Option<String>,
    /// Invoke a plugin operation (`POST /api/plugins/mesh-dev/tools/<op>`).
    #[serde(default)]
    pub op: Option<String>,
    /// JSON input for `op` (defaults to `{}`).
    #[serde(default)]
    pub input: Option<toml::Value>,
    /// Call an OpenAI proxy endpoint on the OpenAI port (`--port`).
    #[serde(default)]
    pub openai: Option<HttpCallSpec>,
    /// Call a control/console API endpoint on the console port (`--console`).
    #[serde(default)]
    pub console_http: Option<HttpCallSpec>,
    /// Call an MCP JSON-RPC method over Streamable HTTP `POST /mcp` on the console port.
    #[serde(default)]
    pub mcp: Option<McpCallSpec>,
    /// Sleep for the given number of milliseconds.
    #[serde(default)]
    pub sleep_ms: Option<u64>,
    /// Poll `GET /v1/models` until the specified model appears (in milliseconds, default 30s).
    #[serde(default)]
    pub wait_model: Option<String>,
    /// Poll `dev/echo` until `plugin_instance_id` differs from the saved variable name.
    #[serde(default)]
    pub wait_restart_from: Option<String>,
    /// Optional timeout in milliseconds for wait/HTTP operations (default: 20000).
    #[serde(default)]
    pub timeout_ms: Option<u64>,
    /// Exact expected HTTP status code.
    #[serde(default)]
    pub expect_status: Option<u16>,
    /// Inclusive expected HTTP status range `[min, max]`.
    #[serde(default)]
    pub expect_status_range: Option<[u16; 2]>,
    /// Substrings that MUST appear in the response body.
    #[serde(default)]
    pub expect_contains: Vec<String>,
    /// Substrings that MUST NOT appear in the response body.
    #[serde(default)]
    pub expect_not_contains: Vec<String>,
    /// Expected response headers (case-insensitive header name -> expected substring).
    #[serde(default)]
    pub expect_headers: BTreeMap<String, String>,
    /// Response header names (case-insensitive) that MUST NOT be present.
    #[serde(default)]
    pub expect_absent_headers: Vec<String>,
    /// Dotted JSON path assertions (`"path.to.field" = value` or `{ gte = N }`, `{ ne = "..." }`, `{ exists = true }`, `{ len_gte = N }`, `{ contains = "..." }`).
    #[serde(default)]
    pub expect_json: BTreeMap<String, toml::Value>,
    /// Save dotted JSON paths from the response into variables (`var_name = "path.to.field"`).
    #[serde(default)]
    pub save_json: BTreeMap<String, String>,
    /// Record failures as non-fatal XFAIL/finding notes instead of aborting (for documenting known upstream bugs).
    #[serde(default)]
    pub expect_failure_note: Option<String>,
    /// Read a file into a variable (`${NODE_HOME}` is the node's temporary HOME,
    /// `${OWNER_CONTROL_TOKEN}` the path of its owner-control token).
    #[serde(default)]
    pub read_file: Option<ReadFileSpec>,
    /// Fail unless the named background request is still waiting for its response.
    #[serde(default)]
    pub expect_pending: Option<String>,
    /// Print the response status and body (for writing suites).
    #[serde(default)]
    pub dump: bool,
    /// Join the named background request (`openai.background`) and check its response.
    #[serde(default)]
    pub await_background: Option<String>,
    /// Abort the named background request, closing its socket: a client disconnect.
    #[serde(default)]
    pub drop_background: Option<String>,
    /// Retry the step until its assertions pass or `timeout_ms` runs out.
    #[serde(default)]
    pub poll: bool,
    /// Remember the current end of the mesh-llm log under this name.
    #[serde(default)]
    pub log_mark: Option<String>,
    /// Limit this step's log assertions to lines written after the named mark.
    #[serde(default)]
    pub log_since: Option<String>,
    /// Substrings the mesh-llm log must contain.
    #[serde(default)]
    pub expect_log_contains: Vec<String>,
    /// Substrings the mesh-llm log must not contain.
    #[serde(default)]
    pub expect_log_not_contains: Vec<String>,
    /// Exact number of log lines containing each substring.
    #[serde(default)]
    pub expect_log_count: BTreeMap<String, usize>,
    /// Alternate native and plugin inference requests for `rounds` iterations and report
    /// per-round latencies + `mesh-dev` unload count.
    #[serde(default)]
    pub alternate: Option<AlternateLoadSpec>,
    /// Assert current NVIDIA GPU VRAM usage (MiB) is below this threshold; skips cleanly
    /// when no NVIDIA GPU is available.
    #[serde(default)]
    pub expect_gpu_memory_below_mib: Option<u64>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ReadFileSpec {
    pub path: String,
    /// Variable that receives the trimmed file content.
    pub var: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct HttpCallSpec {
    #[serde(default = "default_post")]
    pub method: String,
    pub path: String,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    #[serde(default)]
    pub body: Option<toml::Value>,
    /// Open a concurrent background holder request against this same spec (for backpressure tests)?
    #[serde(default)]
    pub concurrent_background: bool,
    /// Start the request in the background under this name; `await_background` checks it later.
    #[serde(default)]
    pub background: Option<String>,
    /// Close with a reset (SO_LINGER 0) when dropped instead of an orderly FIN.
    #[serde(default)]
    pub reset_on_drop: bool,
}

fn default_post() -> String {
    "POST".to_string()
}

#[derive(Debug, Clone, Deserialize)]
pub struct McpCallSpec {
    pub method: String,
    #[serde(default)]
    pub params: Option<toml::Value>,
}

#[derive(Debug, Clone)]
pub struct SuiteRunOptions {
    pub mesh_llm_bin: String,
    pub archive: Option<PathBuf>,
    pub port: u16,
    pub console_port: u16,
    pub bind_port: u16,
    /// Run each suite this many times (races only show up under repetition).
    pub repeat: u32,
    /// Copy the mesh-llm log of a failed run into this directory.
    pub keep_logs: Option<PathBuf>,
}

pub(super) struct HttpResponse {
    pub status: u16,
    pub headers: BTreeMap<String, String>,
    pub body: String,
}

pub(super) enum SuiteOutcome {
    Passed(usize),
    Skipped(String),
}

#[derive(Debug)]
pub(super) struct StepFailureError {
    pub step_name: String,
    pub first_line: String,
    pub source: anyhow::Error,
}

impl std::fmt::Display for StepFailureError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:#}", self.source)
    }
}

impl std::error::Error for StepFailureError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.source.as_ref())
    }
}

pub(super) type BackgroundRequest = tokio::task::JoinHandle<Result<HttpResponse>>;

#[derive(Debug, Clone)]
pub(super) struct NodeEndpoint {
    pub port: u16,
    pub console_port: u16,
    pub log_path: PathBuf,
}

/// Per-run state shared by the steps of one suite.
pub(super) struct RunCtx {
    pub vars: BTreeMap<String, String>,
    pub mcp_sessions: BTreeMap<String, String>,
    pub mcp_req_id: u64,
    pub background_handles: Vec<tokio::task::JoinHandle<()>>,
    pub named_background: BTreeMap<String, BackgroundRequest>,
    pub nodes: BTreeMap<String, NodeEndpoint>,
    pub default_node: String,
    pub log_marks: BTreeMap<String, usize>,
}

impl RunCtx {
    pub fn new(default_node: String, nodes: BTreeMap<String, NodeEndpoint>) -> Self {
        Self {
            vars: BTreeMap::new(),
            mcp_sessions: BTreeMap::new(),
            mcp_req_id: 1,
            background_handles: Vec::new(),
            named_background: BTreeMap::new(),
            nodes,
            default_node,
            log_marks: BTreeMap::new(),
        }
    }

    pub fn node_name<'a>(&'a self, requested: Option<&'a str>) -> &'a str {
        requested.unwrap_or(&self.default_node)
    }

    pub fn resolve_node(&self, requested: Option<&str>) -> Result<&NodeEndpoint> {
        let name = self.node_name(requested);
        self.nodes
            .get(name)
            .ok_or_else(|| anyhow::anyhow!("unknown suite node '{name}'"))
    }

    pub fn abort_all(&mut self) {
        for h in self.background_handles.drain(..) {
            h.abort();
        }
        for (_, h) in std::mem::take(&mut self.named_background) {
            h.abort();
        }
    }
}
