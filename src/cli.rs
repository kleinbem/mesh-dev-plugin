//! Command-line configuration and startup fault-injection flags for `mesh-dev`.

use std::time::Duration;

use clap::{Parser, Subcommand, ValueEnum};

use crate::models::ALL_MODELS;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, ValueEnum)]
pub enum GpuProbeMode {
    /// Automatically detect Tegra UMA, DRM sysfs, or `nvidia-smi` when available.
    #[default]
    Auto,
    /// Disable GPU memory probing (read `/proc/meminfo` and self RSS only).
    Off,
    /// Query `nvidia-smi` with a short timeout.
    NvidiaSmi,
    /// Read Linux DRM sysfs VRAM counters only.
    Drm,
}

#[derive(Debug, Parser)]
#[command(
    name = "mesh-dev",
    version,
    about = "Zero-GPU developer & test plugin for Mesh-LLM: programmable fake OpenAI models, supervision fault injection, and live observation/exchange inspection."
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Option<Command>,

    /// Print the packaged `PluginManifest` JSON to stdout and exit (`mesh-llm` command-plugin schema probe).
    #[arg(long, global = true, default_value_t = false)]
    pub print_package_manifest: bool,

    /// Plugin runtime arguments used when launched directly by `mesh-llm`.
    #[command(flatten)]
    pub plugin_args: DevArgs,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Run as a standalone OpenAI-compatible HTTP server (no `mesh-llm` required).
    Serve {
        /// Listen host address.
        #[arg(long, default_value = "127.0.0.1")]
        host: String,
        /// Listen TCP port (`0` for ephemeral).
        #[arg(long, default_value_t = 8080)]
        port: u16,
        #[command(flatten)]
        dev: DevArgs,
    },
    /// Run as a Mesh-LLM v3 IPC plugin (`MESH_LLM_PLUGIN_ENDPOINT`; default when no subcommand is passed).
    Plugin {
        #[command(flatten)]
        dev: DevArgs,
    },
    /// Print the packaged `PluginManifest` JSON to stdout and exit.
    Manifest {
        #[command(flatten)]
        dev: DevArgs,
    },
    /// Run a one-shot live memory probe and print JSON to stdout.
    MemProbe {
        #[arg(long, value_enum, default_value_t = GpuProbeMode::Auto)]
        gpu_probe: GpuProbeMode,
    },
    /// Preflight check: verify `mesh-llm` binary, CA bundle, hardware tier, swap/zram, and GPU headroom.
    Check {
        /// Path or command name of the `mesh-llm` binary to inspect.
        #[arg(long, env = "MESH_LLM_BIN", default_value = "mesh-llm")]
        mesh_llm: String,
        #[arg(long, value_enum, default_value_t = GpuProbeMode::Auto)]
        gpu_probe: GpuProbeMode,
        /// Output machine-readable JSON instead of human-readable report.
        #[arg(long, default_value_t = false)]
        json: bool,
    },
    /// Internal isolated worker subprocess entrypoint.
    #[command(name = "_worker", hide = true)]
    Worker,
    /// Execute one or more declarative TOML E2E test suites against a real `mesh-llm` binary.
    TestSuite {
        /// Paths to `.toml` suite files.
        #[arg(required = true)]
        suites: Vec<std::path::PathBuf>,
        /// Path or command name of the `mesh-llm` binary to test against.
        #[arg(long, env = "MESH_LLM_BIN", default_value = "mesh-llm")]
        mesh_llm: String,
        /// Optional path to a packaged `mesh-dev-*.tar.gz` archive (defaults to invoking the current `mesh-dev` binary directly).
        #[arg(long)]
        archive: Option<std::path::PathBuf>,
        /// Isolated OpenAI HTTP port.
        #[arg(long, default_value_t = 19337)]
        port: u16,
        /// Isolated console/control API port.
        #[arg(long, default_value_t = 13131)]
        console_port: u16,
        /// Isolated mesh P2P bind port.
        #[arg(long, default_value_t = 17842)]
        bind_port: u16,
        /// Run each suite this many times.
        #[arg(long, default_value_t = 1)]
        repeat: u32,
        /// Copy the mesh-llm log of each failed run into this directory.
        #[arg(long)]
        keep_logs: Option<std::path::PathBuf>,
    },
}

#[derive(Debug, Clone, clap::Args)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "clap CLI flags map directly to independent boolean switches"
)]
pub struct DevArgs {
    /// Plugin registration name advertised in manifests and schema probes.
    #[arg(long, env = "MESH_LLM_PLUGIN_NAME", default_value = "mesh-dev")]
    pub plugin_name: String,

    /// Comma-separated subset of `dev/*` model IDs to advertise (defaults to all built-in models).
    #[arg(long, env = "MESH_DEV_MODELS", value_delimiter = ',')]
    pub models: Vec<String>,

    /// Maximum simultaneous in-flight HTTP inference requests before returning synchronous `503`
    /// (defaults to `1` for deterministic concurrency/spillover routing A/B tests).
    #[arg(
        long,
        alias = "max-concurrent",
        env = "MESH_DEV_MAX_CONCURRENCY",
        default_value_t = 1
    )]
    pub max_concurrency: usize,

    /// Size to advertise for a model, as `MODEL=BILLIONS` (repeatable or comma-separated), e.g.
    /// `dev/echo=32`. The host reads it from `/v1/models` as `parameter_count_b`; `MoA` convenes a
    /// committee only when a member is 10B or larger, and an unsized model counts as small.
    #[arg(
        long = "model-size-b",
        env = "MESH_DEV_MODEL_SIZES_B",
        value_delimiter = ',',
        value_parser = parse_model_size_b
    )]
    pub model_sizes_b: Vec<(String, f64)>,

    /// Optional per-token delay in milliseconds applied to streaming `dev/echo` and slow SSE pacing
    /// (e.g. `500` to simulate a 2 tok/s node vs a fast peer in a 2-node mesh).
    #[arg(long, env = "MESH_DEV_TOKEN_DELAY_MS", default_value_t = 0)]
    pub token_delay_ms: u64,

    /// Keep the plugin in a `"loading"` state for `<N>` seconds after initialization before
    /// exposing `/v1/models` (for testing `ENDPOINT_STARTUP_GRACE_SECS = 30s` and health transitions).
    #[arg(long, env = "MESH_DEV_STARTUP_DELAY_SECS", default_value_t = 0)]
    pub startup_delay_secs: u64,

    /// Sub-second loading delay in milliseconds (additive with `--startup-delay-secs`, useful in fast tests).
    #[arg(long, env = "MESH_DEV_STARTUP_DELAY_MS", default_value_t = 0)]
    pub startup_delay_ms: u64,

    /// Ring buffer capacity per inspector source (`http`, `observation`, `exchange`).
    #[arg(long, env = "MESH_DEV_RING_CAPACITY", default_value_t = 256)]
    pub ring_capacity: usize,

    /// Default TTFT delay in milliseconds for `dev/slow-ttft-15s`.
    #[arg(long, env = "MESH_DEV_SLOW_TTFT_MS", default_value_t = 15_000)]
    pub slow_ttft_ms: u64,

    /// Default per-token interval in milliseconds for `dev/slow-sse-1tps`.
    #[arg(long, env = "MESH_DEV_SLOW_SSE_INTERVAL_MS", default_value_t = 1_000)]
    pub slow_sse_interval_ms: u64,

    /// Default number of valid SSE chunks flushed before TCP drop on `dev/mid-stream-drop`.
    #[arg(long, env = "MESH_DEV_MID_STREAM_CHUNKS", default_value_t = 3)]
    pub mid_stream_chunks: u32,

    /// GPU memory probing strategy for `dev/mem-probe`.
    #[arg(long, env = "MESH_DEV_GPU_PROBE", value_enum, default_value_t = GpuProbeMode::Auto)]
    pub gpu_probe: GpuProbeMode,

    /// Return `PluginError::startup_disabled` during `InitializeRequest` (optional custom reason).
    #[arg(
        long,
        num_args = 0..=1,
        default_missing_value = "startup disabled by --startup-disabled"
    )]
    pub startup_disabled: Option<String>,

    /// Artificial delay in milliseconds before responding to `InitializeRequest`.
    #[arg(long, env = "MESH_DEV_INIT_DELAY_MS", default_value_t = 0)]
    pub init_delay_ms: u64,

    /// Exit immediately with the given exit code on startup (for crash-loop backoff testing).
    #[arg(long)]
    pub exit_on_start: Option<i32>,

    /// Boot with `HealthRequest` failing immediately (optional custom error detail).
    #[arg(
        long,
        num_args = 0..=1,
        default_missing_value = "injected unhealthy on start"
    )]
    pub unhealthy_on_start: Option<String>,

    /// Opt in to declaring `request_transform.v1` (off by default because transforms fail closed on all requests).
    #[arg(
        long,
        env = "MESH_DEV_ENABLE_REQUEST_TRANSFORM",
        default_value_t = false
    )]
    pub enable_request_transform: bool,

    /// Opt in to declaring `peer_evidence_verifier` (`mesh-dev.evidence.v1` / `verify_peer_evidence`).
    #[arg(
        long,
        env = "MESH_DEV_ENABLE_PEER_EVIDENCE_VERIFIER",
        default_value_t = false
    )]
    pub enable_peer_evidence_verifier: bool,

    /// Disable advertising the built-in `dev/virtual-echo` virtual model.
    #[arg(long, env = "MESH_DEV_NO_VIRTUAL_MODEL", default_value_t = false)]
    pub no_virtual_model: bool,

    /// Explicitly allow running on a public mesh (refused by default to prevent exposing dev fault ops).
    #[arg(long, env = "MESH_DEV_ALLOW_PUBLIC_MESH", default_value_t = false)]
    pub allow_public_mesh: bool,

    /// Optional Bearer API key required on standalone `serve` `/v1/*` routes.
    #[arg(long, env = "MESH_DEV_API_KEY")]
    pub api_key: Option<String>,

    /// Run inference inside a lazily spawned isolated `_worker` subprocess (reclaimed on `/v1/unload`
    /// or `--idle-timeout-secs 0`).
    #[arg(long, env = "MESH_DEV_ISOLATED_WORKER", default_value_t = false)]
    pub isolated_worker: bool,

    /// Seconds of idle time before unloading/reaping an isolated worker (`0` = reap before response EOF).
    #[arg(long, env = "MESH_DEV_IDLE_TIMEOUT_SECS")]
    pub idle_timeout_secs: Option<u64>,

    /// Simulated MiB of RAM allocated on first inference and freed on `POST /v1/unload` (or worker exit).
    #[arg(long, env = "MESH_DEV_SIMULATE_RAM_MB", default_value_t = 0)]
    pub simulate_ram_mb: usize,

    /// Also declare a `transcription_v1` inference endpoint serving `dev/transcribe`, so a suite can
    /// check how the host catalogs a non-chat plugin model.
    #[arg(long, env = "MESH_DEV_TRANSCRIPTION_ENDPOINT", default_value_t = false)]
    pub transcription_endpoint: bool,
}

impl Default for DevArgs {
    fn default() -> Self {
        Self {
            plugin_name: "mesh-dev".to_string(),
            models: Vec::new(),
            max_concurrency: 1,
            model_sizes_b: Vec::new(),
            token_delay_ms: 0,
            startup_delay_secs: 0,
            startup_delay_ms: 0,
            ring_capacity: 256,
            slow_ttft_ms: 15_000,
            slow_sse_interval_ms: 1_000,
            mid_stream_chunks: 3,
            gpu_probe: GpuProbeMode::Auto,
            startup_disabled: None,
            init_delay_ms: 0,
            exit_on_start: None,
            unhealthy_on_start: None,
            enable_request_transform: false,
            enable_peer_evidence_verifier: false,
            no_virtual_model: false,
            allow_public_mesh: false,
            api_key: None,
            isolated_worker: false,
            idle_timeout_secs: None,
            simulate_ram_mb: 0,
            transcription_endpoint: false,
        }
    }
}

/// Parse one `MODEL=BILLIONS` pair; the size must be a positive finite number.
fn parse_model_size_b(value: &str) -> Result<(String, f64), String> {
    let (model, size) = value
        .split_once('=')
        .ok_or_else(|| format!("expected MODEL=BILLIONS, got {value:?}"))?;
    let model = model.trim();
    if model.is_empty() {
        return Err(format!("missing model id in {value:?}"));
    }
    let size: f64 = size
        .trim()
        .parse()
        .map_err(|err| format!("invalid size in {value:?}: {err}"))?;
    if !size.is_finite() || size <= 0.0 {
        return Err(format!("size in {value:?} must be a positive number"));
    }
    Ok((model.to_string(), size))
}

impl DevArgs {
    /// Resolve the effective plugin name, falling back to `"mesh-dev"` when blank.
    pub fn resolved_plugin_name(&self) -> &str {
        let trimmed = self.plugin_name.trim();
        if trimmed.is_empty() {
            "mesh-dev"
        } else {
            trimmed
        }
    }

    /// Resolve the enabled model IDs, defaulting to all built-in models if `--models` is empty.
    pub fn resolved_models(&self) -> Vec<String> {
        if self.models.is_empty() {
            ALL_MODELS.iter().map(|m| (*m).to_string()).collect()
        } else {
            self.models
                .iter()
                .map(|m| m.trim())
                .filter(|m| !m.is_empty())
                .map(ToString::to_string)
                .collect()
        }
    }

    pub fn total_startup_delay(&self) -> Duration {
        Duration::from_secs(self.startup_delay_secs) + Duration::from_millis(self.startup_delay_ms)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_print_package_manifest_with_optional_plugin_flags() {
        let cli = Cli::try_parse_from(["mesh-dev", "--print-package-manifest"])
            .expect("parse --print-package-manifest");
        assert!(cli.print_package_manifest);
        assert!(cli.command.is_none());

        let with_flags = Cli::try_parse_from([
            "mesh-dev",
            "--enable-request-transform",
            "--plugin-name",
            "dev-a",
            "--print-package-manifest",
        ])
        .expect("parse --print-package-manifest with plugin flags");
        assert!(with_flags.print_package_manifest);
        assert!(with_flags.plugin_args.enable_request_transform);
        assert_eq!(with_flags.plugin_args.resolved_plugin_name(), "dev-a");
        let blank_name = DevArgs {
            plugin_name: "   ".to_string(),
            ..DevArgs::default()
        };
        assert_eq!(blank_name.resolved_plugin_name(), "mesh-dev");

        let after_subcommand = Cli::try_parse_from([
            "mesh-dev",
            "plugin",
            "--enable-request-transform",
            "--print-package-manifest",
        ])
        .expect("parse --print-package-manifest after subcommand");
        assert!(after_subcommand.print_package_manifest);
        let Some(Command::Plugin { dev }) = after_subcommand.command else {
            panic!("expected Plugin subcommand");
        };
        assert!(dev.enable_request_transform);
    }

    #[test]
    fn model_size_flag_takes_model_billions_pairs() {
        let cli = Cli::try_parse_from([
            "mesh-dev",
            "plugin",
            "--model-size-b",
            "dev/echo=32,dev/slow-sse-1tps=14.5",
            "--model-size-b",
            " dev/mem-probe = 70 ",
        ])
        .expect("parse --model-size-b");
        let Some(Command::Plugin { dev }) = cli.command else {
            panic!("expected Plugin subcommand");
        };
        assert_eq!(
            dev.model_sizes_b,
            vec![
                ("dev/echo".to_string(), 32.0),
                ("dev/slow-sse-1tps".to_string(), 14.5),
                ("dev/mem-probe".to_string(), 70.0),
            ]
        );

        for bad in [
            "dev/echo",
            "=32",
            "dev/echo=",
            "dev/echo=big",
            "dev/echo=0",
            "dev/echo=-1",
            "dev/echo=inf",
            "dev/echo=NaN",
        ] {
            assert!(
                Cli::try_parse_from(["mesh-dev", "plugin", "--model-size-b", bad]).is_err(),
                "accepted {bad:?}"
            );
        }
    }
}
