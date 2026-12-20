# Mesh-LLM `0.81.0-rc.2` Plugin Capability Audit & Bug Report

This document audits every plugin capability defined in `mesh-llm 0.81.0-rc.2` (`mesh-llm-plugin` and
`mesh-llm-host-runtime` at upstream commit `f54b4dea02`), maps each surface to declarative conformance tests in
`mesh-dev`, and records every bug and SDK/DSL gap verified live against the real `mesh-llm`
binary.

## How to Reproduce Everything

```bash
# 1. In-process Rust unit, protocol, lifecycle, security, and declarative `plugin!` DSL tests (45 tests)
nix develop --command cargo test --locked -- --test-threads 1

# 2. The declarative TOML E2E suites live against a real `mesh-llm` (suites 01-05: 112 steps)
nix develop --command just e2e-suites /path/to/mesh-llm

# 3. exclusive_gpu suites 06-09: 06-08 need a small GGUF next to a native runtime and skip without it
MESH_DEV_NATIVE_GGUF=$(realpath /path/to/Qwen3-0.6B-Q4_K_M.gguf) nix develop --command just e2e-suites /path/to/mesh-llm
```

---

## Complete Capability Matrix (`mesh-llm 0.81.0-rc.2`)

| # | Capability / Surface | `SimplePlugin` SDK | `plugin!` Macro DSL | Live E2E Status (`mesh-llm 0.81.0-rc.2`) | Declarative Test Coverage |
|---|---|---|---|---|---|
| 1 | Managed OpenAI inference endpoint (`endpoint:inference/openai_compatible`) | Yes | Yes (`inference::provider`) | **PASS** (exact-match `/v1/models` routing; ~15s health re-poll) | `suites/01`, `suites/04` |
| 2 | Operations (`mesh-llm plugins call` + `/api/plugins/<name>/tools/<op>`) | Yes (`OperationRouter`) | Yes (`mcp::tool`) | **PASS** (`INVALID_PARAMS` maps to HTTP 400) | `suites/01`, `suites/02` |
| 3 | Typed `config_schema` & `[plugin.settings]` strict validation | Yes (`config_schema`) | Yes (`config: [...]`) | **PASS** (bundled `plugin-manifest.json` in archives, or `--print-package-manifest` for `command` plugins) | `suites/02` Steps 1–2 |
| 4 | Stapled buffered HTTP routes (`/api/plugins/<name>/http/*`) | Yes (`http_get`/`http_post`) | Yes (`http::get`/`post`, **leaks MCP tools — Bug #1**) | **PASS** (`GET /ping`, `POST /echo`) | `suites/02` Steps 5–6, `tests/declarative_dsl.rs` |
| 5 | Stapled streamed HTTP routes (`StreamMode::Http1` side stream) | Yes (`on_open_stream` + `.streamed_response()`) | **No** (no `on_open_stream`) | **PASS** (`GET /stream` SSE over Unix side stream) | `suites/02` Step 7 |
| 6 | MCP Tools (`POST /mcp` Streamable HTTP `tools/list`, `tools/call`) | Yes | Yes | **PASS** (qualified as `<plugin>.<tool>`) | `suites/02` Steps 8–9 |
| 7 | MCP Exact Resources (`resources/list`, `resources/read`) | Yes (`ResourceRouter`) | Yes (`mcp::resource`) | **PASS** (`mesh-dev://status`, `mesh-dev://models`) | `suites/02` Steps 10–11 |
| 8 | MCP Resource Templates (`resources/templates/list`, prefix read) | Yes (`add_prefix_template`) | Yes (`mcp::resource_template`) | **PASS** (`mesh-dev://inspect/{source}`) | `suites/02` Steps 12–13 |
| 9 | MCP Prompts (`prompts/list`, `prompts/get`) | Yes (`PromptRouter`) | Partial (`mcp::prompt` **missing `.argument()` — Gap #5**) | **PASS** (`mesh-dev.diagnose_model`) | `suites/02` Steps 14–15 |
| 10 | MCP Argument Completions (`completion/complete`) | Yes (`CompletionRouter`) | Yes (`mcp::completion`) | **PASS** (`ref/prompt` prefix filtering) | `suites/02` Step 16 |
| 11 | MCP SEP-2663 Tasks (`tasks/get`, `tasks/update`, `tasks/cancel`) | Yes (`TaskRouter` + `TaskStore`) | **No** | **PASS** (requires client `io.modelcontextprotocol/tasks` extension) | `suites/02` Steps 17–23 |
| 12 | Virtual Models (`dev/virtual-echo`) + nested `PluginContext::infer` | Yes (`VirtualModelRouter`) | **No** | **PASS** (non-streaming & SSE streaming) | `suites/02` Steps 24–25 |
| 13 | `plugin_status.v1` (`/api/status` -> `plugins.<name>`) | Yes (`publish_status` / `withdraw_status`) | **No** | **PASS** (`state = "ready"`, custom JSON `data`, withdraw) | `suites/02` Steps 26–28 |
| 14 | `plugin_keys.v1` (`announce_plugin_key` -> `/api/plugin-keys`) | Yes (`PluginContext`) | Partial (`on_initialized` only) | **PASS** (announce, list, withdraw via empty key) | `suites/02` Steps 29–31 |
| 15 | `peer_blocks.v1` (`allow_peer_blocks = true`) | Yes (`request_peer_block`) | Partial (`PluginContext` only) | **PASS** (block 7d + unblock) | `suites/02` Steps 32–33 |
| 16 | `local_channels.v1` + `mesh_event_*` subscriptions | Yes (`on_channel_message`, `on_mesh_event`) | Yes (`mesh: [...]`, `events: [...]`) | **PASS** (`send_channel` on `mesh-dev/bus`) | `suites/02` Step 34, `tests/declarative_dsl.rs` |
| 17 | `openai_exchange.v1` (admission, response headers, `sha256-v1` wire side streams) | Yes (`with_openai_exchange_handler` + `on_open_stream`) | **No** | **PASS** (header injection, HTTP 403 deny, `sha256-v1` receipts verified) | `suites/01`, `suites/02` Steps 35–40 |
| 18 | `request_transform.v1` (host-private pre-inference transform) | Yes (`with_request_transform`) | **No** | **PASS** (`unchanged`, `tag_system`, `reject`, `corrupt_model` rejected) | `suites/03` (10/10 steps) |
| 19 | `local_inference_observation.v1` (`allow_inference_observation = true`) | Yes (`subscribe_inference_observation`) | **No** | **PASS** (readiness + execution lifecycle events emitted for plugin endpoints; `upstream: Mesh-LLM/mesh-llm#3209`) | `suites/01` Steps 24–25, 27 |
| 20 | Host supervision, health checks, startup grace & crash restart | Yes (`with_health`, `STARTUP_DISABLED_ERROR_CODE`) | Partial (no `on_initialize`) | **PASS** (`--startup-delay-secs`, `inject_crash` restart recovery) | `suites/02` Steps 41–42, `suites/04` |
| 21 | `web_ui` static bundle & slots (`overview`, `diagnostics` config section) | Yes (`web_ui(...)`) | Yes (`web_ui: [...]`) | Added (`web-ui/register-mesh-plugin-ui.js` bundle + manifest + archive) | `suites/02` Steps 3–4, `tests/declarative_dsl.rs` |
| 22 | `model_assets.v1` host-managed `[[models]]` (`PrepareModelAssetsRequest`) | Yes (`models::ASSET_CAPABILITY`) | No | **PASS** (`local_dir` + `options.alias`) | `suites/10-model-assets.toml` |
| 23 | `peer_evidence_verifier` (`--enable-peer-evidence-verifier`, `verify_peer_evidence`) | Yes (`peer_evidence_verifier`) | No | Added (`mesh-dev.evidence.v1`, opt-in) | `src/mesh_adapter/mod.rs` unit test |

---

## Confirmed Upstream Bugs & Discrepancies

### Bug #1 — `plugin!` macro leaks synthetic stapled HTTP routes into MCP `tools/list` and `/api/plugins/<name>/tools`

- **Severity**: Medium (pollutes LLM MCP tool catalogs with internal HTTP endpoints)
- **Location**:
  - `mesh/crates/mesh-llm-plugin/src/dsl.rs:27-40` (`normalize_http_operation_name`)
  - `mesh/crates/mesh-llm-plugin/src/dsl.rs:882-947` (`HttpRouteBuilder::handle`)
  - `mesh/crates/mesh-llm-host-runtime/src/plugin/mcp/tool_dispatch.rs:199` (`PluginMcpServer::discover_tools`)
  - `mesh/crates/mesh-llm-host-runtime/src/api/routes/plugins.rs:265` (`handle_tools`)
- **Details**:
  When a plugin uses `plugin! { http: [ http::get("/ping")..., http::post("/echo")... ] }`,
  `HttpRouteBuilder::handle` synthesizes an operation name via `normalize_http_operation_name`
  (which also strips the leading `__` via `.trim_matches('_')`, turning `__http_get_/ping` into
  `http_get__ping`), appends it to `manifest.operations`, and registers it in `OperationRouter`.
  Neither the host MCP tool discovery nor `GET /api/plugins/<name>/tools` filters out HTTP-only
  bindings, so every stapled HTTP route leaks into LLM `tools/list`.
- **Upstream**: `upstream: Mesh-LLM/mesh-llm#3190` (`manifest.operations` fixed; `OperationRouter` still lists `__http_*` in `tools/list`)
- **Verification**: `cargo test --test declarative_dsl -- declarative_plugin_macro_exercises_all_arms_without_http_tool_leak`

### Bug #2 — OpenAI ingress port routes unknown `/api/...` POSTs to a random plugin inference model instead of `404`

- **Severity**: Medium (confusing 503 errors & wasted inference attempts when callers hit the wrong port)
- **Location**: `mesh/crates/mesh-llm-host-runtime/src/network/openai/ingress.rs:270-310` (`resolve_auto_routed_model`)
- **Details**:
  Sending `POST /api/plugins/mesh-dev/tools/env_probe` with body `{}` to the OpenAI ingress port
  (`--port`, default `9337`) instead of the console port (`--console`, default `3131`) parses
  `request.model_name = None`, treats the request as automatic model routing, picks an arbitrary
  advertised plugin model (e.g. `dev/tool-call-edge` or `dev/mem-probe`), and forwards the unknown
  path to that plugin endpoint, returning:
  ```json
  HTTP 503 {"error":{"message":"plugin endpoint for model 'dev/mem-probe' failed","type":"server_error","param":null,"code":"service_unavailable"}}
  ```
  Unknown paths on the OpenAI ingress listener should be rejected with `404 Not Found` before
  auto-routing runs.
- **Upstream**: `tracking: Mesh-LLM/mesh-llm#3186`, `upstream: Mesh-LLM/mesh-llm#3197` (**Fixed** in `107e1e060`)
- **Reproducer**: `suites/01-core-inference-and-inspector.toml` Step 26 (`unknown /api/... POST on OpenAI ingress returns 404 (#3197)`, now asserting `404` directly; requires `mesh-llm` commit `107e1e060` / `#3197` or newer).

### Bug #3 — `local_inference_observation.v1` does not observe plugin-hosted inference endpoints

- **Severity**: Medium (silent telemetry blind spot for plugins using `allow_inference_observation = true`)
- **Location**: `mesh/crates/mesh-llm-host-runtime/src/inference/skippy/{dedicated,mod}.rs`
- **Details**:
  `observe_frontend()` is only hooked into native Skippy inference execution. Plugin-hosted
  `openai_compatible` inference endpoints (`layerstream`, `flash-moe`, `mesh-dev`) are invisible
  to `local_inference_observation.v1`: subscribers succeed (`status = "subscribed"`), yet receive
  `0` execution events and `ready_models = []` even while `openai_exchange.v1` observes every
  request.
- **Upstream**: `tracking: Mesh-LLM/mesh-llm#3187`, `upstream: Mesh-LLM/mesh-llm#3209` (**Fixed** in `dd775498ff`)
- **Reproducer**: `suites/01-core-inference-and-inspector.toml` Steps 24–25 and 27 (now asserting `finished_executions >= 5`, `ready_models` populated, and `observation.recent_finished` non-empty directly).

### Bug #4 — `PluginRuntime::handle_initialize` returns `-32600` (`INVALID_REQUEST`) for missing host capabilities before checking `host_protocol_version`, causing supervisor restart loops

- **Severity**: Medium (causes restart churn when running newer plugins on older hosts)
- **Location**:
  - `mesh/crates/mesh-llm-plugin/src/runtime.rs:1067-1077` (`PluginRuntime::handle_initialize`)
  - `mesh/crates/mesh-llm-host-runtime/src/plugin/runtime.rs:410-423` (`parse_initialize_response`)
- **Details**:
  `PluginRuntime::handle_initialize` validates `host_capabilities::unsupported_requirement(...)`
  (such as `local_channels.v1` or `request_transform.v1`) *before* invoking `plugin.initialize(...)`
  (where `host_protocol_version` is checked) and returns `-32600` (`INVALID_REQUEST`).
  On the host side, `parse_initialize_response` only calls `mark_disabled()` on
  `STARTUP_DISABLED_ERROR_CODE` (`-32010`), treating `-32600` as a crash that triggers supervisor
  restarts even though host capabilities cannot change without upgrading/restarting the host.
- **Upstream**: `upstream: Mesh-LLM/mesh-llm#3189` (**Fixed** in `74c8765c`)
- **Reproducer**: `cargo test --test declarative_dsl -- missing_local_channels_capability_returns_startup_disabled`

### Bug #5 — External/plugin HTTP upstream requests are not cancelled on pre-header client disconnect

- **Severity**: Medium (orphaned upstream generation continues burning GPU/memory after the caller disconnects before TTFT)
- **Location**: `mesh/crates/mesh-llm-host-runtime/src/network/openai/external_endpoint.rs` (`proxy_http_endpoint_buffered`, `proxy_http_endpoint_streaming`)
- **Details**:
  Mid-stream SSE cancellation drops the upstream body stream cleanly, but if a client disconnects
  before the plugin endpoint sends its HTTP response headers (e.g. during a slow TTFT prefill),
  the upstream `reqwest` `.send().await` future is not raced against client disconnect and runs
  to completion.
- **Upstream**: `upstream: Mesh-LLM/mesh-llm#3194` (**Fixed** in `2fc1e3c79`)
- **Reproducer**: Send a request to `dev/slow-ttft-15s` through `mesh-llm` and drop the client connection after ~1s; verify the upstream request cancels immediately instead of finishing after 15s.

### Bug #6 — Plain-HTTP plugin health probes fail without a system CA bundle and follow proxy settings on loopback

- **Severity**: Medium (breaks plugin discovery completely in Nix sandboxes, minimal containers, and air-gapped hosts without `cacert`, and routes loopback health probes through `HTTP_PROXY`/`ALL_PROXY`)
- **Location**: `mesh/crates/mesh-llm-host-runtime/src/plugin/health.rs` (`probe_openai_compatible_http_endpoint_for_protocol`)
- **Details**:
  `probe_openai_compatible_http_endpoint_for_protocol` builds a default `reqwest::Client`, which
  fails with `build health probe client: builder error` when no system CA certificates are present
  and marks every local plain-HTTP plugin endpoint `"unhealthy"` with `0` models. Loopback
  `http://` probes also honor `HTTP_PROXY`/`ALL_PROXY` instead of talking to loopback directly.
- **Upstream**: `upstream: Mesh-LLM/mesh-llm#3196` (**Fixed** in `083c79a00`)
- **Reproducer**: Run `mesh-dev test-suite` against `mesh-llm` in a Nix sandbox without `pkgs.cacert` (or with empty `SSL_CERT_FILE`/`SSL_CERT_DIR` and closed `HTTP_PROXY`).

### Bug #7 — Plugin control connection desyncs and drops with `"Plugin frame too large"` when host and plugin send concurrently

- **Severity**: High (drops the plugin control connection mid-flight, causes `503` failures on active requests, and loses observation events)
- **Location**: `mesh/crates/mesh-llm-host-runtime/src/plugin/transport.rs`
- **Details**:
  The host transport loop runs `tokio::select!` over `outbound_rx.recv()` and `read_envelope(&mut stream)`, which performs two non-cancel-safe `read_exact` calls (4-byte length prefix then body). When an outbound envelope (such as an `openai_exchange.v1` or observation frame) becomes ready while an inbound frame is half-read, `select!` cancels the read, discards already-consumed bytes, and the next read interprets body bytes as a >16 MiB frame length.
- **Upstream**: `upstream: Mesh-LLM/mesh-llm#3228`, `upstream: Mesh-LLM/mesh-llm#3229` (**Fixed** in `5ceaa50f5`)
- **Reproducer**: `suites/01-core-inference-and-inspector.toml` (overlapping plugin requests with observation + `openai_exchange_grant` enabled, asserting `expect_log_not_contains = ["Plugin frame too large"]`).

---

### Bug #8 — Plugin endpoint models never have a size, so `MoA` never convenes a committee of them

- **Severity**: Medium (a pool of plugin-served models always takes the all-small direct route, however large the models behind the plugin are)
- **Location**: `mesh/crates/mesh-llm-host-runtime/src/mesh/announcements.rs` (`plugin_inference_descriptors`), `src/models/discovery.rs` (`collect_local`), `src/plugin/endpoint_probe.rs` (`parse_models_response`; in `health.rs` on main)
- **Details**:
  The host has no weights to measure for plugin endpoint models and read nothing about size from
  the endpoint's `/v1/models`, so their `parameter_count_b` stays unknown. `MoA` counts an unknown
  size as small. Plugins can now state `parameter_count_b` per `/v1/models` entry; mesh-dev does
  with `--model-size-b MODEL=BILLIONS`.
- **Upstream**: `upstream: Mesh-LLM/mesh-llm#3359` (draft)
- **Reproducer**: `suites/14-moa-sized-committee.toml` (both steps XFAIL on main, pass with the fix; needs `MESH_MOA_BIN`, since `mesh-moa` is an external plugin after Mesh-LLM/mesh-llm#3355)

### Bug #9 — The catalog describes every non-OCR plugin endpoint model as chat

- **Severity**: Low (a `transcription_v1`, image-text or depth endpoint's model is listed as `kind: llm` with chat operations and offered in `/v1/models`, while routing treats it as what it is)
- **Location**: `mesh/crates/mesh-llm-host-runtime/src/models/discovery.rs`
- **Details**:
  The `/mesh/v1/models` catalog built its own descriptor for plugin endpoint models and knew only
  document OCR. mesh-dev declares a `transcription_v1` endpoint serving `dev/transcribe` with
  `--transcription-endpoint`.
- **Upstream**: `upstream: Mesh-LLM/mesh-llm#3442` (**Fixed** in `975a88a5a`)
- **Reproducer**: `suites/18-plugin-transcription-catalog.toml` (both steps now assert the fixed catalog directly; requires `mesh-llm` commit `975a88a5a` / `#3442` or newer)

### Bug #10 — An empty `TMPDIR` binds side-stream sockets relative to the working directory

- **Severity**: Low (works while host and plugin share a working directory; leaves a socket there and fails where it isn't writable)
- **Location**: `mesh/crates/mesh-llm-plugin/src/io.rs` (`bind_side_stream`), `mesh-llm-host-runtime/src/plugin/transport.rs` (`unix_socket_path`)
- **Details**:
  `std::env::temp_dir()` returns `""` for a set but empty `TMPDIR` (service units and environment
  files produce them). The inspector's `stats` now reports `side_streams.last_endpoint` and
  whether it is absolute.
- **Upstream**: `upstream: Mesh-LLM/mesh-llm#3457` (**Fixed** in `ae7f814d6`)
- **Reproducer**: `suites/17-side-stream-empty-tmpdir.toml` (now asserting an absolute path directly; requires `mesh-llm` and a `mesh-llm-plugin` pin at `ae7f814d6` / `#3457` or newer). Suites 15 and 16 cover the default and a too-long `TMPDIR` (`upstream: Mesh-LLM/mesh-llm#3318`, `#3347`, `#3375`), which pass on main.

### Bug #11 — The host's plugin control socket has no short fallback beyond `TMPDIR`

- **Severity**: Low (needs a deep `$HOME` and a long `TMPDIR` at once; then no plugin loads)
- **Location**: `mesh/crates/mesh-llm-host-runtime/src/plugin/transport.rs` (`unix_socket_path`)
- **Details**:
  The host binds `<HOME>/.mesh-llm/run/plugins/<instance>-<name>.sock` and falls back to
  `TMPDIR` only. When both are past `sun_path`, every plugin fails with "plugin socket path for
  '<name>' exceeds the 107-byte AF_UNIX limit in both …". Side streams fall back to `/tmp` since
  `Mesh-LLM/mesh-llm#3347`; the control socket doesn't.
- **Upstream**: none yet
- **Reproducer**: `MESH_DEV_RUN_LONG_TMPDIR=1` with `suites/16-side-stream-long-tmpdir.toml` (the node doesn't start on Linux and macOS; Windows uses pipes and passes)

## Upstream Changes Under Test

### `exclusive_gpu` handoff for on-demand native models

- **Upstream**: `tracking: Mesh-LLM/mesh-llm#3174`, `upstream: Mesh-LLM/mesh-llm#3195` (**Merged** in `71b8b01a06`)
- **Suites**: `06-exclusive-gpu-handoff` (53 steps), `07-exclusive-gpu-opt-out` (3),
  `08-exclusive-gpu-edges` (22), `09-exclusive-gpu-no-native` (4)
- **Covers**: unload before the plugin runs, pinned models kept, native requests waiting and
  reloading, plugin requests serializing behind the handoff (and not serializing without on-demand
  models), streamed responses holding the GPU until they end, a dropped stream releasing it, client
  resets while waiting, warm requests on a retired port, owner unloads racing the handoff,
  selected-route denials, and a virtual model's nested call into the exclusive plugin.
- **Known limit (XFAIL in suite 06)**: a client that closes normally (FIN) while waiting can't be
  told apart from a write-half-closed client, which mesh-llm keeps serving, so that request still
  unloads native models and reaches the plugin. Only resets and QUIC stops skip the handoff.

---

## SDK & Declarative DSL Ergonomics Gaps

### Gap #5 — `plugin!` macro lags behind `SimplePlugin` by 9 v0.80.0 capabilities

`DeclarativePluginBuilder` / `plugin!` (`mesh/crates/mesh-llm-plugin/src/dsl.rs`) currently lacks
support for:
1. `VirtualModelRouter` (`virtual_model`)
2. `inference_observation` declaration / subscriber helper
3. `openai_exchange_hook` + `with_openai_exchange_handler`
4. `plugin_status`
5. `request_transform` + `with_request_transform`
6. `TaskRouter` (SEP-2663 `tasks/get`, `tasks/update`, `tasks/cancel`)
7. `on_open_stream` (needed for streamed stapled HTTP `StreamMode::Http1` and `sha256-v1` wire-byte side streams)
8. `on_initialize` (needed to read `[plugin.settings]` before `InitializeResponse`)
9. `McpPromptBuilder` (`dsl.rs:713-758`) has no `.argument(...)` method and hardcodes
   `arguments: None` in `prompts/list`, even though `mcp::completion("prompt.<name>.<arg>")`
   expects named prompt arguments.

### Gap #6 — Undocumented runtime contracts & silent failure modes

1. **Hex-encoded `openai_exchange.v1` response header prefix**:
   `mesh/crates/mesh-llm-host-runtime/src/plugin/exchange_metadata.rs:4` requires every
   hook-injected response header to match `format!("x-plugin-{}-", hex::encode(plugin_name.as_bytes()))`
   (e.g. `x-plugin-6d6573682d646576-hook` for `mesh-dev`) **and** be listed in both
   `manifest.openai_exchange_hook.headers` and `[plugin.openai_exchange_grant].headers`.
   `mesh-llm-plugin` does not export a `response_header_prefix()` helper.
2. **UUID-formatted `sha256-v1` side-stream token**:
   `mesh/crates/mesh-llm-host-runtime/src/plugin/exchange_streams.rs:70` validates that
   `OpenStreamResponse.token` parses as a 36-char RFC 4122 UUID (`uuid::Uuid::parse_str`). Under
   default `failure_policy = "best_effort"`, returning a non-UUID token silently trips the exchange
   circuit breaker after 3 requests and suppresses subsequent admission/header decisions without
   surfacing a client error.
3. **`plugin-manifest.json` / `--print-package-manifest` required for strict `[plugin.settings]`**:
   `mesh/crates/mesh-llm-plugin-manager/src/archive.rs:21` reads `<plugin>/plugin-manifest.json`
   at archive install time, and `command = "..."` plugins are probed via `<command> --print-package-manifest`
   (`upstream: Mesh-LLM/mesh-llm#3259`, **Fixed** in `3645cf83c1`). Without either manifest source, any
   `[plugin.settings]` entry fails `mesh-llm config validate` with `SchemaUnavailable`.
4. **`TaskStore<T>` unnecessary `T: Default` bound**:
   `mesh/crates/mesh-llm-plugin/src/helpers.rs:1086` derives `Default` on `TaskStore<T>` without
   providing `TaskStore::new()`, requiring custom task payload types to implement `Default`.
5. **Exact-match `/v1/models` routing & ~15s health re-poll cadence**:
   `mesh-llm` only routes OpenAI inference requests for model IDs returned by the plugin's
   `GET /v1/models` (returning `404 model_not_found` for unadvertised dynamic IDs), and after a
   `--startup-delay-secs` loading state (`GET /v1/models` returning `503`), `mesh-llm` picks up
   newly ready models on its ~15s health-probe cadence (observed: `14.9s` in Suite 04).

---

## Verified Corrections (Non-Bugs Confirmed Working Live)

- **`/api/status` plugin snapshots key**: Although the Rust struct field in
  `mesh/crates/mesh-llm-host-runtime/src/api/status.rs:400` is named `plugin_status`, it carries
  `#[serde(rename = "plugins")]`, so `GET /api/status` correctly serves snapshots under
  `plugins.<name>` matching `proto/plugin.proto:713`. Verified live in Suite 02 Step 27.
- **Ingress credential header stripping on OpenAI proxy**: `mesh-llm` strips
  `INGRESS_CREDENTIAL_HEADERS` (`Authorization`, `Proxy-Authorization`, `X-Api-Key`, `Api-Key`)
  before forwarding to plugin inference endpoints — verified by absence of those lowercase header
  keys in `dev/echo`'s `headers` map in Suite 01 Step 2 and Suite 05 Step 4 (because `dev/echo`
  keeps received sensitive header keys with value `"<redacted>"`, so key absence proves host
  stripping). Non-credential headers such as `Cookie`, `X-Owner-*`, and `X-Mesh-Control-*` are
  redacted by `dev/echo` itself rather than stripped by the external-endpoint proxy.
- **Admission deny reason**: When an `openai_exchange.v1` hook denies a request, `mesh-llm`
  returns HTTP `403` (or the plugin's `402`) with `code: "plugin_policy_denied"`. The node's own
  caller reads the plugin's `reason` as `error.message`; a mesh peer (`x-mesh-peer-caller`) gets
  the fixed host text `"OpenAI plugin admission rejected the exchange"` (Mesh-LLM/mesh-llm#3342,
  after 0.81.0). Verified live in Suite 02 Step 38, Suite 05 Steps 18–19 (a loopback request
  that only carries the peer marker) and Suite 13 Steps 5–6 (a request a joined peer node forwarded).
- **Host Hugging Face cache inheritance (`HF_HUB_CACHE` / `HF_XET_CACHE`)**: `mesh-llm` resolves
  writable Hub and Xet cache directories at startup (`main.rs` ->
  `prepare_download_directories().apply_to_process_environment()`) and writes `HF_HUB_CACHE` and
  `HF_XET_CACHE` into its own process environment before launching plugins, so spawned external
  plugins inherit both even when all `HF_*` variables are unset in the parent environment
  (verified live in Suite 01 Steps 8–9; `tracking: Mesh-LLM/mesh-llm#3192`,
  `upstream: Mesh-LLM/mesh-llm#3215` closed as already covered).

---

## Security Hardening & Live Boundary Verification

### `mesh-dev` Defense-in-Depth (`tests/security.rs` — 5/5 PASS)

1. **Private-mesh-only by default**: `mesh-dev` refuses `MeshVisibility::Public` with
   `PluginError::startup_disabled` (`-32010`) unless `--allow-public-mesh` is explicitly passed,
   preventing accidental exposure of fault-injection and inspection ops on public meshes.
2. **Bounded HTTP & side-stream surfaces**: embedded Axum server enforces a `4 MiB` request body
   limit (`413 Payload Too Large`), `sha256-v1` side streams enforce a `16 MiB` byte cap, and
   `TaskStore` enforces `MAX_TRACKED_TASKS = 256` and `MAX_TASK_LABEL_LEN = 256`.
3. **Zero-secret echo & env probes**: `env_probe` combines an explicit allowlist with a secret-keyword
   denylist; `dev/echo` and the HTTP inspector redact headers matching `mesh_llm_config::safe_exchange_header`
   (`token`, `secret`, `key`, `auth`, `cookie`, `session`, `jwt`, `x-owner-*`, `x-mesh-owner-*`,
   `x-mesh-control-*`) and bound captured header counts/lengths (`64` headers / `1024` bytes).
4. **Hardened Unix side streams**: `0o600` socket permissions + RAII `SocketCleanupGuard` on both
   `StreamMode::Http1` and `StreamMode::RawBytes`, CSPRNG `uuid::Uuid::new_v4()` `sha256-v1` auth
   tokens, and constant-time token comparison.

### Live `mesh-llm` Security Boundaries (`suites/05-security-boundaries.toml` — 21/21 PASS)

Verified live against real `mesh-llm 0.80.0`; the admission deny steps against MeshLLM main `4014f893` (after 0.81.0):
- `allow_inference_observation = false` denies the host observation feed (`status = "not_granted"`).
- `allow_peer_blocks = false` rejects `peer_block` operations (`4xx/5xx`).
- `env_probe` never leaks `MESH_LLM_JOIN_TOKEN`, `OPENAI_API_KEY`, `AWS_SECRET_ACCESS_KEY`, or `GITHUB_TOKEN`.
- OpenAI proxy strips `Authorization`, `Proxy-Authorization`, `X-Api-Key`, and `Api-Key` before plugin inference (verified by header-key absence in `dev/echo`), and `dev/echo` redacts `Cookie`, `X-Owner-Token`, and `X-Mesh-Control-Admin` while forwarding benign `X-Mesh-Dev-Nonce`.
- `openai_exchange.v1` blocks spoofed `Set-Cookie`, cross-plugin `x-plugin-<other>-*`, un-granted `x-plugin-<self>-*`, and CRLF-injected header values while still allowing validly granted `x-plugin-6d6573682d646576-hook`.
- Admission `Deny` returns HTTP `403 plugin_policy_denied` with the plugin's reason to the node's own caller and the fixed host message, never the reason, to a request carrying the peer marker. Suite 13 checks the same through a joined peer node.
- `sha256-v1` wire-byte side streams authenticate with CSPRNG UUIDv4 tokens and verify end-to-end.
