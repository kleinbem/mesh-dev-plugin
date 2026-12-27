# Architecture

High-level module map, runtime boundaries, and invariants for `mesh-dev-plugin` (`mesh-dev`).

## System Overview

```mermaid
flowchart LR
  CLI["CLI (src/main.rs, src/cli.rs)"] --> Adapter["Mesh Plugin Adapter (src/mesh_adapter/)"]
  CLI --> Suite["Declarative E2E Runner (src/suite/)"]
  Adapter --> Server["Fake OpenAI HTTP Server (src/server/)"]
  Server --> Models["Programmable Models (src/models/)"]
  Server --> Faults["Fault Injection (src/faults.rs)"]
  Server --> Inspector["Live Inspector (src/inspector/)"]
  Adapter --> Probes["Probes (src/capabilities.rs, src/mem_probe.rs, src/env_probe.rs)"]
  Suite --> Process["Real mesh-llm Process (src/suite/process.rs)"]
  Xtask["Build & Verification (xtask/src/)"] --> CLI
```

## Layout & Key Entry Points

| Path | Role | Key Entry Points |
|---|---|---|
| `src/main.rs`, `src/cli.rs`, `src/lib.rs` | Binary entry point and CLI subcommands (`serve`, `mesh-plugin`, `test-suite`, `inspect`). | `src/main.rs`, `src/cli.rs` |
| `src/mesh_adapter/` | Mesh-LLM v3 plugin protocol adapter: manifest builder (`manifest.rs`), SimplePlugin wiring (`plugin.rs`), managed models, observation hooks, and RPC operations. | `src/mesh_adapter/mod.rs`, `src/mesh_adapter/manifest.rs`, `src/mesh_adapter/plugin.rs`, `src/mesh_adapter/ops.rs`, `src/mesh_adapter/args.rs`, `src/mesh_adapter/observation.rs` |
| `src/server/` | Axum HTTP server emulating OpenAI chat/completions/embeddings/models endpoints, SSE streaming (`streaming/{mod,sse,producer}.rs`), and inspector routes. | `src/server/mod.rs`, `src/server/routes.rs`, `src/server/streaming/mod.rs`, `src/server/non_streaming.rs`, `src/server/openai.rs` |
| `src/models/` | Programmable fake model responses, tool-call edge cases, and managed model lifecycle (`src/managed_models.rs`). | `src/models/mod.rs`, `src/models/tool_call_edge.rs`, `src/managed_models.rs` |
| `src/inspector/` | Bounded ring-buffer telemetry capturing HTTP requests, observations (`observation.rs`), exchanges, queries (`queries.rs`), and runtime events. | `src/inspector/mod.rs`, `src/inspector/observation.rs`, `src/inspector/queries.rs`, `src/inspector/types.rs` |
| `src/faults.rs`, `src/worker.rs`, `src/capabilities.rs`, `src/mem_probe.rs`, `src/env_probe.rs` | Supervision fault injection, worker lifecycle simulation, and host capability/memory/env probes. | `src/faults.rs`, `src/capabilities.rs`, `src/worker.rs` |
| `src/suite/` | Declarative TOML E2E suite parser, process supervisor, HTTP/MCP runner (`runner/{mod,actions,http}.rs`), and assertions (see `suites/`). | `src/suite/mod.rs`, `src/suite/spec.rs`, `src/suite/runner/mod.rs`, `src/suite/process.rs`, `src/suite/assert.rs` |
| `xtask/` | Pure-Rust task runner enforcing version sync & LoC (`release.rs`), budgets/coverage gates (`gates.rs`), live diff coverage (`coverage_live.rs`, `coverage_parse.rs`), formatting, clippy, and archive packaging. | `xtask/src/main.rs`, `xtask/src/release.rs`, `xtask/src/gates.rs`, `xtask/src/coverage_live.rs`, `xtask/src/coverage_parse.rs` |
| `tests/`, `suites/` | In-process Rust unit/protocol/security tests and live `mesh-llm` E2E TOML suites. | `tests/http_models.rs`, `suites/` |

## Invariants

1. **Zero `.unwrap()` in production:** `[workspace.lints.clippy]` enforces `unwrap_used`, `undocumented_unsafe_blocks`, `dbg_macro`, and `todo` under `-D warnings`.
2. **Manifest version sync:** `Cargo.toml` and `plugin.toml` stay strictly synchronized (`cargo xtask check-versions`).
3. **Bounded memory in inspector:** `src/inspector/` stores HTTP/exchange/observation history strictly in bounded `VecDeque` rings.
4. **Per-file LoC ceiling:** Every tracked `.rs` and `.sh` file stays at or below 2,000 lines (`cargo xtask check-loc`).
5. **Tracked workarounds only:** Every workaround comment cites an open `upstream:` or `tracking:` issue link (`nix-check-workarounds`).
