# mesh-dev-plugin

Zero-GPU developer and test plugin for [Mesh-LLM](https://github.com/Mesh-LLM/mesh-llm) v3: programmable fake OpenAI models, supervision fault injection, live observation/exchange inspector, full v3 contract coverage, and declarative TOML E2E suites.

## Layout

| Path | What lives here |
|---|---|
| `src/` | `mesh-dev` library and CLI (`cli`, `mesh_adapter`, `server/`, `models/`, `faults`, `inspector`, `capabilities`, `mem_probe`, `env_probe`, `suite`). |
| `suites/` | Declarative TOML E2E suites (`01`–`09`) run via `mesh-dev test-suite` against a real `mesh-llm` binary. |
| `tests/` | In-process Rust unit, HTTP, protocol, lifecycle, security, and `plugin!` macro DSL tests. |
| `docs/` | `CAPABILITY_AUDIT.md` — full `mesh-llm` capability matrix and confirmed upstream bugs/gaps. |
| `xtask/` | Zero-dependency pure-Rust task runner (`cargo xtask ...`). |
| `flake.nix` | Nix devShell (`default`) pinning Rust, `cargo-audit`, `cargo-deny`, `just`, and `protobuf`. |

## Conventions & Floors

- **Newest-only stack:** Rust Edition 2024 (`rust-version = "1.99"`).
- **Rust safety & lints:** Enforced via `[workspace.lints.clippy]` (`unwrap_used`, `undocumented_unsafe_blocks`, `dbg_macro`, `todo`) with `-D warnings` — no `.unwrap()` in production code (`clippy.toml` allows it in tests) and every `unsafe` block requires a `// SAFETY:` comment.
- **Synced version manifests:** `Cargo.toml` and `plugin.toml` must match (`cargo xtask check-versions` / `cargo xtask bump X.Y.Z`).
- **Workarounds need links:** Every workaround comment must include an open `upstream: Owner/repo#123` or `tracking: Owner/repo#123` link (`nix-check-workarounds .`). Never use closing keywords (`fix:`, `closes:`) before external repo links.
- **Max 2,000 LoC per source file:** Keep every tracked source file (`.rs`, `.sh`) at or below 2,000 lines (`cargo xtask check-loc`, enforced in CI). Split larger modules into submodules before adding new code.
- **Local builds:** Keep `CARGO_TARGET_DIR` under `~/.cache/` (never `/tmp`), run heavy builds at idle priority (`chrt --idle 0 ionice -c3 ... -j 4`), and commit in a dedicated jj workspace (`just jj::ws-new mesh-dev-plugin <name>`).
- **Upstream Bug / PR Gate (`Mesh-LLM/mesh-llm`):** Before opening an upstream issue/PR or adding an `XFAIL` in `suites/`: (1) reproduce the failure **live** against a current `mesh-llm` binary in a clean env (with ambient `HF_*`, `MESH_LLM_*`, and proxy vars stripped), and (2) check process-wide startup (`mesh/crates/mesh-llm/src/main.rs` and `mesh-llm-host-runtime`), not only `plugin/runtime.rs`, to confirm `mesh-llm` does not already handle it. Flip `XFAIL` steps back to hard assertions once verified fixed live.

## Common Commands

- `cargo xtask preflight` — version sync, LoC check, Rust/Nix formatting, and workaround link check (runs `nix-check-workarounds` when on `PATH`; prints a note and continues when absent).
- `cargo xtask test-rust` — workspace `clippy -D warnings` + unit/protocol/lifecycle/security tests at idle priority.
- `cargo xtask archive [target]` — build release binary + `plugin-manifest.json` + `.tar.gz` + `.sha256`.
- `just check` / `just e2e-suites /path/to/mesh-llm` — thin wrappers over `cargo xtask` and `test-suite`.
