# mesh-dev-plugin tasks

default:
    @just --list

# Verify Cargo.toml and plugin.toml versions match
check-version:
    cargo xtask check-versions

# Run preflight checks (versions, LoC, fmt, link checks)
preflight:
    cargo xtask preflight

# Run formatting, clippy, version check, LoC check, and full test suite
check: preflight
    cargo xtask test-rust

# Run full test suite
test:
    cargo test --locked -- --test-threads 1

# Build release binary and package mesh-dev archive matching mesh-llm install contract
archive target="":
    cargo xtask archive {{target}}

# Run all declarative TOML E2E suites against a real mesh-llm binary
e2e-suites mesh_llm="mesh-llm":
    cargo xtask e2e-suites "{{mesh_llm}}"

# Run GPU handoff + layerstream extra_plugins suites (for GPU hosts / HF jobs)
gpu-suite-hf mesh_llm="mesh-llm":
    cargo xtask gpu-suite-hf "{{mesh_llm}}"
