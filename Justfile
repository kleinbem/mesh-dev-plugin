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
    #!/usr/bin/env bash
    set -euo pipefail
    if [ -n "{{target}}" ]; then
        cargo xtask archive "{{target}}"
    else
        cargo xtask archive
    fi

# Run all declarative TOML E2E suites against a real mesh-llm binary
e2e-suites mesh_llm="mesh-llm":
    cargo run --locked -- test-suite suites/01-core-inference-and-inspector.toml suites/02-plugin-contract-full.toml suites/03-request-transform.toml suites/04-startup-grace-and-backpressure.toml suites/05-security-boundaries.toml suites/06-exclusive-gpu-handoff.toml suites/07-exclusive-gpu-opt-out.toml suites/08-exclusive-gpu-edges.toml suites/09-exclusive-gpu-no-native.toml suites/10-model-assets.toml suites/12-alternation-and-faults.toml suites/13-multinode-private-mesh.toml --mesh-llm "{{mesh_llm}}"

# Run GPU handoff + layerstream extra_plugins suites (for GPU hosts / HF jobs)
gpu-suite-hf mesh_llm="mesh-llm":
    MESH_LLM_BIN="{{mesh_llm}}" ./scripts/gpu-suite-hf.sh
