#!/usr/bin/env bash
# GPU handoff & alternation suite runner (ported from hf-handoff.sh).
# Runs mesh-dev's layerstream extra_plugins suite, alternation/fault suite, and
# exclusive_gpu suites 06-09 when MESH_DEV_NATIVE_GGUF / MESH_DEV_LAYERSTREAM_GGUF are set.
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
MESH_LLM_BIN="${MESH_LLM_BIN:-mesh-llm}"
MESH_DEV_BIN="${MESH_DEV_BIN:-${ROOT}/target/release/mesh-dev}"
export MESH_DEV_NATIVE_LONG_TOKENS="${MESH_DEV_NATIVE_LONG_TOKENS:-900}"

if ! command -v "${MESH_LLM_BIN}" >/dev/null 2>&1 && [[ ! -x "${MESH_LLM_BIN}" ]]; then
    echo "error: mesh-llm binary not found (${MESH_LLM_BIN}); set MESH_LLM_BIN" >&2
    exit 1
fi

if [[ ! -x "${MESH_DEV_BIN}" ]]; then
    echo "building release mesh-dev..."
    cargo build --locked --release --manifest-path "${ROOT}/Cargo.toml"
fi

if command -v nvidia-smi >/dev/null 2>&1; then
    echo "=== GPU inventory ==="
    nvidia-smi --query-gpu=name,memory.total,memory.free --format=csv,noheader
else
    echo "=== No NVIDIA GPU detected; GPU-only steps/suites will SKIP ==="
fi

SUITES=(
    "${ROOT}/suites/06-exclusive-gpu-handoff.toml"
    "${ROOT}/suites/07-exclusive-gpu-opt-out.toml"
    "${ROOT}/suites/08-exclusive-gpu-edges.toml"
    "${ROOT}/suites/09-exclusive-gpu-no-native.toml"
    "${ROOT}/suites/11-layerstream-handoff.toml"
    "${ROOT}/suites/12-alternation-and-faults.toml"
)

exec "${MESH_DEV_BIN}" test-suite "${SUITES[@]}" --mesh-llm "${MESH_LLM_BIN}" "$@"
