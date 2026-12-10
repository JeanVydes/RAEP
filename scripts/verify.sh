#!/usr/bin/env bash
# The one authoritative verification entry point. CI runs exactly this.
set -euo pipefail
cd "$(dirname "$0")/.."

# The spec checks need jsonschema and referencing, installed with uv:
#   uv venv .venv && uv pip install --python .venv/bin/python jsonschema referencing
PY=${PY:-.venv/bin/python}

echo "== fmt"
cargo fmt --all -- --check

echo "== check (all features)"
cargo check --workspace --all-features --locked

echo "== clippy"
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings

echo "== tests (all features)"
cargo test --workspace --all-features --locked

echo "== doc tests"
cargo test --workspace --doc --all-features --locked

echo "== tests (no default features)"
cargo test --workspace --no-default-features --locked

echo "== MSRV"
if rustup toolchain list 2>/dev/null | grep -q '^1.89.0'; then
  cargo +1.89.0 check --workspace --all-features --locked
elif [ "${RAEP_ALLOW_SKIPPED_MSRV:-0}" = "1" ]; then
  echo "WAIVED: MSRV toolchain 1.89.0 is not installed (RAEP_ALLOW_SKIPPED_MSRV=1)"
  MSRV_WAIVED=1
else
  echo "FAILED: MSRV toolchain 1.89.0 is not installed (rust-version = 1.89)"
  echo "Install it with: rustup toolchain install 1.89.0"
  echo "Set RAEP_ALLOW_SKIPPED_MSRV=1 only to run the rest locally; CI never waives it."
  exit 1
fi

echo "== dependency graph"
python3 scripts/check_dependencies.py --self-test

echo "== spec: schemas and vectors"
"$PY" validate.py

echo "== spec: generated frame index is fresh"
"$PY" scripts/generate_frame_index.py --check

echo "== spec: registries agree"
"$PY" scripts/registry_check.py

echo "== spec: links"
"$PY" scripts/check_links.py

echo "== done"
if [ "${MSRV_WAIVED:-0}" = "1" ]; then
  echo "== all runnable checks passed; MSRV was WAIVED, not verified"
else
  echo "== all checks passed"
fi
