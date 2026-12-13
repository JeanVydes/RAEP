#!/usr/bin/env bash
# The one authoritative verification entry point. CI runs exactly this.
set -euo pipefail
cd "$(dirname "$0")/.."

# The spec checks need jsonschema and referencing, installed with uv:
#   uv venv .venv && uv pip install --python .venv/bin/python jsonschema referencing
PY=${PY:-.venv/bin/python}

echo "== fmt"
cargo fmt --all -- --check

echo "== lint policy and source review"
python3 scripts/check_sources.py

echo "== check (all features)"
cargo check --workspace --all-targets --all-features --locked

echo "== clippy"
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings

cargo clippy --workspace --all-targets --no-default-features --locked -- -D warnings

echo "== tests (all features, including conformance, process recovery and independent peers)"
cargo test --workspace --all-features --locked

echo "== compose an independent host with typed and dynamic contracts"
cargo run --locked -p raep-conformance --example host

echo "== public API documentation"
RUSTDOCFLAGS="${RUSTDOCFLAGS:-} -D warnings" cargo doc --workspace --no-deps --all-features --locked

echo "== doc tests"
cargo test --workspace --doc --all-features --locked

echo "== tests (no default features)"
cargo test --workspace --no-default-features --locked

echo "== MSRV"
cargo +1.89.0 check --workspace --all-features --locked

echo "== supply chain and unused dependencies"
cargo deny --locked check
cargo machete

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

echo "== all checks passed"
