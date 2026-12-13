# Contributing to RAEP

Read [AGENTS.md](AGENTS.md) and the [ownership map](architecture/ownership.md)
before modifying a boundary. Describe the interoperability problem, identify
the owner and show a counterexample the current contract cannot handle. Host
behavior normally needs an operation, not a new protocol frame.

The [RFC](rfc.md) defines behavior. Change the wire declaration once, not its
derived documentation or JSON Schema. Regenerate with:

```sh
cargo run --locked -p raep-types --example reference -- --write
```

Add independent positive and negative vectors and test the public boundary
under real negotiation, authority and resource limits. Include recovery and
failure evidence where effects are possible. Keep history in Git.

Install Rust stable with rustfmt and Clippy, the pinned MSRV toolchain used
by [verification](scripts/verify.sh), cargo-deny, cargo-machete, Python 3.11+
and uv. From the workspace root:

```sh
uv venv .venv
uv pip install --python .venv/bin/python jsonschema referencing
./scripts/verify.sh
```

When a source exceeds the review threshold split independent responsibilities
first. Only a cohesive unit can justify a path-specific maximum and reason in
`scripts/source_reviews.toml`. CI uses the same verifier; a skipped check or
a locally stale advisory database is not evidence of acceptance.
