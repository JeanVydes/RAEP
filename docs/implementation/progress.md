# Progress

## Checkpoint 1 - Audit, constitution, delivery, admission

- **Repository:** RAEP (`/home/jean/Projects/RAEP`).
- **Branch:** `refactor/raep-protocol-infrastructure`, based on `main`.
- **Base commit:** `462d687c65903face0507422eddbdce8c58a92ec`.
- **Subagents:** one `explorer` (read-only Norte Code mechanism study,
  session `07780734-46d8-4831-9eec-628c9acd117e`); implementation kept in the
  orchestrator to hold one architectural contract.

### Workstreams completed

- A (wire contracts): identity domains, capabilities, descriptors, execution,
  steering, usage, history, presentation.
- B (admission/authorization): admission pipeline, request fingerprints,
  attachment takeover, auth boundary, security tests.
- C (delivery/persistence): fallible sequencing, contiguous replay,
  per-consumer ack, journal/ownership ports, memory adapters.
- D (runtime abstraction): inference execution removed from the protocol path,
  capability ports added.
- E (transport/client): HTTP split, per-session locks, bounded SSE decoder,
  `raep-client`.
- G (verification): dependency checker with self-test, Rust spec validation,
  conformance scenarios.

### Architectural decisions

ADR 0001-0025 (`architecture/decisions/`).

### RFC changes

The RFC document itself has not been rewritten yet; the divergence matrix
records the normative changes that the profiles introduce. Wire types and
registry names changed additively.

### Wire compatibility impact

- Additive: new identifier domains, new profile payload types.
- `raep-types::Capability` moved from a tuple wrapper to a declaration struct
  (internal Rust API; the wire name is unchanged as a string).

### Removed obsolete mechanisms

- `raep_application::ExecutionCoordinator`, `ExecutionReport`,
  `ExecutionError`.
- `raep_ports::{ModelProvider, ModelStream, ModelEvent, ModelRequest,
  ToolExecutorPort, ToolRequest, ToolResult}`.
- `raep_core::IdempotencyCache` (replaced by `IdempotencyRegistry`).
- The connection-scoped `ProtocolServer` with the global `Arc<Mutex<_>>`.

### Checkpoint 2 - runtime composition, extension admission, MSRV evidence

- Added `raep-server::runtime::RuntimeCapabilities` (optional capabilities,
  explicit unsupported outcome) with an integration test.
- Added relationship/grant primitives and an extension-admission scenario.
- MSRV: declared `rust-version` corrected from the untruthful `1.82` to the
  verified `1.89` (locked `uuid` 1.29 requires it); `cargo +1.89.0 check`
  passes. A borrow pattern in `IdempotencyRegistry` that only newer compilers
  accepted was rewritten to be valid on both.
- Environment note: `/tmp` is a full 7.7 GiB tmpfs shared with other projects,
  so builds run with `TMPDIR=~/.cache/raep-tmp`; `cargo clean` was run on
  request.

### Verification

- `cargo fmt --all -- --check`: pass.
- `cargo check --workspace --all-features --locked`: pass.
- `cargo clippy --workspace --all-targets --all-features --locked -- -D warnings`:
  pass.
- `cargo test --workspace --all-features --locked`: pass (35 test targets).
- `python3 scripts/check_dependencies.py --self-test`: pass.
- `validate.py` with uv-installed `jsonschema`/`referencing`: pass.
- MSRV 1.82: not verified (toolchain not installed in this environment).

### Performance

A criterion suite now measures sequencing, publication, replay, admission and
client delivery on this machine, with the environment recorded in
[`benchmarks.md`](benchmarks.md). There is no comparable baseline run on
`main` (the old primitives had no benchmark suite), so no improvement is
claimed. The global-lock removal is an architectural claim (one lock per
session, no lock across awaits), evidenced by
`sessions_do_not_share_a_lock`.

### Independent implementation limitations

Only the Rust reference implementation exists in this repository; the RFC's
stability criterion (two independent servers and clients) is not met and is
not claimed.

### Norte Code / Norte

Both repositories were inspected read-only. No file, branch, dependency or
commit was changed in either.
