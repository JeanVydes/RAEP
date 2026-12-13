# Progress

Status on 2026-12-12, branch `fix/raep-production-composition`. The published
base for this checkpoint is `f91d77d`; the candidate is not merged into
`main`.

## Consolidation in this checkpoint

- Replaced separately mutable journal, idempotency, ownership, and session
  persistence interfaces with the backend-neutral `DurableSessionJournal`
  port. Atomic admission, event publication plus settlement, and fencing are
  explicit in its observable contract. Implementations receive shared
  references, so independent session I/O is not serialized by a server-owned
  storage mutex.
- Removed `raep-sqlite` and all production SQL, migration, and schema
  infrastructure. `raep-memory` remains the reference implementation. The
  process-crash recovery fixture is private to conformance tests.
- Added reusable storage conformance checks for reservation, replay, fencing,
  recovery, reconciliation, and bounded retention. The restart suite kills a
  child process after runtime acceptance and verifies recovery in a new
  process.
- Put stable operation identity and fingerprint handling in the runtime
  execution contract. Added registered immediate operations with bounded
  descriptors, host invocation, authorization, idempotent admission, and
  output-schema validation.
- Added keyed steering with atomic event and operation-result settlement.
  Capability claims are derived from installed ports and registered handlers.
- Added client response correlation that retains request identity across
  related events until the terminal response.
- Added a separately implemented Python WebSocket peer and a Rust/Python
  client-server interoperability matrix. This is in-repository independent
  code; an externally supplied interoperability report remains pending.

## Evidence already available

- `cargo fmt --all -- --check` passed, and targeted tests passed across
  `raep-client`, `raep-conformance`, `raep-http`, and `raep-server` with
  `--locked --offline`. This includes the 26 client tests, 18 carrier
  black-box tests, 3 real process-restart cases, 2 independent peer tests, and
  9 runtime execution tests.
- Storage conformance, runtime execution, and real process restart tests passed
  on the local tree; process restart covered three crash/recovery cases.
- The independent Rust/Python WebSocket matrix passed both directions.
- `raep-client` passed 26 unit and integration tests after the correlation fix.
- The production WebSocket submit/observe/ack benchmark completed once at a
  median of 44.4 ms. It ran during competing builds and must be repeated in a
  quiet environment before it is treated as a comparison result.
- The reference journal benchmark completed, but competing processes made its
  estimates noisy. The current run is not accepted as final evidence.

## Gates still open

- Run `scripts/verify.sh` after the final edits: formatting, all-feature
  compilation, Clippy, full tests, doc tests, no-default-feature tests, MSRV,
  dependency graph, schemas, vectors, generated frame index, registries, and
  links have not all passed together on this candidate.
- Reconcile RFC operations, error codes, authorization scopes, schemas,
  handlers, and advertised capabilities. The current registry audit reports 31
  error codes without production paths and 37 authorization scopes without
  HTTP handlers; these need a line-by-line disposition.
- Finish the optional job profile through `JobControl` and advertise it only
  after all claimed operations have executable handlers. Optional profile
  absence is allowed when the handshake accurately omits the capability.
- Repeat backend-neutral and production WebSocket benchmarks without
  competing builds, and update the report with the exact source revision,
  toolchain, host, samples, and intervals.
- Obtain independent interoperability review and close remaining profile and
  conformance requirements. Only then open the PR to `main`; do not merge it.

## Explicit boundary

RAEP owns protocol contracts and observable guarantees. Hosts own storage,
agent execution, job scheduling, policies, and deployment infrastructure. No
production storage adapter or Norte Code implementation is part of this work.
