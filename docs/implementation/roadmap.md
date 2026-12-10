# Roadmap

Workstreams of the protocol-generalization initiative, in dependency order.
Status detail is in [`progress.md`](progress.md).

## P0 - Audit and baseline (done)

- Divergence matrix: [`divergence-matrix.md`](divergence-matrix.md).
- Baseline verification on `main` at `462d687`: fmt, check, clippy, tests all
  passed before any change.

## P1 - Constitution and normative decisions (done)

- `AGENTS.md`, `ARCHITECTURE.md`, `architecture/*.md`.
- ADRs 0001-0025 in `architecture/decisions/`.

## P2 - RFC and wire foundation (in progress)

- Done: identity domains, capability registry, extension namespace validation,
  descriptor model, execution lifecycle/activity, steering milestones, usage
  observation, history item-pagination profile, presentation profile.
- Remaining: rewrite the RFC sections that still describe agent-as-provider+
  model and hierarchy policy as core; move remaining optional behavior into the
  profile registry tables; renegotiate the wire version decision once the
  profile split is complete.

## P3 - Delivery core (done)

- Fallible sequencing with durable high-water resume.
- Contiguous replay with explicit truncation/future-cursor outcomes.
- Per-consumer acknowledgement.
- Durable journal and ownership ports.

## P4 - Admission and authorization (done for the reference path)

- Canonical admission, principal-bound idempotency with fingerprints,
  conflict detection, atomic concurrent duplicates.
- Attachment reservation/takeover.
- Authentication and authorization boundary.
- Remaining: durable idempotency adapter, full scope catalogue enforcement.

## P5 - Runtime capability boundary (done)

- Removed `ExecutionCoordinator` and inference/tool ports from the protocol
  path.
- Added small capability contracts; reference runtime in conformance.

## P6 - Server infrastructure (done for the reference path)

- `ProtocolServer` composes admission, attachments, delivery, draining,
  per-session state without a global lock.
- Remaining: wire all RFC command handlers onto the runtime capabilities.

## P7 - Transport (partial)

- Done: incremental bounded SSE decoder, shared carrier state, auth module,
  per-session locks, router split.
- Remaining: full HTTP resource catalogue, WebSocket close-code matrix,
  browser ticket flow.

## P8 - Client (done for the foundation)

- Handshake, correlation, delivery tracking, deduplication, generation.
- Remaining: high-level profile operations and reconnect policy helpers.

## P9 - Standard profiles (partial)

- Done: history pagination, presentation, descriptors, steering, usage,
  execution, capabilities.
- Remaining: relationship/delegation primitives, artifact transfer sessions,
  configuration revision semantics on the wire, model catalogue.

## P10 - Extensibility (partial)

- Done: descriptors, namespace validation, admission of extension operations.
- Remaining: discovery response payloads and an end-to-end extension scenario.

## P11 - Presentation (done for the data model)

- Vocabulary, bounds, validation, fallback. Remaining: event payloads.

## P12 - Reference runtime and conformance (done for the current scope)

- Deterministic reference runtime; executable scenarios; Rust spec validation.

## P13 - Reliability and performance (partial)

- Correctness under bounds is tested.
- Benchmarks are not yet recorded (see `progress.md`); no performance claim is
  made without them.

## P14 - Documentation and integration readiness (done for this pass)

- Integration study: [`nortecode-integration.md`](nortecode-integration.md).
- `docs/` guide pages are being reconciled with the RFC.
