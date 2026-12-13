# Progress

Status on 2026-12-12, branch `fix/raep-production-composition`. The published
checkpoint is `1af014e checkpoint: consolidate backend-neutral RAEP protocol
ports`; it is not merged into `main` (`22b9035`). The current worktree is the
candidate for the final verification and PR.

## Published consolidation

- Persistence is described through backend-neutral ports and observable
  atomicity, fencing, replay, retention and reconciliation guarantees. There
  is no public storage backend in the workspace; `raep-memory` is the reference
  implementation and the durable process fixture is private to conformance.
- Registered immediate operations bind descriptors to installed host handlers.
  Steering has stable-key correlation and milestone outcomes. Client
  correlation retains a request until its terminal response.
- The independent Rust/Python WebSocket interoperability matrix and real
  process-restart recovery tests are retained.

## Work since the published checkpoint

- Finished the optional Jobs command path through host-owned `JobControl`:
  bounded `JOB_GET`/`JOB_LIST`, stable-key `CANCEL_JOB`, terminal
  `JOB_FINISHED` correlation and explicit host claim before advertising
  `jobs`. RAEP does not schedule work or manage host processes.
- Removed duplicate job lifecycle models from `raep-domain`,
  `raep-application` and `raep-memory`; job state belongs to the host runtime
  port. Session and turn protocol state remain because they enforce protocol
  lifecycle invariants.
- Added exact stable-key recovery for idempotent runtime calls after an
  indeterminate durable reservation. Ordinary admission still refuses
  ambiguous retries.
- Implemented Core credential refresh for WebSocket and the SSE command
  endpoint. Refresh tasks are bounded, tokens are redacted, responses are
  correlated, and a refreshed identity is checked against current attachment
  generation and observation authority. WebSocket expiry announcements begin
  at most 60 seconds before expiry; authorization is rechecked every 15 seconds
  with a five-second timeout (20-second maximum detection window, plus a frame
  already handed to transport).
- Reconciled standard optional commands with their capability gates. A
  recognized request whose profile is absent returns `CAPABILITY_REQUIRED`;
  it is not misreported as an unknown frame. The registry gate lists the 23
  RFC errors absent from this host as optional-profile outcomes and the 29
  optional scopes not implemented by its HTTP authorization layer. Unclassified
  missing errors and optional commands without a capability mapping fail the
  gate.
- Added RFC entries for carrier errors already returned by the implementation,
  including oversized payloads, missing attachment authority, stale history
  cursors, stale presentation revisions and outcomes outside retention.

## Gates passed on the current worktree

- `python3 scripts/registry_check.py`: 73 Rust frame types align with the RFC
  catalog; 2 transport capabilities are unconditional, 6 capabilities are
  conditional on runtime support/registration, and 27 profiles are explicitly
  unsupported by this server.
- `python3 scripts/check_dependencies.py --self-test` passes (206 workspace
  crates). `.venv/bin/python validate.py` passes all 25 frame vectors and 4
  scenarios. The generated frame index is current.
- Focused HTTP tests pass, including WebSocket `AUTH_EXPIRING`/`AUTH_REFRESH`
  exchange and the SSE refresh endpoint without token echo.
- The carrier black-box suite passes 18 tests, including cancellation and
  unrelated commands during a pending runtime operation, thousands of replay
  events, expiry, revocation and admission ordering.
- The independent Rust/Python WebSocket interoperability suite passes both
  directions (2 tests).
- The durable process-restart suite passes all 3 tests, including process
  termination after runtime acceptance and recovery in a new OS process. The
  process-launching tests run serially to avoid contention between child
  servers; their crash/restart assertions are unchanged.

## Gates still open

- Run `scripts/verify.sh` on this final candidate: all-feature check, Clippy,
  complete tests and doctests, no-default-feature tests, MSRV 1.89, dependency
  graph, schemas, vectors, frame index, registries and links.
- Repeat the journal/observer and production WebSocket benchmarks without
  competing builds, record exact revision/toolchain/host/sample settings and
  update `docs/implementation/benchmarks.md`.
- Review the complete diff and publish the verified candidate branch, then
  open a PR targeting `main`. Do not merge it.

## Implementation boundary

RAEP owns protocol contracts and observable guarantees. Hosts own persistence,
agent execution, job scheduling, policies and deployment infrastructure. This
work adds no storage backend, scheduler or Norte Code implementation.
