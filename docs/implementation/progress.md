# Progress

Status on 2026-12-12, branch `fix/raep-production-composition`. The published
checkpoint is `cfcf32a checkpoint: complete host-owned jobs and profile
contracts`; it is not merged into `main` (`22b9035`). The current worktree
contains the final verified candidate changes for review and PR.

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
- Final candidate benchmarks are recorded in
  `docs/implementation/benchmarks.md`, with source revision, host, toolchain,
  sample settings and 95% confidence intervals for mixed session rates,
  multiple observers, recovery, live wakeup and WebSocket submit/observe/ACK.
- `scripts/verify.sh` passes end to end: formatting, all-feature check and
  Clippy, complete all-feature tests and doctests, no-default-feature tests,
  MSRV 1.89, dependency graph, schemas, vectors, generated frame index,
  operation registry and Markdown links. This includes 18 carrier black-box
  tests, 3 real process-restart tests, 2 independent interoperability tests,
  and the corrected optional-profile and client/server-frame assertions.
- GitHub Actions `verify` passes for both the `push` and `pull_request` runs on
  commit `3584261`. The workflow resolves the Rust setup action and installs
  the declared MSRV before invoking the same verification script.
- `git diff --check` passes. The benchmark report retains the measured source
  revision (`cfcf32a`); the post-measurement changes are Clippy-compatible
  refactoring and test expectation/documentation updates, not benchmark logic.

## Gates still open

- Independent PR review on PR #1 remains pending.
- Keep the PR unmerged until review is complete.

## Implementation boundary

RAEP owns protocol contracts and observable guarantees. Hosts own persistence,
agent execution, job scheduling, policies and deployment infrastructure. This
work adds no storage backend, scheduler or Norte Code implementation.
