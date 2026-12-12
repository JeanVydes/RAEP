# Progress

Status as of 2026-12-12 on `fix/raep-production-composition`. The candidate is
not complete and is not merged into `main`.

## Checkpoints

- `22b9035` is the current `origin/main` base.
- `8165fcd` is the last checkpoint already on the remote feature branch.
- `69c5836` adds client delivery recovery and `063a2c9` adds the SQLite
  journal/ownership adapter; these are local commits on this branch.
- The current production-composition, persistence, carrier, recovery, tests and
  documentation changes are an uncommitted checkpoint candidate. The complete
  local verification gate has passed; the candidate still needs external audit.

## Integrated production path

- HTTP commands, WebSocket commands and SSE delivery use the same
  `ProtocolServer` session, admission, runtime and journal path. No command
  carrier reports false success without reaching dispatch.
- Runtime executions are identified by execution/turn/principal, observed via
  per-subscriber cursors, and supervised with bounded concurrency. Retryable
  observation failures remain in the pending index; reconciliation can resume
  on reconnect, later session open or process restart.
- `DurableJournalAdapter` composes the production server with SQLite journal,
  ownership/fencing and durable idempotency. Schema v4 persists the accepted
  execution principal and pending identity. Terminal observations clear the
  durable pending index in the same append transaction.
- The process-restart conformance case launches distinct operating-system
  processes, reopens the same database, restores the cancel mapping, replays,
  reconciles the terminal outcome, retries the exact command and acknowledges
  it.
- WebSocket commands use a bounded `JoinSet` (16 general commands, 4 reserved
  cancellations), with bounded event batches and pending output. Replay of
  5,000 events is exercised with delayed reads. Credential expiry and
  authorization revocation discard pending replay and close the WebSocket with
  distinct close codes. SSE has matching expiry/revocation coverage.
- SSE and WebSocket check current attachment generations and reauthorize
  pending delivery. Policy revocation is detected within 20 seconds while the
  carrier task is scheduled (15-second interval plus a 5-second policy timeout).
  Credential expiry is checked at its deadline and after a pending authorization
  call before more data is sent.

## Evidence collected in this continuation

- `scripts/verify.sh` passed on the current candidate. It includes formatting,
  all-feature check and Clippy, all-feature tests, doc tests, no-default-feature
  tests, Rust 1.89 MSRV check, dependency graph, schemas and vectors, generated
  frame index, registry consistency and links.
- The WebSocket/SSE black-box suite passed 18/18. It covers bounded command
  supervision and cancellation, out-of-order authorization with canonical
  admission ordering, 5,000-event replay, credential expiry and revocation
  during pending replay, and durable restart reconciliation.
- The separate operating-system process restart suite passed 2/2. It reopens
  the same SQLite database, reconnects, replays, reconciles a terminal result,
  retries the exact operation and acknowledges it.
- Replay and delivery passed 17/17; server acceptance passed 7/7; protocol
  passed 17/17; HTTP production composition passed 3/3. SQLite idempotency
  passed 2/2 and durable journal restart passed 5/5.
- The generated frame index was refreshed. `registry_check.py` passes with
  disclosed gaps: one RFC frame lacks a typed Rust payload, 32 RFC error codes
  have no production path, and 38 RFC scopes are not named by the HTTP layer.
- The new Criterion workload exercises 5,000-event durable replay at 1/4/16
  observers, mixed 4-append loads across 1/8/32 sessions and 1/4/16 observers,
  direct JSON encode/decode, and live durable publication with armed
  `SessionHandle` observers. Raw estimates are in ignored `target/criterion/`;
  hardware, timing ranges and interpretation are in
  [`benchmarks.md`](benchmarks.md). No comparison with `main` is claimed.

## Remaining acceptance work (open)

- The complete standard-profile handler surface is not implemented. In
  particular, federation, realtime/multimodal, portability, scheduling,
  approvals, artifacts, relationships, management and several history,
  presentation and descriptor operations still need production handlers or a
  precise RFC disposition. `HISTORY_GET`, `JOB_GET`, `JOB_LIST` and `CANCEL_JOB`
  are now explicitly rejected by canonical command dispatch until handlers
  exist; typed history retrieval is available through the HTTP resource.
- A crash after `ExecutionControl::submit` accepts work but before
  `USER_INPUT_ACCEPTED` is durably appended is not yet reconciled. The current
  runtime port has no protocol idempotency key or lookup-by-operation contract,
  so the durable row can only become indeterminate if that exact window is
  hit. The process-restart test currently kills the server after acceptance
  was journaled; it does not cover this earlier crash point.
- Observation task capacity or observer failure publishes
  `OBSERVATION_UNAVAILABLE` and retains pending work. Recovery retries on a
  later session open/reconnect or process restart; an autonomous retry loop and
  capacity-wait strategy are still absent.
- The full RFC profile split and normative reconciliation are incomplete.
- Independent interoperability evidence from two separately implemented
  servers and two separately implemented clients is still missing.
- Adversarial/fault-injection coverage beyond the current black-box, restart,
  authorization and concurrency cases is incomplete, especially the
  pre-acceptance-journal crash window, lease expiry/takeover and storage stalls.
- A comparable pre-change benchmark on `main` is unavailable for the new durable
  workload. No performance-improvement claim may be made from these runs.
- Norte Code remains a read-only study; no integration or migration was
  performed.

Do not merge this candidate while any acceptance item above remains open. Push
verified, reviewable checkpoints to the feature branch for external audit.
