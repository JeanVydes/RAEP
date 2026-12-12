# Progress

Status as of 2026-12-12 on `fix/raep-production-composition`. The feature
candidate is not complete and is not merged into `main`.

## Checkpoints

- `22b9035` is the current `origin/main` base.
- `59841c1` is the last checkpoint on the remote feature branch.
- Changes described below are local and not yet pushed; no candidate commit
  has been created.

## Persistence boundary correction

- Removed the former public storage backend, its dependency edges,
  implementation, tests, schema, migrations, adapter documentation and ADR.
- Replaced the independently mutable journal, idempotency, atomic submission
  and ownership ports with one `raep_ports::DurableSessionJournal` contract.
  Its `&self` methods make backend concurrency the host's responsibility;
  fencing and cross-record atomicity are explicit.
- Installed the host-supplied port directly into `ProtocolServer`; removed
  `DurableJournalAdapter` and its global async mutexes. Per-session publication
  order remains in the server, while storage backends can execute unrelated
  session I/O concurrently.
- Moved stable operation-key and fingerprint handling to the runtime contract.
  Prepared input is stored before execution. Accepted event, operation outcome
  and pending-execution index update commit through one port call.
- Added terminal outcome retention to the port contract. Expired terminal
  outcomes may be removed during admission; in-flight and indeterminate
  operations cannot be evicted.
- Changed the domain `SessionStore::commit` receiver to `&self`; the reference
  memory store uses interior synchronization and still commits the aggregate
  and its events together.
- Added the public, backend-neutral
  `raep_conformance::storage::run_storage_conformance` suite. It checks
  observable reservation, replay, fencing, reconciliation, bounded recovery
  and retirement behavior.
- The actual OS-process crash test uses a minimal file-backed fixture private
  to `raep-conformance` tests. It is not a published backend or API.

## Verified in this continuation

- `cargo check -p raep-server -p raep-memory --lib --offline` passed after the
  direct-port server refactor.
- `cargo check -p raep-conformance --tests --offline` passed with the private
  recovery fixture.
- `cargo test -p raep-conformance --test durable_process_restart --offline`
  passed 3/3, including forced process exit after runtime acceptance and
  before the accepted event was journaled.
- `cargo test -p raep-conformance --test black_box
  durable_restart_replays_and_reconciles_a_pending_terminal_observation
  --offline` passed the integrated carrier restart path.
- `cargo test -p raep-conformance --test storage_conformance --offline`
  passed against `raep-memory`.
- `cargo check --workspace --all-targets --offline` passed before the latest
  retention API edits. It must be rerun as part of final verification.
- The complete authoritative `scripts/verify.sh` has not been rerun on this
  refactor. The revised Criterion workload has not yet been measured.

## Remaining acceptance work

- Rerun the complete `scripts/verify.sh` after the final port and documentation
  changes, including dependency graph and registry checks.
- Run the new backend-neutral journal benchmark and record its actual estimates,
  hardware and toolchain. The reference workload measures port and protocol
  overhead; each host must separately measure its chosen backend.
- Complete the standard-profile handler surface and reconcile every RFC
  operation, error code, scope, schema and profile with observed behavior.
- Obtain interoperability evidence from independently implemented servers
  and clients. The present conformance suite is reusable but does not itself
  provide an independent implementation.
- Expand fault injection for ambiguous port commits, lease expiry/takeover,
  retention expiry, observation panic/restart and slow storage.
- Push a coherent verified checkpoint for external audit after these local
  changes pass the authoritative gate. Do not merge an incomplete candidate.
