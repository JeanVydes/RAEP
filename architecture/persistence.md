# Persistence contracts

**Authoritative owner:** each host that implements the RAEP ports.

RAEP specifies observable persistence guarantees. It does not provide a
production storage backend or prescribe where a host stores its data.

## Port boundaries

| State | Port | Atomic boundary |
| --- | --- | --- |
| Domain session aggregate and domain events | `raep_ports::SessionStore` | Aggregate and events commit together. |
| Protocol replay, operation outcome, pending-work indexes and ownership fence | `raep_ports::DurableSessionJournal` | The related records described below change in one mutation. |
| Jobs, artifacts and other host-owned resources | Their specific RAEP ports | Defined by each port's observable contract. |

`SessionStore` and `DurableSessionJournal` represent different aggregates.
Hosts may implement them over shared infrastructure, but the port APIs do not
pretend that a domain-session commit and a protocol event commit share a
transaction.

## Durable session journal guarantees

- One operation reservation stores its stable identity, fingerprint, retention
  deadline and either a command intent or a bounded submission input before
  the runtime call.
- The runtime receives the `OperationKey` and `Fingerprint`; exact retries
  return the original execution identity without repeating the effect.
- One operation-event commit stores the replayable outcome and appends the
  event at its contiguous sequence. `USER_INPUT_ACCEPTED` also retires the
  prepared input and adds the pending execution in that same mutation.
- Every event append advances the session high-water mark and updates pending
  execution state atomically.
- Every mutation validates the current fencing token in the same atomic
  operation as its state change.
- Recovery returns a bounded replay tail, durable high-water mark, outstanding
  executions and prepared submissions. Subsequent `pending_work` reads return
  both outstanding-work lists from one consistent bounded snapshot. Recovery marks unfinished work
  indeterminate without making it safe to repeat automatically.
- Terminal outcomes remain replayable for the caller-specified retention
  interval. In-flight and indeterminate work cannot be evicted to free
  capacity. Expired terminal outcomes may be removed during admission.
- Retained event order is contiguous within the retained window; the
  high-water mark survives event eviction. A backend reports corruption,
  capacity and storage errors instead of treating them as empty history.
- Hosts may perform unrelated session operations concurrently. The port uses
  `&self` and does not require a process-wide mutex around I/O. Each backend
  provides its own per-resource serialization and cross-process fencing.

## Synchronization and ownership

Port implementations own synchronization. The server keeps publication order
per session and carries the current fencing token into each mutation. A host
backend must atomically compare that token with ownership state when it writes;
checking ownership in a separate call is insufficient.

Controller authority (who may operate a session) remains separate from
storage ownership (which process may persist it). A stale process may not
publish after a replacement owner obtains a higher fence.

## Reference and test implementations

`raep-memory` is a volatile reference implementation for tests and local
development. It must not be advertised as process-durable storage.

The OS-process crash/restart tests use a small file-backed fixture private to
`raep-conformance` tests. It is not a public crate or storage API. External
hosts can run the reusable, backend-neutral checks in
`raep_conformance::storage::run_storage_conformance`; the suite asserts
observable behavior and does not inspect SQL or file formats.

## Failure semantics

| Failure | Required behavior |
| --- | --- |
| Atomic commit fails | No partial related state; return a storage failure. |
| Read or recovery fails | Return a storage failure, never an empty success. |
| Ownership fence is stale | Reject the mutation. |
| Runtime acceptance is ambiguous | Preserve the prepared identity and reconcile with the runtime. |
| Terminal observation is unavailable | Keep the execution pending and expose a retryable protocol outcome. |
| Resource is retired | Remove its retained journal and idempotency state under the current fence. |

## Verification

- `raep-ports/tests/contracts.rs` checks the domain session port shape.
- `raep-conformance/tests/storage_conformance.rs` runs the reusable observable
  suite against `raep-memory`.
- `raep-conformance/tests/durable_process_restart.rs` verifies hard process
  termination, restart, replay, reconciliation and deduplication.
- `scripts/verify.sh` is the authoritative workspace gate.
