# ADR-0027 - Backend-independent durable session recovery

**Status:** accepted

## Context

Runtime execution, protocol event publication and durable admission are
separate systems. A process can stop after the runtime accepts work but before
RAEP records the acceptance receipt. If the runtime cannot identify the retry,
recovery may duplicate a side effect or leave an accepted execution
unobservable. The protocol also needs durable replay, fencing, bounded
retention and reconciliation without selecting a storage technology.

## Decision

RAEP defines one backend-independent `raep_ports::DurableSessionJournal`
contract. A host implements it using its own infrastructure. RAEP ships no
production storage implementation and exposes no schema, migration, path,
transaction engine or database choice.

The contract makes these atomic boundaries explicit:

1. Reserve one typed operation intent before invoking the runtime. A
   submission preserves bounded input and negotiated support. An operation
   invocation identifies its exact contract for output validation. A reply
   claims the open interaction and validates its answer under the same
   reservation. Plain commands have no additional recovery input.
2. Bind the effect to an `OperationKey` and `Fingerprint` independent of
   storage. Reclaim uncertain work only under an explicit stable-key
   guarantee. For an already accepted submission, reconciliation must return
   the original execution identity without repeating the effect.
3. Commit an operation-correlated event and replayable outcome together
   when the mutation publishes an event. Acceptance can also stand alone:
   retire the prepared submission and index the pending execution with its
   receipt, without synthesizing an event.
4. Append each event with its contiguous high-water mark and pending-execution
   index update atomically.
5. Validate the ownership fence in the same mutation as every write.

The port uses shared `&self` receivers. Implementations own synchronization,
may process independent sessions concurrently and preserve order within one
session. RAEP does not put a global mutex around backend I/O. Terminal
idempotency outcomes remain available for the caller-specified retention
interval; in-flight and indeterminate work cannot be evicted to free capacity.

Recovery returns a bounded retained journal tail, high-water mark, pending
executions and prepared submissions. Later `pending_work` reads expose both
outstanding-work lists in one consistent bounded snapshot. Reconcile
uncertain submissions using their stable keys. Resume observations for
accepted executions from the recorded host checkpoint. Do not infer that
a missing interaction receipt makes its answer safe to execute again.

`raep-memory` is the volatile reference implementation. Process-crash tests use
a minimal file-backed fixture private to `raep-conformance` tests. The public
`raep-conformance::storage::run_storage_conformance` suite checks observable
port guarantees and is reusable by external host implementations.

## Limits

The runtime and journal cannot share a transaction. The stable runtime
idempotency contract closes the acceptance-to-journal crash window only when a
host runtime honors it. If the runtime loses its idempotency mapping or cannot
reconcile an indeterminate result, RAEP reports indeterminate work and does
not claim exactly-once execution.

Each host chooses its storage system, retention values, capacity, clock
discipline, replication and failure recovery. RAEP does not know where or how
the host persists data.

## Alternatives considered

- Ship a database adapter in RAEP (rejected: storage technology belongs to the
  host integration).
- Keep journal, idempotency and ownership as independently mutable ports
  (rejected: the required cross-record atomicity would be impossible to
  express and global mutexes would serialize independent sessions).
- Store the retry key only in the journal (rejected: the runtime must dedupe
  the effect before the journal can record acceptance).
- Rebuild pending work by scanning retained events (rejected: retention may
  remove an acceptance event and recovery cost grows with history).

## Consequences

Hosts implement one cohesive durable session boundary while retaining control
of their infrastructure. RAEP can test real crash recovery privately without
turning its fixture into a production API. Storage conformance no longer
depends on backend internals.

## Compatibility impact

Durability is negotiated only when installed. A reconnect does not imply
process recovery. Replacing the backend must preserve stream identity,
pending work, fences and receipts independently of retained event history.

## Verification

- `raep-conformance::storage::run_storage_conformance` checks reservation,
  conflict, recovery, atomic accepted-result replay, event order, terminal
  reconciliation, bounded replay, ownership succession and stale-fence
  rejection.
- `raep-conformance/tests/durable_process_restart.rs` uses distinct OS
  processes and a private durable fixture, including hard exit after runtime
  acceptance and before journal acceptance.
- `raep-conformance/tests/black_box.rs` exercises restart, reconnect, replay
  and reconciliation through the production server and WebSocket carrier.
- `scripts/verify.sh` is the authoritative full-workspace gate.
