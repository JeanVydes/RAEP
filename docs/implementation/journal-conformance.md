# Testing a host journal

An adapter owner can run RAEP's storage checks as an ordinary integration test.
The only argument specific to the adapter is a borrow of its public
`raep_ports::DurableSessionJournal` implementation. No HTTP listener, private
fixture, runtime binding or second protocol implementation is needed.

## Run outside the RAEP workspace

Create a separate Cargo package alongside a checkout named `Raep`. Pin the
checkout to the same revision as the server. Add these test dependencies:

```toml
[dev-dependencies]
raep-ports = { path = "../Raep/raep-ports" }
raep-conformance = { path = "../Raep/raep-conformance" }
raep-memory = { path = "../Raep/raep-memory" }
futures-lite = "2"
```

Save this as `tests/journal.rs` and run `cargo test --test journal`:

```rust
use raep_conformance::storage::{run_storage_conformance, StorageConformanceError};
use raep_memory::MemoryJournal;
use raep_ports::DurableSessionJournal;

#[test]
fn journal_contract() -> Result<(), StorageConformanceError> {
    let store = MemoryJournal::with_limits(16.try_into().unwrap(), 16.try_into().unwrap());
    let journal: &dyn DurableSessionJournal = &store;
    futures_lite::future::block_on(run_storage_conformance(journal, "external"))
}
```

The memory adapter is a **volatile control**, not a durability claim. For
your adapter, replace the store constructor and remove the memory import
and dependency. If your driver requires an async runtime, use its test
executor and `run_storage_conformance(journal, "external").await` instead
of `block_on`. Keep the suite as a test dependency, not in the serving path.

Use a disposable store. Supply a short, identifier-safe namespace, retain at
least four events and four operations, and allow two independent sessions.
The suite generates session IDs, acquires leases, writes and retires records.
A failed or interrupted run can leave records behind. On failure inspect
`StorageConformanceError.requirement` and `.detail` in a trusted test log.

## What the results mean

| Boundary | Evidence |
| --- | --- |
| Ownership | A live renewal preserves its token, a contender is refused, and a successor has a higher token. Stale append and removal fail without changing recovered work. |
| Sequencing | Duplicate and skipped positions are rejected without changing the retained tail, host cursor or lifecycle. Delivery-only projections cannot enter the journal. |
| Atomicity | A mismatched operation or execution is refused. A valid combined transaction commits the entry and receipt together. A standalone acceptance replaces prepared input with pending work without inventing an event. |
| Admission | The same pending key is not admitted twice. A conflicting fingerprint or another session cannot claim the effect. A retained outcome replays; an active execution retains its receipt past expiry. |
| Recovery | Recovery preserves the original key, input, negotiated mechanisms and opaque cursor. Unknown outcomes do not become new work through expiry. Only an explicit stable-key retry can reclaim an eligible reservation, once and within capacity. |

RAEP owns authorization checks, operation identity and fingerprinting,
admission classification, sequencing, replay and reconciliation through the
ports. It calls the host for a reserved effect, not for a replayed receipt.
An ACK declares that the consumer has processed a contiguous prefix and
no longer relies on replay of that prefix. It proves neither persistence
by the consumer nor commitment of a host effect.

The **backend** must serialize competing mutations per session, check the
current fence in the same transaction, durably commit all related rows before
returning success, and enforce recovery bounds and retention. Use the supplied
operation timestamps for receipt retention, independently of the lease clock.
Passing observable checks is not proof of isolation or physical durability.

The **runtime** must durably associate effects with stable identities and
honor its declared idempotency contract. If the effect happened but its
receipt did not commit, only the host can reconcile it. A journal cannot
give an unrelated external service exactly-once execution. After retention
expires a completed key may be admitted again.

## Reclaiming a prepared submission

Rust journal adapters must replace the former `DurableAdmission::Reserved`
result with `Fresh` for a new reservation and `Reclaimed` for an exact
indeterminate reservation moved back to in-flight. Decide which occurred
in the fenced mutation, never from an earlier read or the retry flag.
These are Rust port changes, not new wire frames.

For both automatic recovery and a direct retry of a reclaimed submission,
implement `ExecutionControl::reconcile_submission` as a read-only lookup
by authenticated owner, session, operation key and fingerprint. Return
only the original execution ID. A missing, inaccessible or uncertain
receipt is not permission to start work. All lookup errors, including
the default implementation, leave the prepared submission indeterminate.
Only a fresh durable submission may start work. Volatile admission and
non-submission operation retries are unchanged. Do not infer permission to
reconcile from the capabilities offered by the reconnecting peer.

## Evidence to keep with the adapter

Run the same test on the real backend in its own CI. Also race independent
writers and restart **the adapter's own processes** before the host effect,
after the effect but before the receipt, and after commit but before reply.
Assert zero host effects before host admission. For an accepted effect,
assert one host effect, the same execution identity and contiguous replay
from the last confirmed position. Where retry is unsafe, assert an
indeterminate result and no second invocation.

For comparison, from the RAEP checkout run:

```sh
cargo test --locked -p raep-conformance --test storage_conformance
cargo test --locked -p raep-conformance --test durable_process_restart --test operation_recovery
```

The first command runs this public suite on memory and a test-only file
fixture. The second checks process losses and recovery, including interrupted
client-tool settlement. Those are protocol tests, not measurements or
certification of a production database.
