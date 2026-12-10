# Concurrency

**Authoritative owner:** each concurrent resource's owning module.

## Rules

- One lock per resource, not one lock per process. Sessions have independent
  delivery, attachment and admission state (`raep-http::state::SessionLocks`).
- No lock is held across an `.await`, a runtime call, or storage I/O. A
  handler takes the lock, changes protocol state in memory, releases it, and
  performs work afterwards.
- No broad `Arc<Mutex<Service>>`: the protocol server is not a global service
  object that every request serializes through.
- Poisoned locks are recovered, not unwrapped: one panicking handler must not
  take down every session (`PoisonError::into_inner`).
- Every spawned task has an owner, a lifetime, cancellation, resource limits,
  completion and shutdown behavior. Norte Code's `TaskTracker` +
  `CancellationToken` + bounded `mpsc` writer pattern is the studied model
  (`norte-code-raep/src/host/emission.rs`), generalized here as bounded,
  per-session ownership.
- Backpressure is a bounded queue: a producer waits instead of growing
  memory.

## Bounded structures

| Structure | Bound |
| --- | --- |
| `ReplayWindow` | capacity events, consumer count |
| `IdempotencyRegistry` | entry capacity |
| `AttachmentSet` | attachments per session |
| `Correlation` | pending requests |
| `StreamTracker` | deduplication window |
| HTTP fanout | broadcast capacity; lagged consumers resume from replay |

## Shutdown

Admission closes first, attached clients are notified, queues drain, journal
writes flush, tasks are awaited, then forced termination at the deadline. No
detached writer or connection task survives a successful shutdown, and
shutdown does not report success while admitted durable publication is
unresolved (`ProtocolServer::begin_drain`, `ServerError::NotAccepting`).

## Verification

The HTTP state test asserts two sessions do not share a lock; the delivery
tests assert bounded retention under load.
