# ADR-0026 - SQLite journal and ownership adapter

**Status:** superseded by [ADR-0027](0027-integrated-durable-recovery.md)

## Context

RAEP had a bounded in-memory reference implementation for `JournalStore` and
`OwnershipPort`, but no database-backed adapter. A deployment needs a durable
append boundary, replay index, high-water mark, and stale-writer fence that can
be checked across a process restart.

## Decision

Add `raep-sqlite` as a separate adapter crate. It implements the existing
`raep_ports::{JournalStore, OwnershipPort}` contracts and domain types without
changing HTTP or runtime composition. It stores JSON envelopes, per-session
high-water marks, leases, and a database-wide monotonic fencing counter in
SQLite. Journal writes and lease changes use immediate transactions. Replay
uses the `(session, sequence)` primary-key index; unsigned sequence and token
values are stored as fixed-width big-endian blobs so SQLite byte ordering is
unsigned numeric ordering. Journal commits use WAL mode and
`synchronous=FULL`.

The adapter has explicit per-handle bounds for sessions, retained events,
entries, append batches, and replay pages. The defaults and their exact behavior
are documented in `docs/implementation/sqlite-adapter.md`.

## Limits

This is a journal-and-ownership adapter, not complete durable session storage.
It does not implement `SessionStore`, idempotency receipts, active execution,
controller attachments, runtime state, or HTTP/runtime wiring. It provides no
multi-host consensus; SQLite WAL is intended for a local filesystem. A
successful commit is only as durable as SQLite's VFS and the filesystem's
handling of synchronization requests. Lease expiry uses the supplied Unix
millisecond clock, so deployment clock discipline remains required.

The current `JournalStore::append` signature supplies one fencing token for a
batch, while ownership tokens are unique across acquisitions. Consequently a
batch spanning sessions with separately acquired leases cannot be authorized
with one token. The adapter supports atomic batches for one session, which is
the safe deployment unit; the contract remains ambiguous if cross-session
batches are intended.

## Alternatives considered

- Put SQLite into `raep-memory` (rejected: mixes volatile and database-backed
  durability semantics).
- Use a synchronous SQLite connection directly from async callers (rejected:
  blocking database work should not run on async executor threads).
- Claim replicated or distributed durability (rejected: SQLite is a local
  database and does not provide consensus).

## Consequences

Deployments can persist the event journal and fencing lease through a concrete
port adapter. Other session lifecycle data remains the deployment's
responsibility and must not be represented as durable through this crate.

## Compatibility impact

No wire or port changes. The new adapter is opt-in and lives in its own crate.

## Verification

`raep-sqlite/tests/restart.rs` verifies a real close/reopen boundary, replay
retention and ranges, high-water persistence, persisted leases and fencing,
and rollback after SQLite fails during a multi-entry transaction.
