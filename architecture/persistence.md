# Persistence

**Authoritative owner:** storage adapters implementing RAEP ports.

## What RAEP persists and what it does not

RAEP defines *what must survive*, not *how it is stored*:

| Data | Contract |
| --- | --- |
| Session aggregate and its events | `raep_ports::SessionStore` |
| Detached job state and output | `raep_ports::JobStore` |
| Artifacts | `raep_ports::ArtifactAccess` / `ArtifactStore` |
| Operation receipts | `IdempotencyRegistry` retention (in-memory reference; durable in a deployment) |
| Session event journal for replay | `JournalStore` port |
| Server ownership leases | `raep_ports::LeaseStore` |

A storage adapter may be a file, a table, an event log or a remote service.
RAEP never assumes a filesystem path, a SQL schema or a key-value layout, and
an opaque reference never reveals its backing store.

## Rules

- Commits are atomic: `SessionStore::commit` persists the aggregate and its
  events as one logical commit or not at all.
- Sequences in durable storage are contiguous per session and survive restart.
- Durable state is the source of truth for replay; in-memory windows are a
  bounded projection of it.
- `raep-memory` is deterministic but explicitly not durable: it is for tests
  and local development, and never presented as durable storage.
- `raep-sqlite` is an opt-in partial deployment adapter for `JournalStore` and
  `OwnershipPort`. It persists journal replay and fencing state only; it does
  not make session lifecycle or runtime execution durable. See
  `docs/implementation/sqlite-adapter.md` for its exact limits.
- Retention and purge are explicit: a closed session's data is deleted when
  the retention policy says so, and a purge is honored by every adapter.
- A storage failure is reported as a storage failure: never as an empty
  history, a missing session or a successful write.

## Failure semantics

| Failure | Outcome |
| --- | --- |
| Commit fails | No partial state; the caller gets the error |
| Read fails | Typed backend failure, not an empty result |
| Journal append fails | The reserved sequence is burned and declared |
| Lease lost | The writer stops immediately (fencing) |

## Distributed ownership

Controller authority (who may operate a session) and server ownership (which
node may write) are separate. A single-process deployment needs no lease
system; a multi-node one uses `LeaseStore` with fencing tokens and a stale
owner must not write.

## Verification

`raep-memory/tests/adapters.rs`, and the journal contract test in
`raep-ports/tests/contracts.rs`.
