# ADR-0007 - Independent delivery authority

**Status:** accepted

## Context

Sequencing lived inside the connection-scoped `ProtocolServer` next to attachments and idempotency, with one lifetime for three concepts.

## Decision

Sequencing and publication are protocol responsibilities with their own owner per session (`SessionDelivery`), separate from runtime execution, attachments and receipts.

## Alternatives considered

- One global sequence (rejected: serializes sessions and breaks per-session replay).
- Runtime-assigned sequences (rejected: the runtime does not own delivery).

## Consequences

Each session progresses independently; persistence, visibility and replay relate through one owner.

## Compatibility impact

No wire change. Rust: `raep-server::delivery`.

## Verification

`raep-server/tests/protocol.rs::sessions_have_independent_delivery_state`.
