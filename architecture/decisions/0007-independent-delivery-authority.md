# ADR-0007 - Independent delivery authority

**Status:** accepted

## Context

A socket can disappear while a session continues. Switching controllers must
not restart sequence allocation or invalidate another reader's replay.

## Decision

Sequencing and publication are protocol responsibilities with their own owner per stream, separate from runtime execution, attachments and receipts.

## Alternatives considered

- One global sequence (rejected: serializes sessions and breaks per-session replay).
- Runtime-assigned sequences (rejected: the runtime does not own delivery).

## Consequences

Each session progresses independently; persistence, visibility and replay relate through one owner.

## Compatibility impact

Positions belong to the stream. A connection ID cannot serve as a cursor.

## Verification

Check independent consumer progress in the [delivery tests](../../raep-core/tests/delivery.rs)
and [multi-reader scenarios](../../raep-conformance/tests/scenarios.rs).
