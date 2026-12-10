# ADR-0008 - Explicit replay recovery

**Status:** accepted

## Context

`ReplayWindow` returned an empty vector for an empty window and one truncation error for every failure, so a client could not distinguish a future cursor from truncation, and a non-consecutive sequence was accepted.

## Decision

Explicit outcomes: empty, truncated, future cursor, non-contiguous, replaced stream, unavailable backend.

## Alternatives considered

- One generic error (rejected: forces the wrong client action).
- Restart silently from the beginning (rejected: hides loss).

## Consequences

Clients resynchronize from a snapshot exactly when needed.

## Compatibility impact

No wire change. Rust: `DeliveryError` variants.

## Verification

`raep-core/tests/delivery.rs`.
