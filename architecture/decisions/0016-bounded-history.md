# ADR-0016 - Bounded history retrieval

**Status:** accepted

## Context

Turn-based `HISTORY_GET` cannot page inside a very large turn and has no byte bound, stale-cursor outcome or archive outcome.

## Decision

An item-pagination profile with opaque server cursors, explicit ordering, item and byte limits, revision binding and typed recoverable outcomes.

## Alternatives considered

- Copy Norte Code's cursor encoding (rejected: it is not normative).
- Adopt its exact limits (rejected: limits are negotiated).

## Consequences

Large sessions are walkable in bounded memory.

## Compatibility impact

Additive: `history.item_pagination` profile.

## Verification

`raep-types/tests/profiles.rs` pagination outcome tests.
