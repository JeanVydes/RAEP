# ADR-0006 - Bounded idempotency with request identity

**Status:** accepted

## Context

`IdempotencyCache` was a generic value cache keyed by frame id: it allowed replacing an outcome, had no principal or resource, and could not tell a duplicate from a conflict.

## Decision

Operation deduplication binds `(principal, resource, operation id)` and a canonical fingerprint, distinguishes first admission, in-flight duplicate, settled duplicate and conflict, is atomic for concurrent duplicates, and never replaces a settled outcome.

## Alternatives considered

- Keep the cache (rejected: wrong semantics).
- Full exactly-once execution (rejected: not achievable without runtime participation; RAEP claims at-most-once within a retention window).

## Consequences

Conflicting reuse is rejected instead of returning an unrelated outcome. Unknown outcomes are explicit. Retention is bounded.

## Compatibility impact

Wire: `IDEMPOTENCY_CONFLICT` is already defined. Rust: `IdempotencyRegistry`, `OperationKey`, `Fingerprint` replace `IdempotencyCache`.

## Verification

`raep-core/tests/delivery.rs`, `raep-server/tests/protocol.rs`.
