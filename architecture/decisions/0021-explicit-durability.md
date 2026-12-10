# ADR-0021 - Explicit durability guarantees

**Status:** accepted

## Context

In-memory retention and durable publication were described with the same words.

## Decision

Memory retention, durable publication and distributed recovery are distinct guarantees, each stated where it applies. A durable receipt is never sent before the storage guarantee holds.

## Alternatives considered

- One vague "persistent" claim (rejected).

## Consequences

Operators know what survives a crash.

## Compatibility impact

No wire change.

## Verification

`architecture/persistence.md`, `architecture/recovery.md`.
