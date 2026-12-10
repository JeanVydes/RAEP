# ADR-0010 - Lifecycle and activity separation

**Status:** accepted

## Context

Turn state mixed lifecycle (queued/active/terminal) with activity (calling provider, executing tool, reasoning), making a terminal state reconstructible from booleans and forbidding concurrent internal activity.

## Decision

`ExecutionLifecycle` (admitted, queued, active, cancelling, settled with typed outcome) is independent from `ActivitySet` (several concurrent activities). Neither derives from the other.

## Alternatives considered

- One flat enum (rejected: conflates two dimensions).
- Typestate for both (rejected: complexity without a boundary that needs it).

## Consequences

Runtimes may report any internal activity without changing lifecycle; late events cannot reopen a settled execution.

## Compatibility impact

Wire: `TURN_STATE_CHANGED.state` keeps existing names as a presentation; new activity frame is additive.

## Verification

`raep-types/tests/profiles.rs`.
