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

Executions, not turns, identify work. Activities are independent observations.

## Verification

Exercise concurrent activities and rejection of transitions after settlement.
