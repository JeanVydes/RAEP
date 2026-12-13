# ADR-0010 - Lifecycle and activity separation

**Status:** accepted

## Context

An execution can perform several activities at once. Neither the last tool
result nor an absence of reported activity proves that it ended.

## Decision

`ExecutionLifecycle` (admitted, queued, active, cancelling, settled with typed outcome) is independent from `ActivitySet` (several concurrent activities). Neither derives from the other.

## Alternatives considered

- One flat enum (rejected: conflates two dimensions).
- Typestate for both (rejected: complexity without a boundary that needs it).

## Consequences

Runtimes may expose selected public activities without changing lifecycle.
Late events cannot reopen a settled execution.

## Compatibility impact

A cancellation request does not establish a cancelled outcome. Wait for settlement.

## Verification

Exercise concurrent activities and rejection of transitions after settlement.
