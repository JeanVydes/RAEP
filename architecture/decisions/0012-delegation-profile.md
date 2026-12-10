# ADR-0012 - Delegation as an optional organization profile

**Status:** accepted

## Context

Subagents were defined as child sessions with mandatory parent policies.

## Decision

Hierarchical delegation is an optional profile over relationship, grant, execution, observation, messaging and cancellation primitives. A relationship grants nothing by itself.

## Alternatives considered

- Universal tree model (rejected).
- No delegation (rejected).

## Consequences

DAGs, peers and custom orchestrators use the same primitives.

## Compatibility impact

Wire: unchanged when `delegation` is claimed.

## Verification

The RFC section and `architecture/profiles.md`.
