# ADR-0025 - Reference consumer is read-only

**Status:** accepted

## Context

Another repository (Norte Code) is the reference consumer, and its workstreams are active.

## Decision

RAEP's development studies Norte Code read-only: no branch, commit, dependency or source change there. Migration guidance is documented inside RAEP.

## Alternatives considered

- Migrate Norte Code as part of the work (rejected: out of scope and disruptive).

## Consequences

Norte Code keeps its own architecture.

## Compatibility impact

None.

## Verification

No Norte Code or Norte path is modified; `docs/implementation/nortecode-integration.md` describes the future work.
