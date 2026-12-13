# ADR-0024 - Architecture as executable constraints

**Status:** accepted

## Context

Ownership rules need a repeatable check when the dependency graph changes.

## Decision

Machine-checkable invariants run in CI: dependency direction, forbidden crates, schema freshness, registry consistency, lint policy.

## Alternatives considered

- Review-only enforcement (rejected: unreliable).

## Consequences

Violations fail the build.

## Compatibility impact

None.

## Verification

`scripts/check_dependencies.py` (with a self-test that a forbidden edge is detected), `scripts/verify.sh`.
