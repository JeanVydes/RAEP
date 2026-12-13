# ADR-0023 - Main-only permanent integration

**Status:** accepted

## Context

Multiple permanent branches can evolve conflicting public contracts.

## Decision

`main` is the only permanent branch; work happens on one coherent temporary branch with isolated worktrees for subagents.

## Alternatives considered

- One branch per subagent (rejected: unmergeable).

## Consequences

No reset or discard of existing work; no force push as routine recovery.

## Compatibility impact

None.

## Verification

Branch policy in this repository.
