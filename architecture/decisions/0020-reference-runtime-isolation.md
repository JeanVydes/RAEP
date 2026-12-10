# ADR-0020 - Reference runtime isolation

**Status:** accepted

## Context

The reference execution model was reachable from the production server.

## Decision

The deterministic reference runtime lives in `raep-conformance` and is never a dependency of `raep-server` or `raep-http`.

## Alternatives considered

- Reference runtime in the server crate (rejected: becomes mandatory).

## Consequences

Production deployments cannot accidentally depend on it.

## Compatibility impact

Additive.

## Verification

`scripts/check_dependencies.py`.
