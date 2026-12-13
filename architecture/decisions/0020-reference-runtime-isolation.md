# ADR-0020 - Reference runtime isolation

**Status:** accepted

## Context

A deterministic test runtime is useful evidence, not a required agent strategy.

## Decision

The deterministic reference runtime lives in `raep-conformance` and is never a dependency of `raep-server` or `raep-http`.

## Alternatives considered

- Reference runtime in the server crate (rejected: becomes mandatory).

## Consequences

Using a server binding does not pull in the reference runtime.

## Compatibility impact

An independent host supplies runtime ports without importing a test runtime.

## Verification

`scripts/check_dependencies.py`.
