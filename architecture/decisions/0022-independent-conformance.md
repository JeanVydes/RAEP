# ADR-0022 - Independent conformance

**Status:** accepted

## Context

A reference server and an application sharing the same server library were being counted as two implementations.

## Decision

Shared libraries do not constitute independent implementations. Stability requires independent ones that actually exist and pass.

## Alternatives considered

- Count shared-library deployments (rejected: false confidence).

## Consequences

The repository reports honestly that only the reference implementation exists here.

## Compatibility impact

None.

## Verification

`architecture/conformance.md`.
