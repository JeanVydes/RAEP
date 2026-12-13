# ADR-0022 - Independent conformance

**Status:** accepted

## Context

A reference server and an application sharing the same server library were being counted as two implementations.

## Decision

Shared libraries do not constitute independent implementations. Stability requires independent ones that actually exist and pass.

## Alternatives considered

- Count shared-library deployments (rejected: false confidence).

## Consequences

An independent peer must encode and interpret the exchange without calling the implementation under test.

## Compatibility impact

None.

## Verification

`cargo test --locked -p raep-conformance --test independent_interop`.
