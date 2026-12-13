# ADR-0022 - Independent conformance

**Status:** accepted

## Context

Two applications built on one library can share the same protocol mistake.

## Decision

Use peers that independently implement the relevant wire behavior. Report
which direction, mechanism and binding each test exercises. Do not count a
second deployment or the two Rust example processes as independent implementations.

## Alternatives considered

- Count shared-library deployments (rejected: false confidence).

## Consequences

An independent peer must encode and interpret the exchange without calling the implementation under test.

## Compatibility impact

Conformance evidence covers only exercised behavior, not every optional mechanism.

## Verification

`cargo test --locked -p raep-conformance --test independent_interop`.
