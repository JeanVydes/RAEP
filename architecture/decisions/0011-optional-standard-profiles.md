# ADR-0011 - Optional standardized profiles

**Status:** accepted

## Context

Optional features were either core requirements or vendor extensions, so a standard optional behavior could not be interoperable.

## Decision

A profile is optional to implement and standardized in meaning. Capabilities declare profiles and dependencies.

## Alternatives considered

- All-or-nothing conformance levels (rejected: too rigid).
- Everything optional via vendor namespaces (rejected: loses interoperability).

## Consequences

Small implementations stay simple; rich ones interoperate.

## Compatibility impact

Additive: profiles are declared through capabilities.

## Verification

`architecture/profiles.md`.
