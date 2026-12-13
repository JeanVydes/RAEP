# ADR-0014 - Discoverable operations

**Status:** accepted

## Context

Runtime-defined operations were only possible as vendor extension frames with ad-hoc payloads.

## Decision

An operation descriptor (identity, namespace, version, schemas, resources, required capabilities, side effects, mode, idempotency) describes runtime operations. Descriptors are metadata, not authority; invocation goes through admission.

## Alternatives considered

- A second RPC subsystem (rejected: duplicates admission).
- Free-form extension payloads only (rejected: not discoverable or typed).

## Consequences

New operations need no core registry patch.

## Compatibility impact

Discover and invoke the exact contract version, not an inferred latest version.

## Verification

Check schema and output failures against the registration and invocation boundary.
