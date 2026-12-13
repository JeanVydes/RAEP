# ADR-0014 - Discoverable operations

**Status:** accepted

## Context

A client must discover an unfamiliar operation and determine what to send,
what to expect and how to handle an interrupted effect.

## Decision

Bind an exact contract identity to input and output schemas, supported
resources, required mechanisms, effects, mode and idempotency. Descriptors
are metadata, not authority; invocation goes through admission.

## Alternatives considered

- A second RPC subsystem (rejected: duplicates admission).
- Free-form extension payloads only (rejected: not discoverable or typed).

## Consequences

New operations need no core registry patch.

## Compatibility impact

Discover and invoke the exact contract version, not an inferred latest version.

## Verification

Check the [sample host](../../raep-conformance/examples/host.rs) for output validation
and [operation availability](../../docs/operation-availability.md) for replacement and replay.
