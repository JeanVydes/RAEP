# ADR-0005 - Canonical operation admission

**Status:** accepted

## Context

Each carrier (WebSocket handler, SSE route, HTTP command route) implemented its own version check, session check and dispatch.

## Decision

All carriers and extensions converge on one admission pipeline: decode, version, principal, resource, supported operation, authorization, preconditions, idempotency, capacity, deadline, receipt.

## Alternatives considered

- Per-carrier validation (rejected: policies drift).
- Middleware-only (rejected: extensions bypass it).

## Consequences

One place changes when a rule changes. Carriers keep only carrier mechanics.

## Compatibility impact

No wire change. Rust: `raep_server::admission::AdmissionPipeline`.

## Verification

`raep-server/tests/protocol.rs` and scenario `idempotent-admission`.
