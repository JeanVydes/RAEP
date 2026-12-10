# ADR-0004 - Capability negotiation is not authorization

**Status:** accepted

## Context

A negotiated capability was treated as permission: a client that understood `approvals` could answer them.

## Decision

Four facts: advertised, negotiated, authorized, available. Negotiation intersects declarations; the `Authorizer` decides permission separately.

## Alternatives considered

- One combined check (rejected: conflates two failure reasons).
- Capability as scope (rejected: a declaration is not a grant).

## Consequences

Denials are `FORBIDDEN`, not `CAPABILITY_REQUIRED`. A server can advertise a capability and deny it per principal.

## Compatibility impact

No wire change; error codes already distinguished the cases.

## Verification

`raep-types/tests/profiles.rs` negotiation tests, `architecture/authorization.md`.
