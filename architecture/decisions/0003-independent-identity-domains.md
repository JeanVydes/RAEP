# ADR-0003 - Independent identity domains

**Status:** accepted

## Context

One `Principal` string was being used for authentication, for admission keys and for attachment decisions, and session/attachment ids were interchangeable.

## Decision

Principal, client, connection, attachment, session, execution, operation and frame identities are distinct types with distinct lifetimes. An identifier never grants authority.

## Alternatives considered

- One universal id type (rejected: hides the distinction that caused the bug).
- Distinct newtypes only where a domain is distinguished (chosen).

## Consequences

Admission keys include the principal; attachment decisions use attachment ids; a foreign id answers `NOT_FOUND`.

## Compatibility impact

Wire: no field rename. Rust: `AgentId`, `PrincipalId`, `ClientId`, `ConnectionId`, `AttachmentId`, `ExecutionId`, `OperationId` in `raep-types::ids`; `OperationKey` in `raep-core`.

## Verification

`raep-server/tests/protocol.rs::admission_binds_the_principal_and_replays_the_outcome`, `architecture/identity.md`.
