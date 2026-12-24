# ADR-0032 - Explicit domain identity and exact matching

**Status:** accepted in code; independent review pending
**Wire version:** RAEP `3.0`

## Context

Hello, Negotiate and Welcome are domain-neutral. Without an explicit
contract identity, two peers with incompatible `Domain` vocabularies could
complete negotiation and only fail later when decoding domain payloads.
A JSON Schema hash is not a semantic identity: two different implementations
can share a JSON shape while assigning different meaning to the same
identifiers. A central catalog or hard-coded domain discriminants would make
RAEP depend on concrete domains.

## Decision

1. `raep_types::DomainIdentity` is the public vocabulary identity:
   - `name: ExtensionName` — namespaced semantic domain identity, independent
     of the RAEP wire version.
   - `version: ContractVersion` — exact opaque vocabulary version, never
     resolved as an ordered “latest” version.
2. `Domain::identity() -> Result<DomainIdentity, IdentifierError>` declares
   the local domain contract.
3. The protocol requires **exact equality** of both `name` and `version`.
   No cross-version compatibility function, adapter, alias or fallback is
   negotiated.
4. `Hello`, `Negotiate` and `Welcome` carry `domain: DomainIdentity`:
   - Client: rejects a local offer whose identity differs from `D::identity()`;
     rejects a server Hello whose domain differs from the local identity;
     rejects a Welcome whose domain differs from the Hello domain. Rejection
     occurs before sending any domain-dependent request.
   - Server: rejects a Negotiate whose domain differs from its own identity
     before registering a connection or emitting Welcome
     (`ConnectionError::DomainMismatch`, protocol code `CapabilityRequired`
     at HTTP negotiation). Welcome echoes the effective server identity.
5. This negotiation does not add a profile system, plugin loader, domain
   catalog or domain dependency to RAEP.
6. Schema generation is a separate opt-in capability: `DomainSchema` adds the
   `JsonSchema` bounds used only by schema-generation APIs. A domain can
   communicate without generating a schema.
7. Exact domain identity is also required for persisted state. Journal entries
   and pending executions/submissions carry the creating `DomainIdentity`;
   validation rejects foreign identities with `DurableStorageError::Integrity`
   before recovery processes them. Merging or migrating durable data across
   identities requires an explicit external procedure, not an implicit
   fallback.
8. Reconnect performs a fresh Hello/Negotiate/Welcome and therefore repeats the
   exact identity check. Takeover on an existing connection already belongs to
   the negotiated domain. Replay and recovery retain the connection or
   persisted identity checks described above.

## Exact identity decision (GD-R24 and GD-R28)

Jean authorized the final closure: RAEP wire version `3.0`, keep
`DomainIdentity`, require exact name and version equality, and remove the
earlier `compatible_with()` proposal. Cross-version domain compatibility is
deferred until a real product need exists. A boolean compatibility declaration
would require proving bidirectional semantic compatibility across every
request, response, event, interaction, error, journal and presentation
payload; RAEP 3.0 has no negotiated common representation that could make that
proof mechanical.

This decision is implemented directly in `ProtocolServer::register` and
`raep_client::connection::negotiation::negotiate`: each compares the received
`DomainIdentity` with its local identity for exact equality.

## Alternatives considered

- Keep negotiation domain-neutral and detect incompatibility at the first
  payload: rejected because compatibility must be determined before admitting
  domain-dependent operations.
- Use a JSON Schema digest as the domain identity: rejected; shape does not
  determine semantics and would couple identity to optional schema generation.
- Hard-code a `ReferenceDomain` discriminator or central domain catalog:
  rejected; it would violate domain independence and create an extension
  bottleneck.
- Add a `compatible_with()` boolean for cross-version acceptance: rejected for
  this architecture; exact match is simpler, auditable and safe.

## Compatibility impact

RAEP wire version is `3.0`; frames carrying `"version":"2.0"` are rejected.
Hello, Negotiate and Welcome carry the domain identity, and domain payloads
follow the generic contract recorded in ADR-0030. No legacy compatibility or
adapter is provided. `schemas.json` and `vectors.json` instantiate
`ReferenceDomain` (`raep.reference.agent`, version `1`).

## Verification

- `raep-types/src/domain.rs`: `DomainIdentity`, `Domain::identity`
- `raep-types/src/handshake.rs`: `Hello`, `Negotiate`, `Welcome`
- `raep-client/src/connection/negotiation.rs`: `negotiate`,
  `ConnectError::DomainMismatch`
- `raep-server/src/connection.rs`: `ConnectionError::DomainMismatch`,
  `ConnectionContext::establish`
- `raep-server/src/server/negotiation.rs`: `ProtocolServer::register`
- `raep-server/src/error.rs`, `raep-http/src/state.rs::connection_error`
- `raep-conformance/tests/generic_domain/negotiation.rs`:
  - `domain_identity_is_explicit_and_distinct_from_protocol_version`
  - `incompatible_domain_is_rejected_before_a_connection_exists`
- `raep-conformance/tests/generic_domain/client.rs`:
  - `client_rejects_incompatible_domain_before_sending_or_after_hello`
- `raep-conformance/tests/generic_domain/presentation.rs`:
  - `domain_identity_is_negotiated_before_reference_payloads`
- `raep-conformance/tests/generic_domain/identity.rs`:
  - `persisted_state_from_another_domain_is_rejected_without_mutation`
- `raep-types/tests/domain.rs`:
  - `domain_identity_is_exact_name_and_version`
