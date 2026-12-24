# ADR-0032 - Explicit domain identity and compatibility negotiation

**Status:** accepted in code; independent review pending
**Wire version:** remains RAEP `2.0` (version change is reserved to Jean)

## Context

Hello, Negotiate and Welcome are domain-neutral. Without an explicit
contract identity, two peers with incompatible `Domain` vocabularies could
complete negotiation and only fail later when decoding domain payloads.
A JSON Schema hash is not a semantic identity: two different
implementations can share a JSON shape while assigning different meaning to
the same identifiers. A central catalog or hard-coded domain discriminants
would make RAEP depend on concrete domains.

## Decision

1. `raep_types::DomainIdentity` is the public vocabulary identity:
   - `name: ExtensionName` — namespaced semantic domain identity, independent
     of the RAEP wire version.
   - `version: ContractVersion` — exact opaque vocabulary version, never
     resolved as an ordered “latest” version.
2. `Domain::identity() -> Result<DomainIdentity, IdentifierError>` declares the
   local domain contract.
3. `Domain::compatible_with(peer: &DomainIdentity) -> bool` is the mandatory
   explicit compatibility policy between versions of the same domain. RAEP
   always requires `peer.name == local.name` before consulting it; it never
   treats a schema hash as identity.
4. `Hello`, `Negotiate` and `Welcome` carry `domain: DomainIdentity`:
   - Client: rejects a local offer whose identity differs from `D::identity()`;
     rejects a server Hello whose domain is not compatible; rejects a Welcome
     whose domain differs from the Hello domain. Rejection occurs before sending
     any domain-dependent request.
   - Server: rejects an incompatible Negotiate before registering a connection
     or emitting Welcome (`ConnectionError::DomainMismatch`, protocol code
     `CapabilityRequired` at HTTP negotiation). Welcome echoes the effective
     server identity.
5. This negotiation does not add a profile system, plugin loader, domain
   catalog or domain dependency to RAEP.
6. Schema generation is a separate opt-in capability: `DomainSchema` adds the
   `JsonSchema` bounds used only by schema-generation APIs. A domain can
   communicate without generating a schema.
7. Live compatibility never authorizes reinterpretation of persisted state.
   Journal entries and pending executions/submissions carry the exact local
   `DomainIdentity`; validation rejects foreign identities with
   `DurableStorageError::Integrity` before recovery processes them. Merging or
   migrating durable data across identities requires an explicit external
   procedure, not an implicit fallback.
8. Reconnect performs a fresh Hello/Negotiate/Welcome and therefore repeats the
   domain compatibility check. Takeover on an existing connection already
    belongs to the negotiated domain. Replay and recovery retain the connection
   or persisted identity checks described above.

## Compatibility between domain versions (GD-R24)

`Domain::compatible_with` has a default implementation requiring exact
equality of `name` and `version`. A domain may override it only by making an
explicit semantic decision to accept another exact version. Both peers check
independently: the client checks the server Hello identity before sending
Negotiate; the server checks the client Negotiate identity before Welcome.
Accepting a different version therefore requires a bidirectional compatibility
statement covering every request, response, event, interaction, error, journal
and presentation payload that either side may exchange.

Recommendation for this architecture round: use exact name+version equality
for production domains. A boolean compatibility declaration is not a proof of
semantic compatibility, and RAEP 2.0 has no common-representation negotiation.
The mechanism remains overridable for a future explicit compatibility contract,
but the decision to use cross-version compatibility belongs to Jean. Persisted
state never uses compatibility: it requires exact identity equality.

## Alternatives considered

- Keep negotiation domain-neutral and detect incompatibility at the first
  payload: rejected because the audit requires compatibility before admitting
  domain-dependent operations.
- Use a JSON Schema digest as the domain identity: rejected; shape does not
  determine semantics and would couple identity to optional schema generation.
- Hard-code a `ReferenceDomain` discriminator or central domain catalog:
  rejected; it would violate domain independence and create an extension
  bottleneck.
- Require only exact version equality: not chosen as the only option; exact
  equality is the typical implementation of `compatible_with`, while a
  domain may explicitly accept compatible older versions. The protocol still
  enforces the exact domain name and persisted exact identity.

## Compatibility impact

This adds fields to three control frames under RAEP `2.0`, alongside the
domain payload changes already recorded in ADR-0030. It is an intentional
breaking wire change; no legacy fallback or protocol version bump was added.
`schemas.json` and `vectors.json` instantiate `ReferenceDomain`
(`raep.reference.agent`, version `1`).

## Verification

- `raep-types/src/domain.rs`: `DomainIdentity`, `Domain::{identity, compatible_with}`
- `raep-types/src/handshake.rs`: `Hello`, `Negotiate`, `Welcome`
- `raep-client/src/connection.rs`: `negotiate`, `ConnectError::DomainMismatch`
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
  - `domain_identity_models_explicit_version_compatibility`
