# ADR-0030 - Generic domain architecture and presentation

**Status:** accepted

## Context

RAEP owns remote interaction mechanisms, but `raep-types` also owned a
concrete assistant vocabulary: agents with `id`/`name`/`description`,
`AgentId`/`MessageId`/`ToolCallId`/`ToolName`, `Message`, `Content`,
`ContentPart`, `MessageEvent`, `ToolCall`, `ToolProgress`, `ToolSettlement`,
`ToolResult`, `Reasoning`, `UsageObservation`, `ActivityKind`, closed
`InteractionRequest`/`InteractionAnswer` enums and a fixed presentation
component vocabulary (`Component`, `FieldKind`, `FormField`, `StatusLevel`).
That made every consumer use the reference assistant's wire shapes and made
presentation validation know tables, forms, Markdown and charts.

## Decision

1. `raep_types::Domain` defines the application vocabulary as associated
   types. `ResourceRef<R>`, `ResourceKind<K>`, `SessionTarget<T>`,
   `InputChunk<P>`, `ActivitySet<A>`, `ToolObservation<I, C, P, R>`,
   `InteractionOpened<Q>`, `InteractionResponse<A>`, `AgentDescriptor<A, R>`,
   `Observed<T>` and `View<D>` are generic. There is no default vocabulary and
   no legacy fallback inside RAEP.
2. RAEP keeps protocol-owned identities, scopes, capability negotiation,
   correlation, authority, admission, lifecycle, ordering, ACK, replay,
   retention, recovery, idempotency, bounds, error categories, extension
   resources and extension-content carriers. RAEP keeps the `Presentation`
   capability and the shell of `View<D>: id`, `resource`, `revision`, `title`,
   `accessible_label`, `root: D::Presentation`, `metadata`, `fallback`.
3. `PresentationVocabulary` is a mandatory typed boundary on
   `D::Presentation`. It declares `type Resource` and has
   `validate(&self, &PresentationLimits)` plus
   `operations(&self, default_resource: &ResourceRef<Self::Resource>) ->
   Vec<OperationReference<Self::Resource>>`. `OperationReference` carries both
   the exact `OperationContractId` and the exact target `ResourceRef`, so an
   action is never assumed to target only the view's own resource.
   `ValidatedView<D>` has private state and no `Deserialize`; every constructor
   calls `View::validate`, which always calls the domain validator for root
   and fallback before the server checks every operation reference against the
   registry, its exact target resource kind, session ownership and caller
   authority. The total serialized byte bound is enforced incrementally by a
   counting writer (`LimitWriter`), so an oversized presentation is rejected
   before allocating its complete serialization.
4. `InteractionChallenge` is the mandatory typed boundary on
   `D::InteractionRequest`. It declares `type Answer`, `route()` and
   `accepts(answer)`. `InteractionLedger::claim` invokes `accepts` and requires
   the answer's `InteractionRoute` to equal the original challenge route; an
   incompatible answer never consumes the challenge. The domain also supplies
   resource-reference and capability compatibility checks for its content
   vocabulary, without granting authority.
5. The concrete assistant vocabulary and the presentation component vocabulary
   now live in the consumer/example crate `raep-reference` as `ReferenceDomain`.
   A second test domain, `ServiceDomain`, has no AI agents, inference messages,
   reasoning or token accounting and uses a dashboard widget vocabulary. Both run
   through the same `ProtocolServer<D>`, `Client<D, C>`, HTTP router, codecs,
   journal and conformance mechanisms.
6. The reference message assembler moved out of `raep-client` into
   `raep-reference::MessageAssembler`, because interpreting message parts is
   domain behavior. The client still owns delivery order, correlation,
   confirmation and replay.

## Domain identity and persisted state

`Domain::identity() -> Result<DomainIdentity, IdentifierError>` returns a
namespaced `name: ExtensionName` and an exact opaque `version: ContractVersion`.
`Domain::compatible_with(&DomainIdentity)` is the explicit compatibility policy
between vocabulary versions; exact names are always required. `DomainIdentity`
is distinct from `WIRE_VERSION` (`2.0`).

- `Hello`, `Negotiate` and `Welcome` carry `domain: DomainIdentity`.
  `ProtocolServer<D>` validates its own identity during construction,
  rejects incompatible client identities in `negotiate`, and echoes the
  effective witness in `Welcome`. `Client<D, C>` rejects an incompatible local
  offer, an incompatible server Hello, and a Welcome that changes the Hello
  domain. An incompatible domain cannot open a connection or admit requests.
- Journal entries and pending executions/submissions carry the exact
  `DomainIdentity`; `JournalEntry::validate`,
  `PendingExecution::validate_domain` and
  `PendingSubmission::validate_domain` reject foreign identities with
  `DurableStorageError::Integrity`. Recovered state is validated before use,
  without deleting or reinterpreting stored data. Durable journal
  implementations must persist and verify this metadata.
- Live `compatible_with` negotiation never authorizes interpreting previously
  persisted values under another domain/version; persisted state requires exact
  identity unless an explicit external migration exists.

## Inventories

### Eliminated from `raep-types` (moved to `raep-reference` or replaced)

- Identities: `AgentId`, `MessageId`, `ToolCallId`, `ToolName`.
- Concrete messages/content: `Message`, `PartAdded`, `PartDelta`, `Content`,
  `ContentPart`, `MediaSource`, `MessageEvent`, `Content::MAX_LEN`.
- Concrete tools: `ToolCall`, `ToolProgress`, `ToolSettlement`, `ToolResult`.
- Concrete semantics: `Reasoning`, `UsageSource`, `Measured`,
  `UsageObservation`, `ActivityKind`, `Activity`, `ApprovalDecision`,
  `InteractionRequest`, `InteractionAnswer`.
- Presentation vocabulary: `Component`, `FieldKind`, `FormField`,
  `StatusLevel`; `ValidatedView::operations` no longer walks components.

### Generalized protocol types

- `ResourceRef<R>` (`Server`, `Session`, `Execution`, `Domain(R)`, and the
  preserved protocol extension `Extension(ExtensionResourceRef)`).
- `ResourceKind<K>` (`Server`, `Session`, `Execution`, `Domain(K)`,
  `Extension(ExtensionName)`).
- `SessionTarget<T>` (`Create(T)`, `ScopedCreate { target, evidence }`,
  `Existing(SessionId)`).
- `OperationDescriptor<K>`, `DiscoveryResult<D>`, `AgentDescriptor<A, R>`,
  `AttachRequest<D>`, `ResourceRequest<D>`, `ResourceResult<D>`,
  `SubmitRequest<D>`, `InvokeRequest<D>`, `InteractionResponse<A>`,
  `SteerRequest<D>`, `StreamInputRequest<D>`, `TransferRequest<D>`,
  `Request<D>`, `Response<D>`, `Event<D>`, `Frame<D>`.
- `ToolObservation<I, C, P, R>` with `Requested(C)`, `Started(I)`,
  `Progress { id, detail: P }`, `Settled { id, result: R }`.
- `Observed<T>`, `InteractionOpened<Q>`, `InteractionEvent<Q>`,
  `ActivitySet<A>`, `ExecutionObservation<A>`,
  `ExecutionObservationPayload<A>`, `ExtensionEvent<R>`, `InputChunk<P>`.
- `View<D>`, `ValidatedView<D>`, `ViewOutcome<D>`,
  `PresentationLimits`/`PresentationError` without component-specific
  `max_samples` or series checks.

### Retained protocol-owned types

`Principal`, `Scope`, `StandardScope`, `CapabilitySet`,
`StandardCapability`, `AdvertisedCapability`, `Attachment`,
`ExecutionLifecycle`, `ExecutionOutcome`, `ExecutionObservation`
(lifecycle/unknown state), `SteeringState`, `SteeringUpdate`,
`OperationContractId`, `OperationOutput`, `ProtocolError`, standard error
codes, wire version and frame kinds, and extension content/interactions.

## Associated types and justification

Each associated type corresponds to one application value carried by a
protocol frame:

- `Agent`/`AgentId`: discovery representation and stable agent identity.
- `Resource`/`ResourceKind`: application resource identity and operation
  applicability.
- `SessionTarget`: creation target; a session may target a service, not an
  agent.
- `MessageId`/`Message`/`MessageEvent`/`Content`/`ContentPart`: submitted
  work, streaming input correlation, resource projection and incremental
  observations.
- `ToolCallId`/`ToolCall`/`ToolProgress`/`ToolResult`: observable tool
  lifecycle data, including structured progress.
- `Reasoning`, `Usage`, `Activity`: public observations that RAEP correlates
  and orders but never interprets.
- `InteractionRequest`/`InteractionAnswer`: pending challenge and reply, with
  mandatory `accepts`.
- `Presentation`: root of the semantic view vocabulary, with mandatory
  validation and operation-reference reporting.

The `DomainValue` convenience bound requires `Clone`, `PartialEq`,
`Serialize`, `DeserializeOwned`, `Send`, `Sync` and `'static`. Only `Resource`
additionally requires `Eq + Hash + Ord` because it is part of the stable
operation key. No domain associated type requires `Default`, `Debug` or
`JsonSchema` merely to communicate. `DomainSchema` is an opt-in capability used
only by `StandardFrameKind::payload_schema<D>()` and the reference generator;
wire `Debug` is implemented structurally and redacted without imposing `D: Debug` or serializing domain values.

### Bounds matrix (GD-R01)

| Bound | Real consumer / evidence | Removal consequence |
| --- | --- | --- |
| `Clone` | D-generic `Request<D>`, `Response<D>`, `Event<D>`, `Frame<D>`, `JournalEntry<D>`, pending/submission records, delivery replay and idempotent admission | Protocol cannot retain, replay or reproject an observation or request |
| `Debug` | Not a `DomainValue` bound. Wire types implement structural, redacted, bounded `Debug` diagnostics showing discriminants and safe protocol metadata only; opaque domain values are never serialized or formatted. A domain can omit `Debug` and still communicate. |
| `PartialEq` | `raep-client` duplicate conflict detection (`StreamTracker::accept` compares retained `Envelope<Event<D>>`), journal/pending equality and tests | Cannot distinguish a duplicate from a conflicting redelivery |
| `Serialize` / `DeserializeOwned` | Wire encoding/decoding for `Envelope<Event<D>>` and request/response enums; durable journal snapshots | No wire or recovery representation |
| `JsonSchema` | Not a `DomainValue` bound. The opt-in `raep_types::DomainSchema` is required only by `StandardFrameKind::payload_schema<D>` and schema generation; a communicating domain need not implement it. |
| `Send` | Tokio workers, boxed `RuntimeFuture`s, Axum handlers and journal futures carry frames/values across awaits | Futures are not `Send` |
| `Sync` | Shared `Arc<ProtocolServer<D>>`/Axum router state and `Mutex`-protected session/journal state | Empirical removal breaks `Send` futures in `raep-memory/src/journal/{close,contract}.rs` and `raep-server/src/{attach,bound}.rs` |
| `'static` | Boxed futures, trait objects, Axum state and spawned protocol tasks | Cannot be stored in protocol tasks/trait objects |
| `Resource: Eq + Hash + Ord` | `OperationKey<R>` is a `HashMap`/`BTreeMap` key in `raep-core/src/idempotency.rs` and `raep-memory/src/journal.rs` | Stable operation identity could not be indexed or ordered |

Categories of bounds (GD-R15): `Serialize`/`DeserializeOwned` are
transport-and-storage requirements; `Send`/`Sync`/`'static` are concurrency
requirements for async server/client/shared router state; `Clone` and
`PartialEq` are protocol semantics for delivery/replay/deduplication and
retained outcomes; `Resource: Eq + Hash + Ord` is the storage/key identity
requirement; `JsonSchema` is documentation/schema generation only (opt-in
`DomainSchema`); `Debug` is diagnostic convenience only (not in `DomainValue`).
Removing `Sync` was checked against the workspace and produces non-`Send`
futures in `raep-memory/src/journal/{close,contract}.rs` and
`raep-server/src/{attach,bound}.rs`; removing `Debug` from the old contract
produced derive errors on generic wire types, which is why wire `Debug` now uses
the serde-based diagnostic helper instead of imposing a domain bound.

### Domain method responsibilities (GD-R02)

`Domain` is a static vocabulary declaration: it holds no host state, does no
I/O and never grants authority. `agent_id`, `resource_kind` and
`session_target_resource` are pure projections. `*_resource_references` are
completeness-trust boundaries called on the exact request value before
admission/effects; RAEP authorizes every returned reference. `*_supported`
methods are pure negotiated-capability predicates called only by
`effects::check_negotiated` and the client, and never replace
`ProtocolServer::authorize`, admission or reservation. `interaction_answer_route`
only selects the port (`Application` or `ClientTools`) after the ledger has
accepted the answer for the original challenge. Presentation validation and
operation reporting live in `PresentationVocabulary`; interaction compatibility
lives in `InteractionChallenge`. ADR-0031 documents the pending Block 3
reconciliation.

## Responsibility map

| RAEP owns | Domain owns |
| --- | --- |
| frame/envelope kinds, correlation, authority, admission, lifecycle, ordering, replay, ACK, retention, recovery, idempotency, limits | meaning, structure, compatibility and semantic validation of domain values |
| view identity, revision, resource correlation, overall byte/string/item bounds, delivery/replay, exact operation-reference authorization | presentation vocabulary and its validation; operation references contained in it |
| interaction identity, expiry, claim-once, authority, correlation, mandatory call to `accepts` | challenge/answer vocabulary and `accepts` semantics |
| protocol resource classes and extension resource mechanism | domain resource identity, applicability class and session target resource mapping |
| standard error categories | domain-specific failures inside domain values/contracts, never replacing standard categories |

## Dependencies and crate changes

- Added `raep-reference` (consumer/example crate, `publish = false`): depends on
  `raep-types` and `raep-client` (for the domain-side `MessageAssembler`),
  never on `raep-server`, `raep-http`, `raep-net`, `raep-memory` or
  `raep-ports`. `scripts/check_dependencies.py` forbids production protocol
  crates from depending on it; dev-dependencies are test-only.
- `raep-types`: `Domain`, `DomainValue`, `InteractionChallenge`,
  `PresentationVocabulary`, `InteractionRoute`; generic presentation and wire
  types; removed concrete vocabulary files.
- `raep-core`: `OperationKey<R>`, `Reservation<R>`, `Admission<'a, V, R>`,
  `IdempotencyRegistry<V, R>`.
- `raep-ports`: all ports and journal types parameterized by `D: Domain`
  (`InvocationContext<R>`, `Authorizer<R>`, `ScopeCheck<R>`).
- `raep-memory`: `MemoryJournal<D>`, `MemoryAuthorizer<R>`.
- `raep-server`: `ProtocolServer<D>`, `RuntimeBinding<D>`,
  `OperationRegistry<D>`, `Session<D>`, `SessionDelivery<D>`,
  `AdmissionPipeline<D>`, `CreateScopeAdmin<D>`, generic observation and
  reservation owners.
- `raep-transport`: codec methods generic over `D`; no domain knowledge.
- `raep-client`: `Carrier<D>`, `Client<D, C>`, `Processed<D>`,
  `StreamTracker<D>`, `ViewProjection<D>`, `Unanswered<D>`.
- `raep-http`, `raep-net`: generic over `D`; `AllowAll` authorizes any domain
  resource; `NetworkCarrier<D>`.
- `raep-conformance`: reference runtime implements ports for `ReferenceDomain`;
  added the second `ServiceDomain` test suite and two-domain schema proof.
- `example/project`, `benches`: migrated to `ReferenceDomain`; assembly tests
  live in `raep-conformance/tests/message_assembly.rs`.
- `scripts/check_dependencies.py`: forbids `raep-reference` in every production
  protocol crate and checks the reference crate's own allowed edges.

## Consequences

### Wire and schemas

This is an intentionally breaking wire/API change under the existing wire
version `2.0` (no new version was invented):

- Agent descriptors become `{"agent": <domain agent>, "resources": [...]}`
  instead of fixed `id`/`name`/`description` fields.
- `SessionTarget::ScopedCreate` uses `target` instead of `agent`.
- `ResourceRef::Agent`/`Message` are domain values under `domain`.
- Domain message, tool, reasoning, usage, activity, interaction and
  presentation payloads are selected by the concrete `Domain`; `schemas.json`
  is generated from `ReferenceDomain` and carries an explicit root `$comment`
  saying it is not a universal domain schema. Another domain generates a
  different schema through the same protocol mechanism. Hello/Negotiate/Welcome
  are domain-neutral, so an old/other-domain peer can complete negotiation
  before failing to decode a domain payload; no profile negotiation was added.
- `ValidatedView::operations()` returns `OperationReference<D::Resource>` values
  (contract plus exact target resource), and `View<D>` validation delegates
  component semantics to `Domain::Presentation`. The registry checks
  applicability against each reference's target resource; the server checks
  session ownership and authorization for that exact resource on both live and
  projected views, without substituting a later invocation authority.

Code and documentation state these consequences explicitly; no legacy
presentation or message representation is kept inside RAEP.

### North/Norte consequences (not changed by this ADR)

North and Norte are outside this RAEP-only intervention. They will need a
`Domain` implementation that maps their native resources/messages/tools/
reasoning/usage/activity/presentation types and implements the typed
validation/resource-reference/capability boundaries. Their existing
`Component` presentation vocabulary can live in their domain; RAEP no longer
knows it. No North repository was modified.

## Alternatives considered

- Keep RAEP's assistant vocabulary as a default domain: rejected because it
  violates domain ownership and keeps concrete wire shapes in the protocol.
- Use `serde_json::Value` for domain fields: rejected because it erases type
  safety and shifts validation to strings/ad-hoc JSON.
- Let hosts skip presentation validation: rejected because operation references
  and view bounds are security guarantees. `ValidatedView` makes the call
  mandatory.
- Keep `MessageAssembler` in `raep-client`: rejected because assembly
  interprets domain content parts; the client now owns only generic delivery
  and the reference domain owns its assembler.

## Verification

Commands run from the repository root (never `scripts/verify.sh` locally):

- `cargo test --workspace --all-features --no-fail-fast`
- `cargo test --workspace --no-default-features --no-fail-fast`
- `cargo clippy --workspace --all-targets --all-features --locked -- -D warnings`
- `cargo fmt --all -- --check`
- `python3 scripts/check_sources.py`
- `python3 scripts/check_dependencies.py --self-test`
- `cargo run --locked -p raep-types --example reference -- --check`
- `python3 validate.py` and `python3 scripts/check_links.py`

Primary evidence paths:

- `raep-conformance/tests/generic_domain.rs`,
  `generic_domain/protocol.rs`, `generic_domain/presentation.rs`,
  `generic_domain/client.rs`, `generic_domain/identity.rs`,
  `generic_domain/e2e.rs`, `service_domain/`: second domain without agents,
  distinct widget vocabulary, mandatory validation, operation
  registry/applicability checks with exact target resources, two-domain schema
  separation, generic resource identity/fingerprints/journal recovery,
  reference-domain client, and a full real `Client<ServiceDomain>` +
  WebSocket + `ProtocolServer<ServiceDomain>` journey with admission,
  execution, activities, observations, custom interaction, reconnect replay
  and settlement.
- `raep-conformance/tests/external_consumer/`: standalone Cargo consumer whose
  normal dependencies are only `raep-client`, `raep-net` and a concrete
  `service-domain`. It builds requests through `raep_client::types`, validates
  a presented view, processes an observation in-process, and in `tests/transport.rs`
  connects through `NetworkCarrier` to a real loopback server, negotiates,
  attaches, invokes an operation, submits, reconnects, processes replay and
  confirms observations. Dev-dependencies host the ephemeral server only; the
  consumer does not use conformance helpers or `ReferenceDomain`.
- `raep-types/tests/domain.rs`: bare domain marker without extra derives and
  explicit version-compatibility policy; `tests/minimal_domain.rs`: minimal
  domain with unit associated values and no AI/presentation vocabulary.
- `raep-conformance/tests/generic_domain/identity.rs` and
  `identity_version.rs`: generic resource equality/hash/order, canonical
  fingerprints, journal recovery, cross-domain rejection and domain-version
  separation in fingerprints and persisted state.
- `raep-conformance/tests/generic_domain/negotiation.rs` and
  `client.rs`: domain identity compatibility and rejection before connection
  or after Hello.
- `raep-reference/tests/domain.rs`: nested reference extraction and routes.
- `raep-server/src/effects/tests/defective.rs`: deliberately defective domain
  demonstrating the documented extraction trust boundary.
- `raep-conformance/tests/presentation.rs`: reference-domain view projection,
  revision conflict, operation registry and operation authority separation.
- `raep-types/tests/profiles/view_decode.rs`,
  `profiles/view_limits.rs`: reference vocabulary decoding, limits and
  fallback behavior through the generic boundary.
- `raep-conformance/tests/message_assembly.rs`: reference-domain assembly
  behavior preserved after leaving `raep-client`.
- Existing conformance suites (`independent_interop`, `scenarios`,
  `runtime_composition`, `runtime_execution`, `runtime_receipts`,
  `operation_recovery`, `durable_process_restart`, `submission_supervision`,
  `black_box`, `storage_conformance`, `spec_validation`, `vectors`): full
  mechanism preservation over `ReferenceDomain`.
