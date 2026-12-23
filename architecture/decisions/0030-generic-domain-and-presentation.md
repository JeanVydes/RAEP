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
   `D::Presentation`. It has `validate(&self, &PresentationLimits)` and
   `operations() -> Vec<OperationContractId>`. `ValidatedView<D>` has private
   state and no `Deserialize`; every constructor calls `View::validate`, which
   always calls the domain validator for root and fallback before the server
   checks operation references against the registry and caller authority.
4. `InteractionChallenge` is the mandatory typed boundary on
   `D::InteractionRequest`; its `accepts(answer)` is the only compatibility
   check used by the interaction ledger. The domain also classifies its answer
   route (application or client tools) and supplies resource-reference and
   capability checks for its content vocabulary.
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

The `DomainValue` convenience bound requires only `Clone`, `Debug`,
`PartialEq`, Serde, JSON Schema, `Send`, `Sync` and `'static`. Only
`Resource` additionally requires `Eq + Hash + Ord` because it is part of the
stable operation key. No domain associated type requires `Default`.

## Responsibility map

| RAEP owns | Domain owns |
| --- | --- |
| frame/envelope kinds, correlation, authority, admission, lifecycle, ordering, replay, ACK, retention, recovery, idempotency, limits | meaning, structure, compatibility and semantic validation of domain values |
| view identity, revision, resource correlation, overall byte/string/item bounds, delivery/replay, exact operation-reference authorization | presentation vocabulary and its validation; operation references contained in it |
| interaction identity, expiry, claim-once, authority, correlation, mandatory call to `accepts` | challenge/answer vocabulary and `accepts` semantics |
| protocol resource classes and extension resource mechanism | domain resource identity, applicability class and session target resource mapping |
| standard error categories | domain-specific failures inside domain values/contracts, never replacing standard categories |

## Dependencies and crate changes

- Added `raep-reference` (consumer/example crate): depends on `raep-types` and
  `raep-client` (for the domain-side `MessageAssembler`), never on
  `raep-server`, `raep-http`, `raep-net`, `raep-memory` or `raep-ports`.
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
  is generated from `ReferenceDomain`, and another domain generates a
  different schema through the same protocol mechanism.
- `ValidatedView::operations()` returns owned contract IDs and `View<D>`
  validation delegates component semantics to `Domain::Presentation`.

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
  `service_domain/`: second domain without agents, distinct widget vocabulary,
  mandatory validation, operation registry/applicability checks, two-domain
  schema separation and end-to-end HTTP command path.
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
