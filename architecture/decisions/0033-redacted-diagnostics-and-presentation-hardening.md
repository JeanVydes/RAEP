# ADR-0033 - Redacted diagnostics and presentation hardening

**Status:** accepted in code; independent review pending
**Wire version:** remains RAEP `2.0` (version change is reserved to Jean)

## Context

The generic presentation contract stores operation references, but the
diagnostic `Debug` implementation must not become a confidentiality leak, and
view validation must not repeat domain work or apply structural limits
incorrectly when `root` and `fallback` both exist.

## Decisions

### 1. Structural, redacted, bounded Debug (GD-R23)

- `Debug` is not a bound of `DomainValue`.
- RAEP never serializes domain values to produce diagnostics.
- Generic protocol values implement `Debug` structurally:
  - protocol-owned identities, revisions, contract names, resource variants
    and safe metadata may be displayed;
  - opaque domain values are displayed as fixed redacted placeholders such as
    `<domain message>`, `<domain presentation>` or `<redacted>`;
  - protocol-owned JSON payloads (`InvokeRequest::input`, operation outputs,
    extension payloads, transfer bytes) are not printed;
  - raw domain `Debug` implementations are never called by RAEP's protocol
    diagnostics.
- `raep-types/src/domain.rs` no longer contains `debug_serialized`.
  The generic request/response/event/frame, payload, view and `raep-ports`
  journal/pending/ledger types have explicit safe `Debug` implementations.
- `raep-ports/tests/debug_redaction.rs` uses a `Secret` domain value whose
  `Debug` prints a marker and whose serde representation contains a secret.
  It asserts the wire contains the value while `Debug` of requests, responses,
  frames, events, views, validated views, operation references, journal entries,
  pending executions/submissions, reservations and interaction ledgers never
  contains the wire value or the domain `Debug` marker.

### 2. Single presentation reference extraction (GD-R25)

- `ValidatedView<D>` has private fields `view` and `operations`.
- `ValidatedView::new` validates the shell and domain, extracts operation
  references exactly once from `root` and `fallback`, and stores them.
- `ValidatedView::operations()` returns the immutable slice; it never calls the
  domain again.
- `OperationRegistry::validate_view` checks existence, version, negotiated
  capabilities and resource-kind applicability over that same slice.
- `ProtocolServer::authorized_view` checks session binding and caller authority
  over the same slice.
- No cache registry or second operation database was added. A later invocation
  still performs its own authorization and admission.

### 3. Aggregate presentation limits (GD-R26)

- `PresentationLimits` semantics are explicit:
  - `max_nodes`: aggregate across the complete view (`root` + `fallback`).
  - `max_depth`: per presentation tree; root and fallback each start at depth 1.
  - `max_string_chars`: per string.
  - `max_items`: per collection.
  - `max_bytes`: complete serialized view, including metadata and fallback.
- `PresentationBudget` is created once by `View::validate` and shared by
  `root.validate(limits, &mut budget)` and
  `fallback.validate(limits, &mut budget)`.
- `LimitWriter` enforces `max_bytes` (and metadata character bounds)
  incrementally, aborting before a full serialized view is allocated.
- `ValidatedView::new` rejects more than `limits.max_nodes` operation
  references with `PresentationError::TooManyNodes`, bounding extraction
  cardinality even for a domain that emits too many references.
- Tests:
  - `raep-types/tests/profiles/view_limits.rs::root_and_fallback_share_one_aggregate_node_budget`
  - `raep-types/tests/minimal_domain.rs::operation_reference_cardinality_is_bounded_by_max_nodes`
  - existing `view_limits` and `view_decode` suites.

### 4. External consumer in CI (GD-R27)

- `scripts/verify.sh` runs the standalone fixture:
  `raep-conformance/tests/external_consumer`
  with `CARGO_TARGET_DIR="$PWD/target/external-consumer"` and `--locked`.
- `scripts/check_external_consumer.py` verifies that its direct normal
  dependencies are exactly `raep-client`, `raep-net` and `service-domain`, and
  that the normal dependency graph contains no server, storage, conformance or
  reference-domain package.
- The fixture's consumer code imports only `raep_client::types` and its domain;
  `raep-net` is an explicit transport dependency. Dev-dependencies host the
  loopback server used by the integration test.

### 5. Domain identity compatibility (GD-R24)

- `Domain::compatible_with` now has an exact name+version default.
- Overriding it is an explicit semantic compatibility decision; production
  reference/service domains use exact equality.
- ADR-0032 documents the bidirectional compatibility obligations and the
  recommendation to require exact equality until Jean decides the policy.
- `DomainIdentity` remains separate from `WIRE_VERSION`.

### 6. Wire version (GD-R28)

- No wire version change was made.
- No legacy fallback was added.
- The final decision remains reserved to Jean. The incompatibility is
  documented in ADR-0030 and ADR-0032 and is not hidden by negotiation.

## Consequences

- Diagnostics are safe for private payloads and no longer depend on domain
  `Debug` implementations.
- Presentation validation and authorization share one immutable reference set.
- `max_nodes` is an actual aggregate view limit; max bytes remains enforced
  incrementally.
- The external consumer property is enforced by hosted CI instead of a manual
  command.
- Independent review and the wire-version decision remain pending.
