# ADR-0031 - Block 3 reconciliation with the generic domain

**Status:** pending integration (Block 3 remains unmerged and unchanged)
**Preserved candidate:** `fix/block3-delivery-authorization` at
`a7222fecc44e057b3ec0d9f87e596013597cedd4` (base main
`5c42b87a85cf28968bc4d3cbe611d9690a373d70`)
**Generic branch:** `feat/generic-domain-architecture`

## Context

Block 3 does not modify `raep-types` or `Presentation`, but it changes
admission, authority, idempotency, journal, observation and delivery. ADR-0030
generalized those same mechanisms over `Domain`. The two candidates must not
be merged now, and their semantic guarantees must not be lost when Block 3 is
ported later.

The Block 3 branch and its worktree remain untouched by this work.

## Semantic intersections and required adaptation

### 1. Invocation handoff authority

Block 3 adds `InvocationDelivery` and the handoff reauthorization path:

- `raep-server/src/delivery_authority.rs`
  - `InvocationDelivery`
  - `ProtocolServer::finish_invocation_delivery`
  - `ProtocolServer::invocation_delivery_authority`
  - `ProtocolServer::check_invocation_delivery`
  - `ProtocolServer::authorize_invocation_delivery`
- `raep-server/src/delivery_dispatch.rs`
  - `ProtocolServer::dispatch_ordered_with_delivery`
- `raep-server/src/dispatch.rs`
  - `dispatch` must still delegate to the delivery-aware dispatch.
  - `dispatch_request` and `require_mode` are shared with the handoff path.
- `raep-http/src/commands.rs`
  - POST commands use `dispatch_ordered_with_delivery` and
    `check_invocation_delivery` before encoding a reply.
- `raep-http/src/websocket.rs` and `websocket/admission.rs`
  - queued completion retains `delivery: Option<InvocationDelivery>` and
    rechecks it in `Owner::complete` immediately before handoff.

Generic port obligations:

- Keep `ProtocolServer<D>`, `Envelope<Request<D>>`,
  `Envelope<Response<D>>`, `Authorizer<D::Resource>` and
  `ScopeCheck<D::Resource>` (B3 writes these without `D`).
- `InvocationDelivery` must remain opaque and must contain the exact
  attachment, resource, contract and controller-required policy so the generic
  `require_bound_resource` and `require_mode` checks apply to `D::Resource`.
- Preserve all checks in order: validate connection, authorize, lookup binding,
  verify the exact resource belongs to the session, authorize again, validate
  connection, verify live attachment generation and controller mode.
- A revoked or expired invocation/replay must not disclose the result, even if
  the result was already computed or queued.

### 2. Retained host results and reconciliation

Block 3 adds a second admission outcome for host-owned retained results:

- `raep-ports/src/runtime/operation.rs`
  - `OperationHandler::reconcile`
- `raep-ports/src/runtime/error.rs`
  - `RetainedResultState` (`Pending`, `Expired`, `Failed`, `Cancelled`,
    `Indeterminate`, `NotRetained`)
  - `RuntimeError::ResultUnavailable { state }`
  - `RuntimeError::recovery()` mapping
- `raep-server/src/effects/retained.rs`
  - `EffectFailure::retained_state`
- `raep-server/src/effects.rs`
  - `EffectFailure::Pending`
  - `reconcile_invocation`
- `raep-server/src/operations.rs` and `operations/dispatch.rs`
  - `OperationHandler::reconcile` path
  - `OperationRegistry::reconcile`
  - `OperationRegistry::register_reconciled`
  - `OperationRegistry::reconciles`
- `raep-server/src/bound.rs`
  - `reconcile` refusal with a durable journal
  - `AdmissionResult::Reconcile`
  - `reconcile` flag passed to `AdmittedOperation::settle`
- `raep-server/src/admission.rs`
  - `Decision::Reconcile(OperationReceipt)`
  - private `RecordedResponse { Cached(Box<Response>), Reconcile }`
  - `AdmissionPipeline::settle_reconciled`
- `raep-server/src/reservation.rs`
  - `AdmissionResult::Reconcile(OperationReceipt)`

Generic port obligations:

- `OperationSpec<D>::descriptor()` returns
  `OperationDescriptor<D::ResourceKind>`;
  `OperationHandler<D>` receives `InvocationContext<D::Resource>` and
  `ResourceRef<D::Resource>` in both `invoke` and `reconcile`.
- `AdmissionPipeline<D>` must parameterize its idempotency registry over
  `RecordedResponse<D>` (not directly `Response<D>`), preserving the
  distinction between cached responses and reconciliation-only receipts.
- `Decision<D>::Reconcile(OperationReceipt<D>)` and
  `AdmissionResult<D>::Reconcile(OperationReceipt<D>)` must survive the
  generic reservation/submission paths without caching a host result or
  repeating its effect.
- `EffectFailure::into_response::<D>()` must preserve `Pending`, `Rejected`
  and `Indeterminate` distinctly. `RuntimeError::ResultUnavailable` must map to
  the same standard protocol categories as Block 3:
  `Pending -> InvalidPrecondition`, `Expired -> ReplayUnavailable`,
  `Failed -> BackendFailure`, `Cancelled -> Cancelled`,
  `Indeterminate -> Indeterminate`, `NotRetained -> Unsupported`.
- Baseline reconciliation remains gated by the host's registration and by the
  Block 3 rule that a reconciling operation does not use a durable journal
  unless explicitly supported. Do not add an implicit durable recovery mode.
- RAEP must not retain a second copy of a host result that could be replayed
  after the host revoked availability or expired retention. The host remains
  the single authority for retained result availability; RAEP only reconciles
  through the registered port and maps its typed state.

Block 3 tests that must be ported and kept:

- `raep-server/tests/authorized_delivery.rs::revoked_invocation_and_replay_do_not_disclose_the_result`
- `raep-server/tests/authorized_delivery/pending.rs::pending_reconciled_invocation_reconciles_on_retry_instead_of_caching_rejection`
- `raep-server/src/effects/tests.rs::retained_result_states_map_to_distinct_categories_and_recovery`

### 3. Admission, receipts and settlement

Block 3 changes:

- `raep-server/src/admission.rs`: `OperationReceipt<D>` is
  `OperationReceipt<D>` with `OperationKey<D::Resource>`; `Decision<D>` gains
  `Reconcile`; `AdmissionPipeline<D>` retains `RecordedResponse<D>`.
- `raep-server/src/bound.rs`: `dispatch_bound` computes the initial descriptor,
  rejects `reconcile && journal.is_some()`, handles `AdmissionResult::Reconcile`,
  and settles with the `reconcile` flag.
- `raep-server/src/reservation/settlement.rs`: `AdmittedOperation<D>::settle`
  takes the reconcile flag; `Pending` outcome; `settle_reconciled`.
- `raep-server/src/attach.rs`: `EffectFailure::Pending` is a definite
  rejection for Create receipts, same as `Rejected` (not indeterminate).

Generic obligations:

- Preserve `OperationReceipt<D>` and `ReplyLimit<D>` generic parameters.
- Verify `OperationReceipt::new` fingerprints include the domain identity and
  the exact `ResourceRef<D::Resource>` (ADR-0032 / GD-R17).
- Keep `EffectFailure::Rejected`, `Indeterminate` and `Pending` distinct
  through all carrier paths.
- Verify `MemoryJournal<D>` and the conformance durable fixture continue to
  validate domain identity on recovered entries and pending work (GD-R21).

### 4. HTTP/WebSocket carrier path

Block 3 adds:

- `raep-http/src/commands.rs`: delivery-aware dispatch and post-queue
  reauthorization.
- `raep-http/src/websocket.rs`: `Completion.delivery`, recheck in
  `Owner::complete`.
- `raep-http/src/websocket/admission.rs`: delivery-aware dispatch inside
  queued command tasks.

Generic obligations:

- Keep `Shared<D, A, U>` and `Owner<D, A, U>` and the exact `Authorizer<D::Resource>`
  bounds.
- Preserve `AdmissionBarrier` release points and no-lock-across-await rules.
- Recheck delivery before frame handoff after any carrier queuing; a stale
  binding must replace the answer with a correlated rejection instead of
  leaking the result.

### 5. Reconnect, takeover, replay and recovery

- Reconnect creates a fresh negotiated connection and therefore reruns domain
  identity compatibility (ADR-0032).
- Takeover remains governed by `AttachmentSet` and `require_mode`; Block 3's
  delivery rechecks must observe the same generation and controller rules.
- Replay must continue to reauthorize at delivery and must not disclose a
  result after revocation or expiry.
- Recovery must preserve the journal's `DomainIdentity` validation and must
  not re-enable implicit durable recovery for reconciling operations.

## Verification obligations before integration

1. Port Block 3 onto a branch based on the final generic candidate without
   modifying `Raep-block3` or its branch.
2. Update all Block 3 code to generic types:
   - `OperationSpec<D>`, `OperationHandler<D>`, `InvocationContext<D::Resource>`,
     `ResourceRef<D::Resource>`
   - `ProtocolServer<D>`, `Session<D>`, `OperationReceipt<D>`,
     `Response<D>`, `Request<D>`, `OperationKey<D::Resource>`
   - `Shared<D, A, U>`, `Owner<D, A, U>`, `Completion<D>`
3. Keep every Block 3 test and assertion, including the three named tests
   above; update their imports to `ReferenceDomain` only as a test vocabulary.
4. Re-run the complete generic verification matrix, including:
   - `cargo test --workspace --all-features --no-fail-fast`
   - `cargo test --workspace --no-default-features --no-fail-fast`
   - both strict Clippy profiles
   - formatting, rustdoc `-D warnings`, MSRV
   - `cargo deny`, `cargo machete`
   - `python3 scripts/check_sources.py`,
     `python3 scripts/check_dependencies.py --self-test`
   - `cargo run --locked -p raep-types --example reference -- --check`
   - `.venv/bin/python validate.py`, `.venv/bin/python scripts/check_links.py`
   - the external consumer fixture and `generic_domain` end-to-end journey
5. Add a Block 3 reconciliation test for `ServiceDomain` or `ReferenceDomain`
   proving that a revoked invocation/replay does not disclose its result after
   the generic port.
6. Do not merge or release until Jean authorizes the resulting wire version
   decision, the exact SHA has independent review and the hosted CI is green.

## Current status

- Block 3 remains unmerged, unrebased and untouched at `a7222fe`.
- No Block 3 guarantee is claimed as verified on the generic branch yet.
- The generic candidate has its own local verification; independent review and
  hosted CI remain pending.
