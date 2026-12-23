# ADR-0031 - Block 3 reconciliation with the generic domain

**Status:** pending integration (Block 3 remains unmerged and unchanged)

## Context

Block 3 is the candidate branch `fix/block3-delivery-authorization` at
`a7222fecc44e057b3ec0d9f87e596013597cedd4`, based on main
`5c42b87a85cf28968bc4d3cbe611d9690a373d70`. It does not modify `raep-types`
or `Presentation`, but it changes admission, authority, idempotency, journal,
observation and delivery behavior. ADR-0030 generalized those same areas over
`Domain`.

The Block 3 branch and its tests are preserved untouched. The generic branch
does not merge, rebase or realign them.

## Semantic intersections

1. **Runtime/operation contract**
   - `raep-ports/src/runtime/operation.rs` (new): `OperationSpec`,
     `OperationHandler::invoke`, `OperationHandler::reconcile`.
   - `raep-ports/src/runtime.rs`, `raep-ports/src/runtime/error.rs`:
     operation invocation/reconciliation and typed runtime errors.
   - Generic adaptation: `OperationSpec<D>::descriptor()` returns
     `OperationDescriptor<D::ResourceKind>`; `OperationHandler<D>` receives
     `&InvocationContext<D::Resource>` and `&ResourceRef<D::Resource>` for
     both `invoke` and `reconcile`.
2. **Operation registry and dispatch**
   - `raep-server/src/operations.rs`,
     `raep-server/src/operations/dispatch.rs`,
     `raep-server/src/delivery_authority.rs`,
     `raep-server/src/delivery_dispatch.rs`,
     `raep-server/src/dispatch.rs`,
     `raep-server/src/effects.rs`,
     `raep-server/src/effects/retained.rs`.
   - Preserve retained host results, `register_reconciled`, reconciliation on
     retry, delivery authorization at handoff (`finish_invocation_delivery`,
     `invocation_delivery_authority`, `check_invocation_delivery`,
     `authorize_invocation_delivery`, `dispatch_ordered_with_delivery`) and
     the rule that a revoked invocation/replay never discloses the result.
   - Generic adaptation: every owner is `ProtocolServer<D>`,
     `AdmittedOperation<D>`, `ReservationOwner<D>` or `OperationRegistry<D>`;
     keys are `OperationKey<D::Resource>`, responses are `Response<D>` and
     limits are `ReplyLimit<D>`.
3. **Admission, receipts and recovery**
   - `raep-server/src/admission.rs`, `bound.rs`, `reservation.rs`,
     `reservation/settlement.rs`, `attach.rs`, `recovery.rs`.
   - Preserve `OperationReceipt<D>`, prepared submissions, retained outcomes,
     failure-category classification and the exact settlement rules.
4. **HTTP and WebSocket carriers**
   - `raep-http/src/commands.rs`, `raep-http/src/websocket.rs`,
     `raep-http/src/websocket/admission.rs`.
   - Preserve generic `Shared<D, A, U>` and `Owner<D, A, U>` while keeping the
     Block 3 delivery path and its `Authorizer<D::Resource>` bounds.
5. **Block 3 tests**
   - `raep-server/tests/authorized_delivery.rs::revoked_invocation_and_replay_do_not_disclose_the_result`.
   - `raep-server/tests/authorized_delivery/pending.rs::pending_reconciled_invocation_reconciles_on_retry_instead_of_caching_rejection`.
   - Any additional Block 3 tests must be ported without deleting assertions or
     changing deadlines to keep them green.

## Verification obligations before integration

1. Port/rebase Block 3 onto the generic branch without modifying the
   `Raep-block3` worktree or its branch.
2. Update Block 3 code to generic types and reference-domain imports
   (`ReferenceDomain`, `ReferenceResource`, `InvocationContext<ReferenceResource>`,
   `OperationKey<ReferenceResource>`, `Response<ReferenceDomain>`,
   `OperationDescriptor<ReferenceResourceKind>`).
3. Run every Block 3 test verbatim in behavior, including authorization after
   revocation, host-reconciled results, pending reconciliation and retained
   error categories.
4. Exercise the generic `ServiceDomain` end-to-end path and the external
   consumer fixture again after reconciliation.
5. Run:
   - `cargo test --workspace --all-features --no-fail-fast`
   - `cargo test --workspace --no-default-features --no-fail-fast`
   - `cargo clippy --workspace --all-targets --all-features --locked -- -D warnings`
   - `cargo clippy --workspace --all-targets --no-default-features --locked -- -D warnings`
   - `cargo fmt --all -- --check`
   - `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features --locked`
   - `cargo run --locked -p raep-types --example reference -- --check`
   - `python3 scripts/check_sources.py`
   - `python3 scripts/check_dependencies.py --self-test`
   - `python3 validate.py`
   - `python3 scripts/check_links.py`
   - external consumer test under
     `raep-conformance/tests/external_consumer`
6. Do not merge or release until the resulting exact SHA receives the required
   independent review and CI.

## Consequences until reconciliation

- The generic branch and Block 3 are separate candidates.
- Block 3 CI evidence remains valid only for `a7222fe`, not for the generic
  branch.
- No Block 3 behavior is claimed as verified on the generic branch yet.
