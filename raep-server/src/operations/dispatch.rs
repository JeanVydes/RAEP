//! Validate and dispatch an invocation or a read-only reconciliation.
use super::{
    bounded, ControllerWindow, DispatchResult, InvocationContext, OperationError, OperationRegistry,
};
use crate::request_policy::requires_controller;
use raep_types::{Domain, InvocationMode, InvocationOutcome, InvokeRequest};

impl<D: Domain> OperationRegistry<D> {
    /// Called only by the authenticated and admitted dispatcher.
    pub(crate) async fn invoke(
        &self,
        ctx: &InvocationContext<D::Resource>,
        request: &InvokeRequest<D>,
        controller: impl FnOnce() -> ControllerWindow<D>,
    ) -> DispatchResult {
        self.dispatch(ctx, request, Some(controller), false).await
    }

    pub(crate) async fn reconcile(
        &self,
        ctx: &InvocationContext<D::Resource>,
        request: &InvokeRequest<D>,
    ) -> DispatchResult {
        self.dispatch(ctx, request, None::<fn() -> ControllerWindow<D>>, true)
            .await
    }

    async fn dispatch(
        &self,
        ctx: &InvocationContext<D::Resource>,
        request: &InvokeRequest<D>,
        controller: Option<impl FnOnce() -> ControllerWindow<D>>,
        reconcile: bool,
    ) -> DispatchResult {
        let entry = self.applicable(&request.contract, &request.resource, ctx.negotiated())?;
        if reconcile && !entry.reconcile {
            return Err(OperationError::Runtime(
                raep_ports::RuntimeError::Unsupported,
            ));
        }
        let descriptor = &entry.descriptor;
        if ctx.invocation() != &request.invocation
            || ctx.key().resource() != &request.resource
            || !bounded(&request.input, self.max_payload_bytes)
            || !entry.input.is_valid(&request.input)
        {
            return Err(OperationError::Input);
        }
        // Only a non-retryable Invoke is known to be fresh at this boundary.
        // A stable-key retry may be reconciling an earlier uncertain effect.
        let guarded = requires_controller(descriptor)
            && descriptor.idempotency == raep_types::Idempotency::None;
        let outcome = entry
            .handler
            .call(
                ctx,
                &request.resource,
                request.input.clone(),
                if guarded && !reconcile {
                    controller.map(|open| open())
                } else {
                    None
                },
                reconcile,
            )
            .await?;
        match (&descriptor.mode, &outcome) {
            (InvocationMode::Immediate, InvocationOutcome::Returned(value)) => {
                self.validate_output(&descriptor.id, value)?
            }
            (InvocationMode::Asynchronous, InvocationOutcome::Started(_)) => {}
            _ => return Err(OperationError::Output),
        }
        Ok(outcome)
    }
}
