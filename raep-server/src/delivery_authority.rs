//! Reauthorize invocation responses at the server's response handoff.

use crate::{
    connection::ConnectionContext, dispatch::RequestClock, server::ProtocolServer, ServerError,
};
use raep_ports::{Authorizer, ScopeCheck};
use raep_types::{AttachMode, AttachmentId, Domain, Request, Response};

/// Opaque invocation binding to recheck before handing a response to a carrier.
pub struct InvocationDelivery<D: Domain> {
    attachment: AttachmentId,
    check: ScopeCheck<D::Resource>,
    controller_required: bool,
}

impl<D: Domain> ProtocolServer<D> {
    pub(crate) async fn finish_invocation_delivery<A: Authorizer<D::Resource> + Sync>(
        &self,
        authorizer: &A,
        connection: &ConnectionContext,
        delivery: Option<&InvocationDelivery<D>>,
        clock: &RequestClock,
        result: Result<Response<D>, ServerError>,
    ) -> Result<Response<D>, ServerError> {
        match (result, delivery) {
            (Ok(response), Some(authority)) => {
                self.authorize_invocation_delivery(authorizer, connection, authority, clock)
                    .await?;
                Ok(response)
            }
            (result, _) => result,
        }
    }

    pub(crate) fn invocation_delivery_authority(
        &self,
        request: &Request<D>,
    ) -> Option<InvocationDelivery<D>> {
        let Request::Invoke(input) = request else {
            return None;
        };
        let descriptor = self.runtime.operations().get(&input.contract)?;
        Some(InvocationDelivery {
            attachment: input.attachment.clone(),
            check: ScopeCheck {
                scope: descriptor.scope.clone(),
                resource: input.resource.clone(),
                operation: Some(input.contract.clone()),
            },
            controller_required: crate::request_policy::requires_controller(descriptor),
        })
    }

    /// Recheck a response immediately before carrier handoff, including after queuing.
    ///
    /// # Errors
    /// Rejects expired connections, changed permissions and detached resources.
    pub async fn check_invocation_delivery<A: Authorizer<D::Resource> + Sync>(
        &self,
        authorizer: &A,
        connection: &ConnectionContext,
        delivery: &InvocationDelivery<D>,
        now_millis: i64,
    ) -> Result<(), ServerError> {
        self.authorize_invocation_delivery(
            authorizer,
            connection,
            delivery,
            &RequestClock::new(now_millis),
        )
        .await
    }

    pub(crate) async fn authorize_invocation_delivery<A: Authorizer<D::Resource> + Sync>(
        &self,
        authorizer: &A,
        connection: &ConnectionContext,
        delivery: &InvocationDelivery<D>,
        clock: &RequestClock,
    ) -> Result<(), ServerError> {
        self.validate_connection(connection, clock.now()?)?;
        self.authorize(authorizer, connection, &delivery.check)
            .await?;
        let (session, generation) = self.find_binding(connection, &delivery.attachment)?;
        self.require_bound_resource(connection, session.id(), &delivery.check.resource)
            .await?;
        self.authorize(authorizer, connection, &delivery.check)
            .await?;
        self.validate_connection(connection, clock.now()?)?;
        let state = session.state();
        let mode = state
            .attachments
            .mode_for_generation(&delivery.attachment, connection.principal(), generation)
            .ok_or(ServerError::NotAuthorizedAttachment)?;
        if delivery.controller_required && mode != AttachMode::Controller {
            return Err(ServerError::NotAuthorizedAttachment);
        }
        Ok(())
    }
}
