//! Reauthorize invocation responses at the server's response handoff.

use crate::{
    connection::ConnectionContext, dispatch::RequestClock, server::ProtocolServer, ServerError,
};
use raep_ports::Authorizer;
use raep_types::{AttachmentId, Request, Response};

/// Opaque invocation binding to recheck before handing a response to a carrier.
pub struct InvocationDelivery {
    attachment: AttachmentId,
    check: raep_ports::ScopeCheck,
    controller_required: bool,
}

impl ProtocolServer {
    pub(crate) async fn finish_invocation_delivery<A: Authorizer + Sync>(
        &self,
        authorizer: &A,
        connection: &ConnectionContext,
        delivery: Option<InvocationDelivery>,
        clock: &RequestClock,
        result: Result<Response, ServerError>,
    ) -> Result<Response, ServerError> {
        match (result, delivery) {
            (Ok(response), Some(authority)) => {
                self.authorize_invocation_delivery(authorizer, connection, &authority, clock)
                    .await?;
                Ok(response)
            }
            (result, _) => result,
        }
    }
    /// Capture the binding of an invocation before dispatch. This grants no access.
    #[must_use]
    pub fn invocation_delivery_authority(&self, request: &Request) -> Option<InvocationDelivery> {
        let Request::Invoke(input) = request else {
            return None;
        };
        let descriptor = self.runtime.operations().get(&input.contract)?;
        Some(InvocationDelivery {
            attachment: input.attachment.clone(),
            check: raep_ports::ScopeCheck {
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
    pub async fn check_invocation_delivery<A: Authorizer + Sync>(
        &self,
        authorizer: &A,
        connection: &ConnectionContext,
        delivery: &InvocationDelivery,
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

    pub(crate) async fn authorize_invocation_delivery<A: Authorizer + Sync>(
        &self,
        authorizer: &A,
        connection: &ConnectionContext,
        delivery: &InvocationDelivery,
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
        if delivery.controller_required && mode != raep_types::AttachMode::Controller {
            return Err(ServerError::NotAuthorizedAttachment);
        }
        Ok(())
    }
}
