//! Per-attachment disclosure preserves the stream cursor. A consumer can
//! acknowledge a withheld position without seeing the hidden payload.

use raep_ports::{Authorizer, ScopeCheck};
use raep_types::{
    AttachMode, Envelope, Event, InteractionEvent, InteractionRequest, ResourceRef, Scope,
    SessionId, StandardCapability, StandardScope,
};

use crate::{connection::ConnectionContext, server::ProtocolServer, ServerError};

impl ProtocolServer {
    pub(crate) async fn project_event<A: Authorizer + Sync>(
        &self,
        authorizer: &A,
        connection: &ConnectionContext,
        session: &SessionId,
        mode: &AttachMode,
        event: Envelope<Event>,
    ) -> Result<Envelope<Event>, ServerError> {
        let support = connection.capabilities();
        let check = match &event.message {
            Event::Presentation(view) => {
                if !support.contains(StandardCapability::Presentation) {
                    return Ok(event.withheld());
                }
                ScopeCheck {
                    scope: Scope::Standard(StandardScope::Observe),
                    resource: view.resource.clone(),
                    operation: None,
                }
            }
            Event::Steering(steering) => {
                if !support.contains(StandardCapability::Steering) {
                    return Ok(event.withheld());
                }
                ScopeCheck {
                    scope: Scope::Standard(StandardScope::Observe),
                    resource: ResourceRef::Execution(steering.execution.clone()),
                    operation: None,
                }
            }
            Event::Interaction(observed) => {
                if !matches!(&observed.value,
                    InteractionEvent::Opened(opened) if matches!(&opened.request, InteractionRequest::ClientTool(_)))
                {
                    return Ok(event);
                }
                if *mode != AttachMode::Controller
                    || !support.contains(StandardCapability::ClientTools)
                {
                    return Ok(event.withheld());
                }
                ScopeCheck {
                    scope: Scope::Standard(StandardScope::Interact),
                    resource: ResourceRef::Session(session.clone()),
                    operation: None,
                }
            }
            Event::Extension(extension) => {
                if !support.contains_extension(&extension.name) {
                    return Ok(event.withheld());
                }
                ScopeCheck {
                    scope: Scope::Standard(StandardScope::Observe),
                    resource: extension.resource.clone(),
                    operation: None,
                }
            }
            Event::Execution(_)
            | Event::Message(_)
            | Event::Tool(_)
            | Event::Reasoning(_)
            | Event::Usage(_)
            | Event::OperationResult(_)
            | Event::Withheld(_) => return Ok(event),
        };
        match self.authorize(authorizer, connection, &check).await {
            Ok(()) => {}
            Err(ServerError::Forbidden) => return Ok(event.withheld()),
            Err(error) => return Err(error),
        }
        if let Event::Presentation(view) = &event.message {
            match self
                .require_bound_resource(connection, session, &view.resource)
                .await
            {
                Ok(()) => {}
                Err(ServerError::ResourceUnavailable) => return Ok(event.withheld()),
                Err(error) => return Err(error),
            }
            match self
                .authorized_view(
                    authorizer,
                    connection,
                    view.clone(),
                    *mode == AttachMode::Controller,
                )
                .await
            {
                Ok(_) => {}
                Err(ServerError::Forbidden | ServerError::CapabilityRequired) => {
                    return Ok(event.withheld())
                }
                Err(error) => return Err(error),
            }
        }
        Ok(event)
    }
}
