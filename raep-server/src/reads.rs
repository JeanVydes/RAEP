//! Authorized discovery and presentation for both immediate and streamed reads.
use raep_ports::{Authorizer, ScopeCheck};
use raep_types::{
    AttachMode, AttachmentId, DiscoveryResult, Domain, PresentationLimits, ResourceRef,
    ResourceRequest, Response, ValidatedView, View,
};

use crate::{connection::ConnectionContext, server::ProtocolServer, ServerError};
impl<D: Domain> ProtocolServer<D> {
    pub(crate) async fn discover<A: Authorizer<D::Resource> + Sync>(
        &self,
        authorizer: &A,
        connection: &ConnectionContext,
    ) -> Result<Response<D>, ServerError> {
        let agents = self
            .runtime
            .agents()
            .discover(connection.principal())
            .await?;
        let mut operations = Vec::new();
        for contract in self
            .runtime
            .operations()
            .descriptors()
            .filter(|contract| contract.requires.is_subset(connection.capabilities()))
        {
            let check = ScopeCheck {
                scope: raep_types::Scope::Standard(raep_types::StandardScope::Discover),
                resource: ResourceRef::Server,
                operation: Some(contract.id.clone()),
            };
            match self.authorize(authorizer, connection, &check).await {
                Ok(()) => operations.push(contract.clone()),
                Err(ServerError::Forbidden) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(Response::Discovery(DiscoveryResult { agents, operations }))
    }

    fn read_role(
        &self,
        connection: &ConnectionContext,
        attachment: &AttachmentId,
    ) -> Result<AttachMode, ServerError> {
        let (session, generation) = self.find_binding(connection, attachment)?;
        let state = session.state();
        state
            .attachments
            .mode_for_generation(attachment, connection.principal(), generation)
            .ok_or(ServerError::NotAuthorizedAttachment)
    }

    pub(crate) async fn resolve(
        &self,
        connection: &ConnectionContext,
        request: ResourceRequest<D>,
    ) -> Result<Response<D>, ServerError> {
        let resolved = self
            .runtime
            .resources()
            .resolve(connection.principal(), &request.resource)
            .await?;
        if resolved.resource != request.resource {
            return Err(ServerError::ResourceUnavailable);
        }
        self.read_role(connection, &request.attachment)?;
        Ok(Response::Resource(resolved))
    }

    pub(crate) async fn present<A: Authorizer<D::Resource> + Sync>(
        &self,
        authorizer: &A,
        connection: &ConnectionContext,
        request: ResourceRequest<D>,
    ) -> Result<Response<D>, ServerError> {
        let target = request.resource;
        let raw = self
            .runtime
            .presentation()
            .ok_or(ServerError::CapabilityRequired)?
            .view(connection.principal(), &target)
            .await?;
        if raw.resource != target {
            return Err(ServerError::ResourceUnavailable);
        }
        let role = self.read_role(connection, &request.attachment)?;
        let view = self
            .authorized_view(authorizer, connection, raw, role == AttachMode::Controller)
            .await?;
        // A takeover during action authorization invalidates the projection.
        if self.read_role(connection, &request.attachment)? != role {
            return Err(ServerError::NotAuthorizedAttachment);
        }
        Ok(Response::Presentation(view.into_view()))
    }

    pub(crate) async fn authorized_view<A: Authorizer<D::Resource> + Sync>(
        &self,
        authorizer: &A,
        connection: &ConnectionContext,
        raw: View<D>,
        allow_actions: bool,
    ) -> Result<ValidatedView<D>, ServerError> {
        let view = ValidatedView::<D>::new(raw, &PresentationLimits::default())
            .map_err(|_| ServerError::InvalidDurableBinding)?;
        let target = &view.as_view().resource;
        self.runtime
            .operations()
            .validate_view(&view, connection.capabilities())
            .map_err(|_| ServerError::CapabilityRequired)?;
        for contract in view.operations() {
            if !allow_actions {
                return Err(ServerError::Forbidden);
            }
            let descriptor = self
                .runtime
                .operations()
                .get(&contract)
                .ok_or(ServerError::ResourceUnavailable)?;
            self.authorize(
                authorizer,
                connection,
                &ScopeCheck {
                    scope: descriptor.scope.clone(),
                    resource: target.clone(),
                    operation: Some(contract),
                },
            )
            .await?;
        }
        Ok(view)
    }
}
