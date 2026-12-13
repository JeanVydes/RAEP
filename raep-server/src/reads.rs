//! Authorized discovery and presentation for both immediate and streamed reads.
use raep_ports::{Authorizer, ScopeCheck};
use raep_types::{DiscoveryResult, PresentationLimits, ResourceRef, Response, ValidatedView, View};

use crate::{connection::ConnectionContext, server::ProtocolServer, ServerError};
impl ProtocolServer {
    pub(crate) async fn discover<A: Authorizer + Sync>(
        &self,
        authorizer: &A,
        connection: &ConnectionContext,
    ) -> Result<Response, ServerError> {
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

    pub(crate) async fn present<A: Authorizer + Sync>(
        &self,
        authorizer: &A,
        connection: &ConnectionContext,
        target: ResourceRef,
    ) -> Result<Response, ServerError> {
        let raw = self
            .runtime
            .presentation()
            .ok_or(ServerError::CapabilityRequired)?
            .view(connection.principal(), &target)
            .await?;
        if raw.resource != target {
            return Err(ServerError::ResourceUnavailable);
        }
        let view = self
            .authorized_view(authorizer, connection, raw, true)
            .await?;
        Ok(Response::Presentation(view.into_view()))
    }

    pub(crate) async fn authorized_view<A: Authorizer + Sync>(
        &self,
        authorizer: &A,
        connection: &ConnectionContext,
        raw: View,
        allow_actions: bool,
    ) -> Result<ValidatedView, ServerError> {
        let view = ValidatedView::new(raw, &PresentationLimits::default())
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
                .get(contract)
                .ok_or(ServerError::ResourceUnavailable)?;
            self.authorize(
                authorizer,
                connection,
                &ScopeCheck {
                    scope: descriptor.scope.clone(),
                    resource: target.clone(),
                    operation: Some(contract.clone()),
                },
            )
            .await?;
        }
        Ok(view)
    }
}
