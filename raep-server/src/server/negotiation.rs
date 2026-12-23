//! Registration and first use share the same bounded identity registry.
use super::ProtocolServer;
use crate::connection::{ConnectionContext, ConnectionError};
use raep_ports::Authentication;
use raep_types::{ConnectionId, Domain, Negotiate, Welcome};

impl<D: Domain> ProtocolServer<D> {
    /// Authenticate the context supplied by the carrier and negotiate supported
    /// mechanisms. This does not bind an attachment to a session.
    ///
    /// # Errors
    ///
    /// Rejects expired credentials, oversized offers or saturated registries.
    pub fn negotiate(
        &self,
        authentication: Authentication,
        offer: Negotiate,
        now_millis: i64,
    ) -> Result<(ConnectionContext, Welcome), ConnectionError> {
        self.register(authentication, offer, now_millis, None)
    }

    /// Negotiate on a detached request where the Welcome might never arrive.
    /// No usable context escapes until [Self::connection] verifies the exact
    /// identity and ID before the exclusive first-use deadline. Subsequent
    /// negotiations reclaim unclaimed slots without a timer task.
    ///
    /// # Errors
    ///
    /// As [Self::negotiate], or an already elapsed first-use deadline.
    pub fn negotiate_unclaimed(
        &self,
        authentication: Authentication,
        offer: Negotiate,
        now_millis: i64,
        claim_before_millis: i64,
    ) -> Result<Welcome, ConnectionError> {
        if claim_before_millis <= now_millis {
            return Err(ConnectionError::Expired);
        }
        self.register(authentication, offer, now_millis, Some(claim_before_millis))
            .map(|(_, welcome)| welcome)
    }

    fn register(
        &self,
        authentication: Authentication,
        offer: Negotiate,
        now_millis: i64,
        claim_before: Option<i64>,
    ) -> Result<(ConnectionContext, Welcome), ConnectionError> {
        if offer.domain.name != self.domain.name || !D::compatible_with(&offer.domain) {
            return Err(ConnectionError::DomainMismatch);
        }
        let installed = self.installed();
        let allowed = self
            .config
            .allowed_capabilities
            .as_ref()
            .unwrap_or(&installed);
        let (context, welcome) = ConnectionContext::establish(
            authentication,
            offer,
            self.domain.clone(),
            &installed,
            allowed,
            self.config.connection.offer_items.get(),
            now_millis,
        )?;
        for expired in self.connections.expired(now_millis) {
            self.release_connection(&expired);
        }
        self.connections
            .insert(context.clone(), now_millis, claim_before)?;
        Ok((context, welcome))
    }

    /// Look up a negotiated connection using a separately verified credential.
    ///
    /// # Errors
    ///
    /// Rejects unknown, expired, revoked, or differently authenticated contexts.
    pub fn connection(
        &self,
        id: &ConnectionId,
        authentication: &Authentication,
        now_millis: i64,
    ) -> Result<ConnectionContext, ConnectionError> {
        self.connections.connection(id, authentication, now_millis)
    }
}
