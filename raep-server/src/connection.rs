//! Server-owned authenticated negotiation, shared by every transport.
use raep_ports::Authentication;
use raep_types::{CapabilitySet, ClientId, ConnectionId, Negotiate, Principal, Welcome};

/// Authenticated, negotiated context issued by the server, never by a carrier
/// or by a value decoded from the wire. Owning it is not a session grant.
#[derive(Clone, Debug)]
pub struct ConnectionContext {
    id: ConnectionId,
    client: ClientId,
    identity: Authentication,
    negotiated: CapabilitySet,
}

/// Failures before any session authority or idempotency reservation is touched.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ConnectionError {
    /// The authenticated credential expired.
    #[error("connection credential has expired")]
    Expired,
    /// A valid credential belongs to a different principal.
    #[error("connection belongs to another principal")]
    PrincipalMismatch,
    /// The offer exceeds the effective number of allowed items.
    #[error("capability offer exceeds the item limit")]
    OfferTooLarge,
}

impl ConnectionContext {
    pub(crate) fn establish(
        identity: Authentication,
        offer: Negotiate,
        installed: &CapabilitySet,
        allowed: &CapabilitySet,
        max_offer_items: usize,
        now_millis: i64,
    ) -> Result<(Self, Welcome), ConnectionError> {
        check_expiry(&identity, now_millis)?;
        if offer.capabilities.len() > max_offer_items {
            return Err(ConnectionError::OfferTooLarge);
        }
        let id = ConnectionId::generate();
        let negotiated = installed.negotiate(allowed, &offer.capabilities);
        let welcome = Welcome {
            connection: id.clone(),
            capabilities: negotiated.clone(),
        };
        Ok((
            Self {
                id,
                client: offer.client,
                identity,
                negotiated,
            },
            welcome,
        ))
    }

    /// Stable identity of this negotiation. A reconnect negotiates a new
    /// connection; it does not replace an attachment until server admission.
    pub fn id(&self) -> &ConnectionId {
        &self.id
    }

    /// Claimed peer identity, not a substitute for the verified principal.
    pub fn client(&self) -> &ClientId {
        &self.client
    }

    /// Verified authentication identity, including tenant when present.
    pub fn principal(&self) -> &Principal {
        &self.identity.principal
    }

    /// Mechanisms understood by both peers, independently of authorization.
    pub fn capabilities(&self) -> &CapabilitySet {
        &self.negotiated
    }

    /// Original credential expiry, never extended by reusing this context.
    pub fn expires_at_millis(&self) -> Option<i64> {
        self.identity.expires_at_millis
    }

    /// Recheck a stored connection before processing a frame or stream item.
    ///
    /// # Errors
    ///
    /// Returns `Expired` at or after the original credential deadline.
    pub fn check_live(&self, now_millis: i64) -> Result<(), ConnectionError> {
        check_expiry(&self.identity, now_millis)
    }

    /// Check the authenticated identity of a separate carrier request against
    /// the connection it presents. A lookup by connection ID alone is not
    /// authentication, and a new credential cannot extend this connection.
    ///
    /// # Errors
    ///
    /// Returns `Expired` if either credential has expired and
    /// `PrincipalMismatch` if the structural identities differ.
    pub fn verify(
        &self,
        presented: &Authentication,
        now_millis: i64,
    ) -> Result<(), ConnectionError> {
        self.check_live(now_millis)?;
        check_expiry(presented, now_millis)?;
        if &presented.principal != self.principal() {
            return Err(ConnectionError::PrincipalMismatch);
        }
        Ok(())
    }
}

fn check_expiry(identity: &Authentication, now_millis: i64) -> Result<(), ConnectionError> {
    if identity
        .expires_at_millis
        .is_some_and(|end| now_millis >= end)
    {
        return Err(ConnectionError::Expired);
    }
    Ok(())
}
