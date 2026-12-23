//! Server-owned authenticated negotiation, shared by every transport.
use raep_ports::Authentication;
use raep_types::{
    CapabilitySet, ClientId, ConnectionId, DomainIdentity, Negotiate, Principal, Welcome,
};
use std::{
    collections::{btree_map::Entry, BTreeMap},
    num::NonZeroUsize,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, PoisonError,
    },
};

/// Authenticated, negotiated context issued by the server, never by a carrier
/// or by a value decoded from the wire. Owning it is not a session grant.
#[derive(Clone, Debug)]
pub struct ConnectionContext {
    id: ConnectionId,
    client: ClientId,
    identity: Authentication,
    negotiated: CapabilitySet,
    revoked: Arc<AtomicBool>,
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
    /// The connection has been released and cannot be used again.
    #[error("connection has been released")]
    Revoked,
    /// No live negotiated context is registered for this ID.
    #[error("no negotiated connection exists")]
    Unknown,
    /// Bounded connection registry is full.
    #[error("server connection limit reached")]
    Capacity,
    /// Server-generated connection identity already exists.
    #[error("connection identity conflict")]
    IdentityConflict,
    /// The client declared an incompatible domain vocabulary identity.
    #[error("domain vocabulary is not compatible")]
    DomainMismatch,
}

impl ConnectionContext {
    pub(crate) fn establish(
        identity: Authentication,
        offer: Negotiate,
        domain: DomainIdentity,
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
            domain,
            capabilities: negotiated.clone(),
        };
        Ok((
            Self {
                id,
                client: offer.client,
                identity,
                negotiated,
                revoked: Arc::new(AtomicBool::new(false)),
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

    /// Effective expiry of this handle. A separate request may shorten this
    /// deadline but cannot extend the lifetime negotiated at establishment.
    pub fn expires_at_millis(&self) -> Option<i64> {
        self.identity.expires_at_millis
    }

    /// Recheck a stored connection before processing a frame or stream item.
    ///
    /// # Errors
    ///
    /// Returns `Revoked` after release or `Expired` at the credential deadline.
    pub fn check_live(&self, now_millis: i64) -> Result<(), ConnectionError> {
        if self.revoked.load(Ordering::Acquire) {
            return Err(ConnectionError::Revoked);
        }
        check_expiry(&self.identity, now_millis)
    }

    // A successful read-modify-write precedes release in the modification
    // order of this exact connection. Never clear an already published revoke.
    pub(crate) fn admits_at(&self, now_millis: i64) -> bool {
        check_expiry(&self.identity, now_millis).is_ok()
            && self
                .revoked
                .compare_exchange(false, false, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
    }

    /// Check the authenticated identity of a separate carrier request against
    /// the connection it presents. A lookup by connection ID alone is not
    /// authentication, and a new credential cannot extend this connection.
    ///
    /// # Errors
    ///
    /// Returns `Revoked` after release, `Expired` if either credential has expired and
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

// This registry holds only negotiation and authenticated identity; attachment
// authority is a separate, session-ordered transition. No lock crosses an await.
struct Registration {
    context: ConnectionContext,
    claim_before: Option<i64>,
}

pub(crate) struct ConnectionRegistry {
    limit: NonZeroUsize,
    entries: Mutex<BTreeMap<ConnectionId, Registration>>,
}

impl ConnectionRegistry {
    pub(crate) fn new(limit: NonZeroUsize) -> Self {
        Self {
            limit,
            entries: Mutex::new(BTreeMap::new()),
        }
    }

    pub(crate) fn insert(
        &self,
        context: ConnectionContext,
        now_millis: i64,
        claim_before: Option<i64>,
    ) -> Result<(), ConnectionError> {
        context.check_live(now_millis)?;
        let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        if entries.len() >= self.limit.get() {
            return Err(ConnectionError::Capacity);
        }
        match entries.entry(context.id().clone()) {
            Entry::Occupied(_) => Err(ConnectionError::IdentityConflict),
            Entry::Vacant(slot) => {
                slot.insert(Registration {
                    context,
                    claim_before,
                });
                Ok(())
            }
        }
    }

    pub(crate) fn connection(
        &self,
        id: &ConnectionId,
        authentication: &Authentication,
        now_millis: i64,
    ) -> Result<ConnectionContext, ConnectionError> {
        let mut candidate = {
            let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
            let entry = entries.get_mut(id).ok_or(ConnectionError::Unknown)?;
            entry.context.verify(authentication, now_millis)?;
            if entry.claim_before.is_some_and(|end| now_millis >= end) {
                return Err(ConnectionError::Expired);
            }
            entry.claim_before = None;
            entry.context.clone()
        };
        // Only narrow the authenticated request handle. The registry keeps
        // the original lifetime and every clone shares its revocation flag.
        candidate.identity.expires_at_millis = candidate
            .expires_at_millis()
            .into_iter()
            .chain(authentication.expires_at_millis)
            .min();
        Ok(candidate)
    }

    pub(crate) fn validate_context(
        &self,
        candidate: &ConnectionContext,
        now_millis: i64,
    ) -> Result<(), ConnectionError> {
        candidate.check_live(now_millis)?;
        let entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        let registered = entries
            .get(candidate.id())
            .ok_or(ConnectionError::Unknown)?;
        if !Arc::ptr_eq(&candidate.revoked, &registered.context.revoked) {
            return Err(ConnectionError::Unknown);
        }
        Ok(())
    }

    pub(crate) fn expired(&self, now_millis: i64) -> Vec<ConnectionId> {
        let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        let mut expired = Vec::new();
        entries.retain(|id, entry| {
            if let Some(end) = entry.claim_before {
                // Unclaimed negotiations expose no context or attachments.
                // Remove under the same lock as first use: never race a claim
                // by collecting its id and revoking it in a second pass.
                return now_millis < end && entry.context.check_live(now_millis).is_ok();
            }
            if entry.context.check_live(now_millis).is_err() {
                expired.push(id.clone());
            }
            true
        });
        expired
    }

    pub(crate) fn release_connection(&self, id: &ConnectionId) {
        let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(previous) = entries.remove(id) {
            previous.context.revoked.store(true, Ordering::Release);
        }
    }
}
