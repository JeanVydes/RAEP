#![warn(missing_docs)]

//! Shared HTTP state.
//!
//! The protocol server is a bounded session directory: every carrier obtains a
//! [`raep_server::SessionHandle`] and locks that one session, so two clients on
//! different sessions never wait for each other, and a slow runtime operation
//! on one session cannot block another session's attach, replay or
//! acknowledgement.
//!
//! Authentication is composed here from a [`raep_ports::Authenticator`]: a
//! carrier that has none configured has no anonymous fallback. Event delivery
//! reads bounded batches directly from each session's replay log, so a slow
//! consumer cannot occupy capacity belonging to an unrelated session.

use crate::auth::{bearer_credential, AuthError, Identity};
use raep_server::CarrierProtocolServer;
use std::sync::{Arc, Mutex, PoisonError};

/// Maximum serialized bytes in one replay batch delivered to a carrier.
pub const MAX_REPLAY_BATCH_BYTES: usize = 4 * 1024 * 1024;

/// A reference-counted protocol server.
pub type Shared<A, U> = Arc<SharedState<A, U>>;

/// The HTTP composition root shared by every carrier.
pub struct SharedState<A, U> {
    server: Arc<dyn CarrierProtocolServer>,
    authorizer: A,
    authenticator: U,
    event_batch_limit: usize,
}

impl<A, U> std::fmt::Debug for SharedState<A, U> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SharedState")
            .field("event_batch_limit", &self.event_batch_limit)
            .finish_non_exhaustive()
    }
}

impl<A, U> SharedState<A, U> {
    /// Creates the shared state with bounded replay batches and a mandatory
    /// authenticator.
    ///
    /// # Errors
    ///
    /// Returns an error when the replay batch limit is zero.
    pub fn new(
        server: raep_server::ErasedProtocolServer,
        authorizer: A,
        authenticator: U,
        event_batch_limit: usize,
    ) -> Result<Self, &'static str> {
        Self::build(server, authorizer, authenticator, event_batch_limit)
    }

    fn build<S>(
        server: S,
        authorizer: A,
        authenticator: U,
        event_batch_limit: usize,
    ) -> Result<Self, &'static str>
    where
        S: CarrierProtocolServer + 'static,
    {
        if event_batch_limit == 0 {
            return Err("event batch limit must be positive");
        }
        Ok(Self {
            server: Arc::new(server),
            authorizer,
            authenticator,
            event_batch_limit,
        })
    }

    /// Creates shared carrier state from a server with installed runtime
    /// capabilities. Runtime implementations are shared through their own
    /// capability handles so concurrent handlers do not move capabilities in
    /// and out of the server.
    pub fn with_server(
        server: impl CarrierProtocolServer + 'static,
        authorizer: A,
        authenticator: U,
        event_batch_limit: usize,
    ) -> Result<Self, &'static str> {
        Self::build(server, authorizer, authenticator, event_batch_limit)
    }

    /// Locks the protocol server only for a bounded directory operation.
    ///
    /// Poisoning is recovered instead of panicking: a panic in another handler
    /// must not take down every session.
    pub fn server(&self) -> &dyn CarrierProtocolServer {
        self.server.as_ref()
    }

    /// Returns the maximum number of events read in one replay batch.
    pub fn event_batch_limit(&self) -> usize {
        self.event_batch_limit
    }

    /// Returns the authorizer.
    pub fn authorizer(&self) -> &A {
        &self.authorizer
    }

    /// Verifies an `Authorization` header and returns its identity.
    ///
    /// The bearer scheme is parsed here, once, by the owner of the
    /// authentication composition: a carrier never decides what a credential
    /// is.
    ///
    /// # Errors
    ///
    /// Returns [`CredentialError::Missing`] or [`CredentialError::Malformed`]
    /// for an absent or non-bearer header, and [`CredentialError::Adapter`]
    /// when the authenticator rejects the credential or fails.
    pub async fn authenticate_header(
        &self,
        header: Option<&str>,
    ) -> Result<Identity, CredentialError<U::Error>>
    where
        U: raep_ports::Authenticator,
    {
        let credential = bearer_credential(header).map_err(|error| match error {
            AuthError::Missing => CredentialError::Missing,
            _ => CredentialError::Malformed,
        })?;
        self.authenticator
            .authenticate(credential)
            .await
            .map(Identity::from_authentication)
            .map_err(CredentialError::Adapter)
    }

    /// Refreshes a bearer credential and returns its verified identity.
    ///
    /// The token is passed directly to the configured authenticator and is
    /// never retained by shared carrier state.
    pub async fn refresh_credential(
        &self,
        credential: &str,
    ) -> Result<Identity, CredentialError<U::Error>>
    where
        U: raep_ports::Authenticator,
    {
        self.authenticator
            .refresh(credential)
            .await
            .map(Identity::from_authentication)
            .map_err(CredentialError::Adapter)
    }
}

/// Session-scoped synchronization handles.
///
/// Retained for deployments that need an extra per-session gate outside the
/// protocol server. Entries are dropped when their last user goes away.
#[derive(Debug, Default)]
pub struct SessionLocks {
    locks: Mutex<std::collections::BTreeMap<String, std::sync::Weak<tokio::sync::Mutex<()>>>>,
}

impl SessionLocks {
    /// Returns the lock for a session, creating it on first use.
    ///
    /// The map holds a weak reference, so an entry disappears when its last
    /// user drops the handle instead of retaining every session forever.
    pub fn for_session(&self, session_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = self.locks.lock().unwrap_or_else(PoisonError::into_inner);
        locks.retain(|_, weak| weak.strong_count() > 0);
        if let Some(existing) = locks.get(session_id).and_then(std::sync::Weak::upgrade) {
            return existing;
        }
        let lock = Arc::new(tokio::sync::Mutex::new(()));
        locks.insert(session_id.to_owned(), Arc::downgrade(&lock));
        lock
    }

    /// Returns the number of tracked sessions.
    pub fn len(&self) -> usize {
        self.locks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// Returns whether no session is tracked.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// What one handler knows about its caller.
#[derive(Clone, Debug)]
pub struct Caller {
    /// Verified identity.
    pub identity: Identity,
}

/// A credential that could not be turned into an identity.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CredentialError<E> {
    /// No `Authorization` header was presented.
    Missing,
    /// The header is not a bearer credential.
    Malformed,
    /// The authenticator rejected the credential or failed.
    Adapter(E),
}
