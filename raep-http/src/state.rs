#![warn(missing_docs)]

//! Shared HTTP state.
//!
//! The protocol server is a bounded session directory: every carrier obtains a
//! [`raep_server::SessionHandle`] and locks that one session, so two clients on
//! different sessions never wait for each other, and a slow runtime operation
//! on one session cannot block another session's attach, replay or
//! acknowledgement.
//!
//! Authentication is composed here: a carrier that has no
//! [`Authenticator`] configured has no anonymous fallback. The fanout is
//! bounded and lossy by design: a slow consumer is told it lagged and resumes
//! from replay instead of growing memory without limit.

use crate::auth::{Authenticator, Identity};
use raep_server::ProtocolServer;
use raep_types::Envelope;
use serde_json::Value;
use std::sync::{Arc, Mutex, PoisonError};
use tokio::sync::broadcast;

/// A reference-counted protocol server.
pub type Shared<A, U> = Arc<SharedState<A, U>>;

/// The HTTP composition root shared by every carrier.
pub struct SharedState<A, U> {
    server: Mutex<ProtocolServer>,
    authorizer: A,
    authenticator: U,
    events: broadcast::Sender<Envelope<Value>>,
}

impl<A, U> std::fmt::Debug for SharedState<A, U> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SharedState")
            .field("event_receivers", &self.events.receiver_count())
            .finish_non_exhaustive()
    }
}

impl<A, U> SharedState<A, U> {
    /// Creates the shared state with a bounded fanout and a mandatory
    /// authenticator.
    ///
    /// # Errors
    ///
    /// Returns an error when the fanout capacity is zero.
    pub fn new(
        server: ProtocolServer,
        authorizer: A,
        authenticator: U,
        event_capacity: usize,
    ) -> Result<Self, &'static str> {
        if event_capacity == 0 {
            return Err("event capacity must be positive");
        }
        let (events, _) = broadcast::channel(event_capacity);
        Ok(Self {
            server: Mutex::new(server),
            authorizer,
            authenticator,
            events,
        })
    }

    /// Locks the protocol server only for a bounded directory operation.
    ///
    /// Poisoning is recovered instead of panicking: a panic in another handler
    /// must not take down every session.
    pub fn server(&self) -> std::sync::MutexGuard<'_, ProtocolServer> {
        self.server.lock().unwrap_or_else(PoisonError::into_inner)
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
    pub fn authenticate_header(
        &self,
        header: Option<&str>,
    ) -> Result<Identity, CredentialError<U::Error>>
    where
        U: Authenticator,
    {
        let credential = crate::auth::bearer_credential(header).map_err(|error| match error {
            crate::auth::AuthError::Missing => CredentialError::Missing,
            _ => CredentialError::Malformed,
        })?;
        self.authenticator
            .authenticate(credential)
            .map_err(CredentialError::Adapter)
    }

    /// Verifies a raw credential and returns its identity.
    ///
    /// # Errors
    ///
    /// Returns the authenticator's error for an invalid or expired credential.
    pub fn authenticate(&self, credential: &str) -> Result<Identity, U::Error>
    where
        U: Authenticator,
    {
        self.authenticator.authenticate(credential)
    }

    /// Subscribes to live events.
    pub fn subscribe(&self) -> broadcast::Receiver<Envelope<Value>> {
        self.events.subscribe()
    }

    /// Publishes one event to every live subscriber.
    pub fn publish(&self, event: Envelope<Value>) {
        let _ = self.events.send(event);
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
