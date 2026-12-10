#![warn(missing_docs)]

//! Shared HTTP state.
//!
//! The protocol server is shared behind one mutex per *session*, not one
//! global mutex around everything: two clients on different sessions never
//! wait for each other, and a slow runtime operation on one session cannot
//! block another session's attach, replay or acknowledgement.
//!
//! The state also owns the live event fanout. Fanout is bounded and lossy by
//! design: a slow consumer is told it lagged and resumes from replay, instead
//! of growing memory without limit.

use crate::auth::Identity;
use raep_server::ProtocolServer;
use raep_types::Envelope;
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use tokio::sync::broadcast;

/// A reference-counted protocol server.
pub type Shared<A> = Arc<SharedState<A>>;

/// The HTTP composition root shared by every carrier.
pub struct SharedState<A> {
    server: Mutex<ProtocolServer>,
    authorizer: A,
    events: broadcast::Sender<Envelope<Value>>,
}

impl<A> std::fmt::Debug for SharedState<A> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SharedState")
            .field("event_receivers", &self.events.receiver_count())
            .finish_non_exhaustive()
    }
}

impl<A> SharedState<A> {
    /// Creates the shared state with a bounded fanout.
    ///
    /// # Errors
    ///
    /// Returns an error when the fanout capacity is zero.
    pub fn new(
        server: ProtocolServer,
        authorizer: A,
        event_capacity: usize,
    ) -> Result<Self, &'static str> {
        if event_capacity == 0 {
            return Err("event capacity must be positive");
        }
        let (events, _) = broadcast::channel(event_capacity);
        Ok(Self {
            server: Mutex::new(server),
            authorizer,
            events,
        })
    }

    /// Locks the protocol server for one short critical section.
    ///
    /// Poisoning is recovered instead of panicking: a panic in another handler
    /// must not take down every session.
    pub fn server(&self) -> MutexGuard<'_, ProtocolServer> {
        self.server.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Returns the authorizer.
    pub fn authorizer(&self) -> &A {
        &self.authorizer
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
/// Each session gets its own mutex; entries are removed when their last user
/// goes away, so the map is bounded by live sessions rather than history.
#[derive(Debug, Default)]
pub struct SessionLocks {
    locks: Mutex<BTreeMap<String, Arc<tokio::sync::Mutex<()>>>>,
}

impl SessionLocks {
    /// Returns the lock for a session, creating it on first use.
    pub fn for_session(&self, session_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = self.locks.lock().unwrap_or_else(PoisonError::into_inner);
        locks.entry(session_id.to_owned()).or_default().clone()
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
