#![warn(missing_docs)]

use raep_domain::{DomainEvent, EntityId, Session};
use raep_ports::{RecordedEvent, SessionStore};
use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::{Arc, Mutex, PoisonError};

/// In-memory session store with a per-session durable event sequence.
#[derive(Clone, Debug, Default)]
pub struct MemorySessionStore {
    state: Arc<Mutex<MemorySessionState>>,
}

#[derive(Debug, Default)]
struct MemorySessionState {
    sessions: HashMap<EntityId, Session>,
    events: HashMap<EntityId, Vec<RecordedEvent>>,
}

impl MemorySessionStore {
    /// Returns all events retained for a session.
    pub fn events(&self, id: &EntityId) -> Vec<RecordedEvent> {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .events
            .get(id)
            .cloned()
            .unwrap_or_default()
    }
}

impl SessionStore for MemorySessionStore {
    type Error = Infallible;

    fn load(&self, id: &EntityId) -> Result<Option<Session>, Self::Error> {
        Ok(self
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .sessions
            .get(id)
            .cloned())
    }

    fn commit(
        &self,
        session: Session,
        events: Vec<DomainEvent>,
    ) -> Result<Vec<RecordedEvent>, Self::Error> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let session_id = session.id().clone();
        let retained = state.events.entry(session_id.clone()).or_default();
        let first = retained.last().map_or(1, |event| event.sequence() + 1);
        let recorded = events
            .into_iter()
            .enumerate()
            .map(|(index, event)| RecordedEvent::new(first + index as u64, event))
            .collect::<Vec<_>>();
        retained.extend(recorded.iter().cloned());
        state.sessions.insert(session_id, session);
        Ok(recorded)
    }

    fn events_after(
        &self,
        id: &EntityId,
        sequence: u64,
        limit: usize,
    ) -> Result<Vec<RecordedEvent>, Self::Error> {
        Ok(self
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .events
            .get(id)
            .into_iter()
            .flatten()
            .filter(|event| event.sequence() > sequence)
            .take(limit)
            .cloned()
            .collect())
    }
}
