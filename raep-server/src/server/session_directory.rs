//! Capacity for tracked protocol sessions is reserved before host creation.
use super::{Directory, ProtocolServer};
use crate::{config::ServerConfig, session::Session, ServerError};
use raep_types::{Domain, SessionId};
use std::{
    collections::btree_map::Entry,
    marker::PhantomData,
    sync::{Arc, Mutex, PoisonError},
};

pub(crate) struct SessionSlot<D: Domain> {
    directory: Arc<Mutex<Directory<D>>>,
    config: ServerConfig,
    durable: bool,
    _domain: PhantomData<fn() -> D>,
}

impl<D: Domain> ProtocolServer<D> {
    pub(crate) fn reserve_created_session(&self) -> Result<SessionSlot<D>, ServerError> {
        let mut directory = self.directory();
        self.make_room(&mut directory)?;
        directory.pending_creates = directory.pending_creates.saturating_add(1);
        Ok(SessionSlot {
            directory: self.directory.clone(),
            config: self.config.clone(),
            durable: self.journal.is_some(),
            _domain: PhantomData,
        })
    }

    pub(crate) fn recorded_session(&self, id: &SessionId) -> Result<Arc<Session<D>>, ServerError> {
        // Known creates only leave the directory after host-confirmed close.
        // The retained receipt does not recreate an evicted stream.
        self.directory()
            .sessions
            .get(id)
            .cloned()
            .ok_or(ServerError::ResourceUnavailable)
    }

    /// Existing sessions share the same budget as in-progress creates.
    pub(crate) fn session(&self, id: &SessionId) -> Result<Arc<Session<D>>, ServerError> {
        let mut directory = self.directory();
        if let Some(session) = directory.sessions.get(id) {
            return Ok(session.clone());
        }
        self.make_room(&mut directory)?;
        install_session(&mut directory, id, &self.config, self.journal.is_some())
    }

    fn make_room(&self, directory: &mut Directory<D>) -> Result<(), ServerError> {
        let used = |directory: &Directory<D>| {
            directory
                .sessions
                .len()
                .saturating_add(directory.pending_creates)
        };
        let limit = self.config.admission.sessions.get();
        if used(directory) >= limit {
            // A live volatile stream is not evicted just because nobody is
            // connected. Only retired, quiescent streams leave this directory.
            directory.sessions.retain(|_, session| {
                if Arc::strong_count(session) != 1 {
                    return true;
                }
                let state = session.state();
                !(state.attachments.is_closed()
                    && state.attachments.is_empty()
                    && state.pending.is_empty()
                    && state.starting == 0)
            });
        }
        if used(directory) >= limit {
            return Err(ServerError::SessionLimit);
        }
        Ok(())
    }
}

fn install_session<D: Domain>(
    directory: &mut Directory<D>,
    id: &SessionId,
    config: &ServerConfig,
    durable: bool,
) -> Result<Arc<Session<D>>, ServerError> {
    match directory.sessions.entry(id.clone()) {
        Entry::Occupied(entry) => Ok(entry.get().clone()),
        Entry::Vacant(entry) => {
            let session = Session::new(id.clone(), config, durable)?;
            entry.insert(session.clone());
            Ok(session)
        }
    }
}

impl<D: Domain> SessionSlot<D> {
    pub(crate) fn materialize(self, id: &SessionId) -> Result<Arc<Session<D>>, ServerError> {
        let mut directory = self
            .directory
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        install_session(&mut directory, id, &self.config, self.durable)
    }
}

impl<D: Domain> Drop for SessionSlot<D> {
    fn drop(&mut self) {
        let mut directory = self
            .directory
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        directory.pending_creates = directory.pending_creates.saturating_sub(1);
    }
}
