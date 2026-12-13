//! Host-owned observations are pulled under a single cursor per execution.
//! Only after the journal accepts an event does it enter live delivery.

use std::{sync::Arc, time::Duration};

use raep_ports::{DurableSessionJournal, JournalEntry, ObservationCursor, PendingExecution};
use raep_types::{Event, ExecutionId};

use crate::{
    control::wall_millis,
    runtime::RuntimeBinding,
    server::ProtocolServer,
    session::{PersistenceBinding, Session},
    ServerError,
};

impl ProtocolServer {
    pub(crate) fn watch_pending(&self, session: &Arc<Session>) -> Result<(), ServerError> {
        let available: Vec<_> = {
            let state = session.state();
            state
                .pending
                .keys()
                .filter(|id| !state.watching.contains(*id) && !state.uncertain.contains(*id))
                .cloned()
                .collect()
        };
        for execution in available {
            let Ok(slot) = self.observers.reserve() else {
                break;
            };
            let (epoch, fence) = {
                let mut state = session.state();
                let fence = match &state.persistence {
                    PersistenceBinding::Volatile => None,
                    PersistenceBinding::Owned(lease) => Some(lease.fencing_token),
                    _ => return Err(ServerError::LostOwnership),
                };
                if !state.pending.contains_key(&execution)
                    || state.uncertain.contains(&execution)
                    || !state.watching.insert(execution.clone())
                {
                    continue;
                }
                (state.epoch, fence)
            };
            let guard = WatchLease {
                session: session.clone(),
                execution,
                epoch,
            };
            let worker = ObservationWorker {
                runtime: self.runtime.clone(),
                journal: self.journal.clone(),
                owner: self.owner.clone(),
                lease_millis: self.lease_millis,
                challenge_limit: self.config().admission.receipts_per_session.get(),
                fence_at_start: fence,
                epoch,
            };
            self.observers.spawn(slot, async move {
                if worker.run(&guard.session, &guard.execution).await.is_err() {
                    let mut state = guard.session.state();
                    if state.epoch == guard.epoch {
                        state.uncertain.insert(guard.execution.clone());
                    }
                    drop(state);
                    guard.session.wake();
                }
            })?;
        }
        Ok(())
    }
}

struct WatchLease {
    session: Arc<Session>,
    execution: ExecutionId,
    epoch: u64,
}

impl Drop for WatchLease {
    fn drop(&mut self) {
        let mut state = self.session.state();
        if state.epoch == self.epoch {
            state.watching.remove(&self.execution);
        }
        drop(state);
        self.session.wake();
    }
}

struct ObservationWorker {
    runtime: Arc<RuntimeBinding>,
    journal: Option<Arc<dyn DurableSessionJournal>>,
    owner: String,
    lease_millis: i64,
    challenge_limit: usize,
    fence_at_start: Option<u64>,
    epoch: u64,
}

impl ObservationWorker {
    async fn run(&self, session: &Session, id: &ExecutionId) -> Result<(), ServerError> {
        loop {
            let pending = {
                let state = session.state();
                if state.epoch != self.epoch {
                    return Ok(());
                }
                state.pending.get(id).cloned()
            };
            let Some(pending) = pending else {
                return Ok(());
            };
            // Renew under the same per-session permit even when the host has
            // no events. Never proceed with an earlier fence.
            if self.journal.is_some() {
                let _permit = session
                    .delivery_permit()
                    .await
                    .map_err(|_| ServerError::SessionClosed)?;
                self.fence(session).await?;
            }
            let poll_millis = u64::try_from(self.lease_millis.checked_div(2).unwrap_or(1).max(1))
                .map_err(|_| ServerError::InvalidDurableBinding)?;
            let observed = tokio::time::timeout(
                Duration::from_millis(poll_millis),
                self.runtime.observation().next(id, pending.cursor.as_ref()),
            )
            .await;
            let Ok(response) = observed else {
                continue;
            };
            let Some((cursor, event)) = response? else {
                tokio::time::sleep(Duration::from_millis(40)).await;
                continue;
            };
            if pending.cursor.as_ref() == Some(&cursor) || event.execution() != Some(id) {
                return Err(ServerError::InvalidDurableBinding);
            }
            self.validate_output(&pending, &event)?;
            let ended = event.is_terminal();
            self.publish(session, pending, cursor, event).await?;
            if ended {
                return Ok(());
            }
        }
    }

    fn validate_output(
        &self,
        pending: &PendingExecution,
        event: &Event,
    ) -> Result<(), ServerError> {
        if let Event::Presentation(view) = event {
            let projected = raep_types::ValidatedView::new(
                view.clone(),
                &raep_types::PresentationLimits::default(),
            )
            .map_err(|_| ServerError::InvalidDurableBinding)?;
            self.runtime
                .operations()
                .validate_view(&projected, &self.runtime.capabilities())
                .map_err(|_| ServerError::InvalidDurableBinding)?;
        }
        if let Event::OperationResult(result) = event {
            if pending.contract.as_ref() != Some(&result.value.contract) {
                return Err(ServerError::InvalidDurableBinding);
            }
            self.runtime
                .operations()
                .validate_output(&result.value.contract, &result.value.output)
                .map_err(|_| ServerError::Indeterminate)?;
        }
        Ok(())
    }

    async fn fence(&self, session: &Session) -> Result<Option<u64>, ServerError> {
        if session.state().epoch != self.epoch {
            return Err(ServerError::LostOwnership);
        }
        let Some(journal) = &self.journal else {
            return Ok(None);
        };
        let expected = self.fence_at_start.ok_or(ServerError::LostOwnership)?;
        if ProtocolServer::fence(session)? != Some(expected) {
            return Err(ServerError::LostOwnership);
        }
        let now = wall_millis()?;
        let renew_before = now
            .checked_add(self.lease_millis.checked_div(2).unwrap_or(1))
            .ok_or(ServerError::LostOwnership)?;
        if matches!(&session.state().persistence, PersistenceBinding::Owned(lease)
            if lease.expires_at_millis > renew_before)
        {
            return Ok(Some(expected));
        }
        let lease = match journal
            .acquire(session.id().as_str(), &self.owner, self.lease_millis)
            .await
        {
            Ok(lease) => lease,
            Err(error) => {
                session.state().persistence = PersistenceBinding::ReloadRequired;
                session.wake();
                return Err(error.into());
            }
        };
        let mut state = session.state();
        if lease.fencing_token != expected {
            state.persistence = PersistenceBinding::ReloadRequired;
            return Err(ServerError::LostOwnership);
        }
        state.persistence = PersistenceBinding::Owned(lease);
        Ok(Some(expected))
    }

    async fn publish(
        &self,
        session: &Session,
        pending: PendingExecution,
        cursor: ObservationCursor,
        event: Event,
    ) -> Result<(), ServerError> {
        let _permit = session
            .delivery_permit()
            .await
            .map_err(|_| ServerError::SessionClosed)?;
        let (envelope, projected, next_interactions) = {
            let state = session.state();
            let current = state
                .pending
                .get(&pending.execution_id)
                .ok_or(ServerError::ResourceUnavailable)?;
            if current.cursor != pending.cursor || current.key != pending.key {
                return Err(ServerError::InvalidDurableBinding);
            }
            let mut projected = current.clone();
            projected.advance(&event, &cursor)?;
            let interactions = if self.journal.is_none()
                && (matches!(&event, Event::Interaction(_)) || event.is_terminal())
            {
                let mut projected = state.interactions.clone();
                projected.observe(&event, self.challenge_limit)?;
                Some(projected)
            } else {
                None
            };
            let envelope = state.delivery.prepare(event, None, wall_millis()?)?;
            (envelope, projected, interactions)
        };
        if let (Some(journal), Some(token)) = (&self.journal, self.fence(session).await?) {
            let entry = JournalEntry {
                envelope: envelope.clone(),
                operation: Some(pending.key.clone()),
                cursor: Some(cursor.clone()),
            };
            if let Err(error) = journal.append(entry, token).await {
                session.state().persistence = PersistenceBinding::ReloadRequired;
                return Err(error.into());
            }
        }
        let ended = envelope.message.is_terminal();
        let mut state = session.state();
        if let Err(error) = state.delivery.publish(envelope) {
            if self.journal.is_some() {
                state.persistence = PersistenceBinding::ReloadRequired;
            }
            return Err(error.into());
        }
        if let Some(interactions) = next_interactions {
            state.interactions = interactions;
        }
        if ended {
            state.pending.remove(&pending.execution_id);
        } else {
            let active = state
                .pending
                .get_mut(&pending.execution_id)
                .ok_or(ServerError::InvalidDurableBinding)?;
            *active = projected;
        }
        drop(state);
        session.wake();
        Ok(())
    }
}
