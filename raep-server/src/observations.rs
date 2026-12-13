//! Host-owned observations are pulled under a single cursor per execution.
//! Only after the journal accepts an event does it enter live delivery.

use std::{sync::Arc, time::Duration};

use raep_ports::{DurableSessionJournal, JournalEntry, ObservationCursor, PendingExecution};
use raep_types::{Event, ExecutionId, ExecutionLifecycle, ExecutionObservation};

use crate::{
    control::wall_millis,
    interactions,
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
            let Ok(slot) = self.tasks.reserve() else {
                break;
            };
            if !session.state().watching.insert(execution.clone()) {
                continue;
            }
            let guard = WatchLease {
                session: session.clone(),
                execution,
            };
            let worker = ObservationWorker {
                runtime: self.runtime.clone(),
                journal: self.journal.clone(),
                owner: self.owner.clone(),
                lease_millis: self.lease_millis,
                challenge_limit: self.config().admission.receipts_per_session.get(),
            };
            self.tasks.spawn(slot, async move {
                if worker.run(&guard.session, &guard.execution).await.is_err() {
                    guard
                        .session
                        .state()
                        .uncertain
                        .insert(guard.execution.clone());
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
}

impl Drop for WatchLease {
    fn drop(&mut self) {
        self.session.state().watching.remove(&self.execution);
        self.session.wake();
    }
}

struct ObservationWorker {
    runtime: Arc<RuntimeBinding>,
    journal: Option<Arc<dyn DurableSessionJournal>>,
    owner: String,
    lease_millis: i64,
    challenge_limit: usize,
}

impl ObservationWorker {
    async fn run(&self, session: &Session, id: &ExecutionId) -> Result<(), ServerError> {
        loop {
            let pending = session.state().pending.get(id).cloned();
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
            let Some((cursor, event)) = self
                .runtime
                .observation()
                .next(id, pending.cursor.as_ref())
                .await?
            else {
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
        let Some(journal) = &self.journal else {
            return Ok(None);
        };
        let expected = ProtocolServer::fence(session)?.ok_or(ServerError::LostOwnership)?;
        let lease = journal
            .acquire(session.id().as_str(), &self.owner, self.lease_millis)
            .await?;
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
        let (envelope, next_lifecycle, next_interactions) = {
            let state = session.state();
            let current = state
                .pending
                .get(&pending.execution_id)
                .ok_or(ServerError::ResourceUnavailable)?;
            if current.cursor != pending.cursor || current.key != pending.key {
                return Err(ServerError::InvalidDurableBinding);
            }
            let next_lifecycle = lifecycle(&event);
            if let (Some(previous), Some(next)) = (
                state.lifecycle.get(&pending.execution_id),
                next_lifecycle.as_ref(),
            ) {
                if !previous.can_transition_to(next) {
                    return Err(ServerError::InvalidDurableBinding);
                }
            }
            let interactions = if matches!(&event, Event::Interaction(_)) || event.is_terminal() {
                let mut projected = state.interactions.clone();
                interactions::record_event(&mut projected, &event, self.challenge_limit)?;
                Some(projected)
            } else {
                None
            };
            let envelope = state.delivery.prepare(event, None, wall_millis()?)?;
            (envelope, next_lifecycle, interactions)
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
            state.lifecycle.remove(&pending.execution_id);
        } else {
            let active = state
                .pending
                .get_mut(&pending.execution_id)
                .ok_or(ServerError::InvalidDurableBinding)?;
            active.cursor = Some(cursor);
            if let Some(lifecycle) = next_lifecycle {
                state.lifecycle.insert(pending.execution_id, lifecycle);
            }
        }
        drop(state);
        session.wake();
        Ok(())
    }
}

pub(crate) fn lifecycle(event: &Event) -> Option<ExecutionLifecycle> {
    match event {
        Event::Execution(event) => match &event.observation {
            ExecutionObservation::Lifecycle(lifecycle) => Some(lifecycle.clone()),
            ExecutionObservation::Activities(_) | ExecutionObservation::UnknownState { .. } => None,
        },
        _ => None,
    }
}
