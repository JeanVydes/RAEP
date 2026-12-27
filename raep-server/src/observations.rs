//! Host-owned observations are pulled under a single cursor per execution.
//! Only after the journal accepts an event does it enter live delivery.

mod ack;
mod poll;

use std::sync::Arc;

use raep_ports::{DurableSessionJournal, JournalEntry, ObservationCursor, PendingExecution};
use raep_types::{Domain, Event, ExecutionId};

use crate::{
    control::wall_millis,
    runtime::RuntimeBinding,
    server::ProtocolServer,
    session::{PersistenceBinding, Session},
    tasks::ProtocolTasks,
    ServerError,
};

impl<D: Domain> ProtocolServer<D> {
    pub(crate) fn watch_pending(&self, session: &Arc<Session<D>>) -> Result<(), ServerError> {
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
            let reservation = {
                let mut state = session.state();
                if !state.pending.contains_key(&execution)
                    || state.uncertain.contains(&execution)
                    || state.watching.contains(&execution)
                {
                    continue;
                }
                let fence = match &state.persistence {
                    PersistenceBinding::Volatile => None,
                    PersistenceBinding::Owned(lease) => Some(lease.fencing_token),
                    _ => return Err(ServerError::LostOwnership),
                };
                // Recovered work has no live admission slot. Report pressure
                // explicitly instead of waiting on an unrelated session.
                let reservation = self.reserve_observer(state.epoch, fence)?;
                state.watching.insert(execution.clone());
                reservation
            };
            reservation.start(session, execution)?;
        }
        Ok(())
    }

    pub(crate) fn reserve_observer(
        &self,
        epoch: u64,
        fence: Option<u64>,
    ) -> Result<ObservationReservation<D>, ServerError> {
        Ok(ObservationReservation {
            slot: self.observers.reserve()?,
            tasks: self.observers.clone(),
            worker: ObservationWorker {
                runtime: self.runtime.clone(),
                journal: self.journal.clone(),
                owner: self.owner.clone(),
                lease_millis: self.lease_millis,
                challenge_limit: self.config().admission.receipts_per_session.get(),
                fence_at_start: fence,
                epoch,
            },
        })
    }
}

/// From admission through settlement and the last event, one global slot
/// belongs to this execution. No caller wait or session scan owns its handoff.
pub(crate) struct ObservationReservation<D: Domain> {
    slot: tokio::sync::OwnedSemaphorePermit,
    tasks: Arc<ProtocolTasks>,
    worker: ObservationWorker<D>,
}

impl<D: Domain> ObservationReservation<D> {
    pub(crate) fn start(
        self,
        session: &Arc<Session<D>>,
        execution: ExecutionId,
    ) -> Result<(), ServerError> {
        let worker = self.worker;
        let guard = WatchLease {
            session: session.clone(),
            execution,
            epoch: worker.epoch,
        };
        self.tasks.spawn(self.slot, async move {
            if worker.run(&guard.session, &guard.execution).await.is_err() {
                let mut state = guard.session.state();
                if state.epoch == guard.epoch {
                    state.uncertain.insert(guard.execution.clone());
                }
                drop(state);
                guard.session.wake();
            }
        })?;
        Ok(())
    }
}

struct WatchLease<D: Domain> {
    session: Arc<Session<D>>,
    execution: ExecutionId,
    epoch: u64,
}

impl<D: Domain> Drop for WatchLease<D> {
    fn drop(&mut self) {
        let mut state = self.session.state();
        if state.epoch == self.epoch {
            state.watching.remove(&self.execution);
        }
        drop(state);
        self.session.wake();
    }
}

struct ObservationWorker<D: Domain> {
    runtime: Arc<RuntimeBinding<D>>,
    journal: Option<Arc<dyn DurableSessionJournal<D>>>,
    owner: String,
    lease_millis: i64,
    challenge_limit: usize,
    fence_at_start: Option<u64>,
    epoch: u64,
}

impl<D: Domain> ObservationWorker<D> {
    async fn run(&self, session: &Session<D>, id: &ExecutionId) -> Result<(), ServerError> {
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
            let (cursor, event) = self.observe(session, id, pending.cursor.as_ref()).await?;
            if pending.cursor.as_ref() == Some(&cursor) || event.execution() != Some(id) {
                return Err(ServerError::InvalidDurableBinding);
            }
            self.validate_output(&pending, &event)?;
            let ended = event.is_terminal();
            self.publish(session, pending, cursor.clone(), event)
                .await?;
            if ended {
                self.flush_terminal_ack(session, id, &cursor).await;
                return Ok(());
            }
            let _ = self
                .runtime
                .observation()
                .acknowledge(id, &cursor, false)
                .await;
        }
    }

    fn validate_output(
        &self,
        pending: &PendingExecution<D>,
        event: &Event<D>,
    ) -> Result<(), ServerError> {
        if let Event::Presentation(view) = event {
            let projected = raep_types::ValidatedView::<D>::new(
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

    async fn publish(
        &self,
        session: &Session<D>,
        pending: PendingExecution<D>,
        cursor: ObservationCursor,
        event: Event<D>,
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
                domain: D::identity().map_err(|_| ServerError::InvalidDurableBinding)?,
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
        {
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
                if self.journal.is_some() {
                    state.pending_acks.insert(pending.execution_id, cursor);
                }
            } else {
                let active = state
                    .pending
                    .get_mut(&pending.execution_id)
                    .ok_or(ServerError::InvalidDurableBinding)?;
                *active = projected;
            }
        }
        session.wake();
        Ok(())
    }
}
