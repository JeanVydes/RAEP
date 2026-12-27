//! Durable terminal observation ACK delivery, retry, and recovery flushing.

use std::time::Duration;

use raep_ports::ObservationCursor;
use raep_types::{Domain, ExecutionId};

use super::ObservationWorker;
use crate::{
    server::ProtocolServer,
    session::{PersistenceBinding, Session},
    ServerError,
};

const MAX_ACK_ATTEMPTS: usize = 3;
const ACK_RETRY_DELAY: Duration = Duration::from_millis(40);

impl<D: Domain> ObservationWorker<D> {
    pub(super) async fn flush_terminal_ack(
        &self,
        session: &Session<D>,
        id: &ExecutionId,
        cursor: &ObservationCursor,
    ) {
        for attempt in 0..MAX_ACK_ATTEMPTS {
            if attempt > 0 {
                tokio::time::sleep(ACK_RETRY_DELAY).await;
            }
            if session.state().epoch != self.epoch {
                return;
            }
            if self
                .runtime
                .observation()
                .acknowledge(id, cursor, true)
                .await
                .is_ok()
            {
                if let Some(journal) = &self.journal {
                    let Ok(_permit) = session.delivery_permit().await else {
                        return;
                    };
                    let Ok(Some(token)) = self.fence(session).await else {
                        return;
                    };
                    if journal
                        .clear_pending_ack(session.id().as_str(), id, cursor, token)
                        .await
                        .is_err()
                    {
                        session.state().persistence = PersistenceBinding::ReloadRequired;
                        session.wake();
                        return;
                    }
                }
                let mut state = session.state();
                if state.pending_acks.get(id) == Some(cursor) {
                    state.pending_acks.remove(id);
                }
                return;
            }
        }
    }
}

impl<D: Domain> ProtocolServer<D> {
    pub(crate) async fn flush_pending_acks(&self, session: &Session<D>) -> Result<(), ServerError> {
        let pending: Vec<(ExecutionId, ObservationCursor)> = session
            .state()
            .pending_acks
            .iter()
            .map(|(id, cursor)| (id.clone(), cursor.clone()))
            .collect();
        for (id, cursor) in pending {
            if self
                .runtime
                .observation()
                .acknowledge(&id, &cursor, true)
                .await
                .is_err()
            {
                continue;
            }
            if let Some(journal) = &self.journal {
                let _permit = session
                    .delivery_permit()
                    .await
                    .map_err(|_| ServerError::SessionClosed)?;
                let Some(token) = Self::fence(session)? else {
                    continue;
                };
                if let Err(error) = journal
                    .clear_pending_ack(session.id().as_str(), &id, &cursor, token)
                    .await
                {
                    session.state().persistence = PersistenceBinding::ReloadRequired;
                    session.wake();
                    return Err(error.into());
                }
            }
            let mut state = session.state();
            if state.pending_acks.get(&id) == Some(&cursor) {
                state.pending_acks.remove(&id);
            }
        }
        Ok(())
    }
}
