//! The lease controls renewal, not the latency of a host observation.
use super::ObservationWorker;
use crate::{
    control::wall_millis,
    server::ProtocolServer,
    session::{PersistenceBinding, Session},
    ServerError,
};
use raep_ports::{ObservationCursor, RuntimeError};
use raep_types::{Domain, Event, ExecutionId};
use std::time::Duration;

impl<D: Domain> ObservationWorker<D> {
    // Hold one read across all lease renewals. Even backoff on an empty
    // read stays inside this future, so it cannot suppress a short lease.
    pub(super) async fn observe(
        &self,
        session: &Session<D>,
        id: &ExecutionId,
        after: Option<&ObservationCursor>,
    ) -> Result<(ObservationCursor, Event<D>), ServerError> {
        let read = async {
            loop {
                // Only the host can declare this cursor read safe to repeat.
                // Keep retry backoff inside the lease-renewing future.
                match self.runtime.observation().next(id, after).await {
                    Ok(Some(item)) => return Ok(item),
                    Ok(None)
                    | Err(RuntimeError::Failed {
                        retryable: true, ..
                    }) => {}
                    Err(error) => return Err(error.into()),
                }
                tokio::time::sleep(Duration::from_millis(40)).await;
            }
        };
        if self.journal.is_none() {
            return read.await;
        }
        tokio::pin!(read);
        loop {
            let delay = self.renewal_delay(session).await?;
            if let Ok(result) = tokio::time::timeout(delay, read.as_mut()).await {
                return result;
            }
        }
    }

    // Another execution may have already renewed this session. Use its
    // actual deadline, not a full interval starting at the current poll.
    async fn renewal_delay(&self, session: &Session<D>) -> Result<Duration, ServerError> {
        let _permit = session
            .delivery_permit()
            .await
            .map_err(|_| ServerError::SessionClosed)?;
        self.fence(session).await?;
        let state = session.state();
        let PersistenceBinding::Owned(lease) = &state.persistence else {
            return Err(ServerError::LostOwnership);
        };
        let remaining = lease
            .expires_at_millis
            .checked_sub(wall_millis()?)
            .filter(|remaining| *remaining > 0)
            .ok_or(ServerError::LostOwnership)?;
        let delay = remaining
            .checked_sub(self.lease_millis.checked_div(2).unwrap_or(1))
            .ok_or(ServerError::LostOwnership)?
            .max(1);
        Ok(Duration::from_millis(
            u64::try_from(delay).map_err(|_| ServerError::LostOwnership)?,
        ))
    }

    pub(super) async fn fence(&self, session: &Session<D>) -> Result<Option<u64>, ServerError> {
        if session.state().epoch != self.epoch {
            return Err(ServerError::LostOwnership);
        }
        let Some(journal) = &self.journal else {
            return Ok(None);
        };
        let expected = self.fence_at_start.ok_or(ServerError::LostOwnership)?;
        if ProtocolServer::<D>::fence(session)? != Some(expected) {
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
}
