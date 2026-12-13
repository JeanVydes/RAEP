//! Loads the consumer's protocol journal and maintains a single fenced
//! stream per logical session. Runtime reattachment is driven by the retained
//! pending work, not inferred from replayed event text.

use raep_ports::{JournalRecovery, OwnershipLease};

use crate::{
    delivery::SessionDelivery,
    server::ProtocolServer,
    session::{PersistenceBinding, Session},
    ServerError,
};

impl ProtocolServer {
    pub(crate) async fn prepare_session(&self, session: &Session) -> Result<(), ServerError> {
        let Some(journal) = &self.journal else {
            return Ok(());
        };
        let _lane = session
            .delivery_permit()
            .await
            .map_err(|_| ServerError::SessionClosed)?;
        let renew_before = crate::control::wall_millis()?
            .checked_add(self.lease_millis.checked_div(2).unwrap_or(1))
            .ok_or(ServerError::LostOwnership)?;
        let needs_load = match &session.state().persistence {
            PersistenceBinding::Unloaded | PersistenceBinding::ReloadRequired => true,
            PersistenceBinding::Owned(lease) if lease.expires_at_millis > renew_before => {
                return Ok(())
            }
            PersistenceBinding::Owned(_) => false,
            PersistenceBinding::Volatile => return Err(ServerError::InvalidDurableBinding),
        };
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
        if !needs_load {
            let mut state = session.state();
            let same_fence = matches!(&state.persistence, PersistenceBinding::Owned(previous)
                if previous.fencing_token == lease.fencing_token);
            if same_fence {
                state.persistence = PersistenceBinding::Owned(lease);
                return Ok(());
            }
            // An intervening writer may already have appended using the new
            // fence. A cached sequence, consumer receipt or authority cannot
            // be used after losing the original ownership generation.
            state.persistence = PersistenceBinding::ReloadRequired;
            return Err(ServerError::LostOwnership);
        }
        let snapshot = journal
            .recover(
                session.id().as_str(),
                self.config().replay.events.get(),
                self.config().replay.bytes.get(),
                self.config().admission.receipts_per_session.get(),
                lease.fencing_token,
            )
            .await?;
        self.restore_session(session, lease, snapshot)
    }

    fn restore_session(
        &self,
        session: &Session,
        lease: OwnershipLease,
        snapshot: JournalRecovery,
    ) -> Result<(), ServerError> {
        let mut delivery = SessionDelivery::new(
            session.id().clone(),
            snapshot.stream,
            self.config(),
            snapshot.high_water,
        )?;
        let mut interactions = std::collections::BTreeMap::new();
        for entry in snapshot.entries {
            entry.validate()?;
            crate::interactions::record_event(
                &mut interactions,
                &entry.envelope.message,
                self.config().admission.receipts_per_session.get(),
            )?;
            delivery.restore(entry.envelope)?;
        }
        delivery.finish_restore()?;
        if snapshot.pending_executions.len() > self.config().admission.executions_per_session.get()
        {
            return Err(ServerError::TaskLimit);
        }
        let mut pending = std::collections::BTreeMap::new();
        for entry in snapshot.pending_executions {
            if pending.insert(entry.execution_id.clone(), entry).is_some() {
                return Err(ServerError::InvalidDurableBinding);
            }
        }
        let mut state = session.state();
        if matches!(state.persistence, PersistenceBinding::ReloadRequired)
            && state.attachments.attachments().next().is_some()
        {
            // Require existing attachments to be revoked before the process
            // serves a stream restored under a different fence.
            return Err(ServerError::LostOwnership);
        }
        state.delivery = delivery;
        state.pending = pending;
        state.submissions = snapshot.pending_submissions;
        state.interactions = interactions;
        state.persistence = PersistenceBinding::Owned(lease);
        Ok(())
    }

    /// Returns the exact current fence under which the request is to commit.
    pub(crate) fn fence(session: &Session) -> Result<Option<u64>, ServerError> {
        match &session.state().persistence {
            PersistenceBinding::Volatile => Ok(None),
            PersistenceBinding::Owned(lease) => Ok(Some(lease.fencing_token)),
            PersistenceBinding::Unloaded | PersistenceBinding::ReloadRequired => {
                Err(ServerError::LostOwnership)
            }
        }
    }
}
