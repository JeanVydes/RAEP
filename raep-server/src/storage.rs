//! Loads the consumer's protocol journal and maintains a single fenced
//! stream per logical session. Runtime reattachment is driven by the retained
//! pending work, not inferred from replayed event text.

use raep_ports::{JournalRecovery, OwnershipLease, PendingObservationAck};
use raep_types::Domain;

use crate::{
    delivery::SessionDelivery,
    server::ProtocolServer,
    session::{PersistenceBinding, Session},
    ServerError,
};

impl<D: Domain> ProtocolServer<D> {
    pub(crate) async fn prepare_session(&self, session: &Session<D>) -> Result<(), ServerError> {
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
        let pending_acks = journal
            .pending_acks(session.id().as_str(), lease.fencing_token)
            .await?;
        self.restore_session(session, lease, snapshot, pending_acks)
    }

    fn restore_session(
        &self,
        session: &Session<D>,
        lease: OwnershipLease,
        snapshot: JournalRecovery<D>,
        pending_acks: Vec<PendingObservationAck>,
    ) -> Result<(), ServerError> {
        for pending in &snapshot.pending_executions {
            pending.validate_domain()?;
        }
        for submission in &snapshot.pending_submissions {
            submission.validate_domain()?;
        }
        let mut delivery = SessionDelivery::new(
            session.id().clone(),
            snapshot.stream,
            self.config(),
            snapshot.high_water,
        )?;
        for entry in snapshot.entries {
            entry.validate()?;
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
        // Keep the directory -> session lock order shared with attach/detach.
        let mut directory = self.directory();
        let mut state = session.state();
        if matches!(state.persistence, PersistenceBinding::ReloadRequired) {
            // Every old binding and watcher belongs to the previous recovery
            // epoch, even if we reacquired the same backing-store token.
            let epoch = state
                .epoch
                .checked_add(1)
                .ok_or(ServerError::LostOwnership)?;
            directory
                .bindings
                .retain(|_, binding| binding.session.id() != session.id());
            state.attachments = crate::attachments::AttachmentSet::new(
                self.config().connection.attachments_per_session.get(),
            );
            state.watching.clear();
            state.uncertain.clear();
            state.epoch = epoch;
        }
        let mut acks = std::collections::BTreeMap::new();
        for ack in pending_acks {
            if acks.insert(ack.execution_id, ack.cursor).is_some() {
                return Err(ServerError::InvalidDurableBinding);
            }
        }
        state.delivery = delivery;
        state.pending = pending;
        state.pending_acks = acks;
        state.submissions = snapshot.pending_submissions;
        state.persistence = PersistenceBinding::Owned(lease);
        drop(state);
        drop(directory);
        session.wake();
        Ok(())
    }

    /// Returns the exact current fence under which the request is to commit.
    pub(crate) fn fence(session: &Session<D>) -> Result<Option<u64>, ServerError> {
        match &session.state().persistence {
            PersistenceBinding::Volatile => Ok(None),
            PersistenceBinding::Owned(lease) => Ok(Some(lease.fencing_token)),
            PersistenceBinding::Unloaded | PersistenceBinding::ReloadRequired => {
                Err(ServerError::LostOwnership)
            }
        }
    }
}
