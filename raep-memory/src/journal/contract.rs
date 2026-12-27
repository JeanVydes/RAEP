//! `DurableSessionJournal` implementation for the in-memory reference store.
use super::*;
use raep_ports::{
    BoxFuture, CloseSettlement, DurableAdmission, DurableStorageError, JournalRecovery,
    OperationReservation, PendingWork,
};

impl<D: Domain> DurableSessionJournal<D> for MemoryJournal<D> {
    fn acquire<'a>(
        &'a self,
        resource: &'a str,
        owner: &'a str,
        ttl_millis: i64,
    ) -> BoxFuture<'a, Result<raep_ports::OwnershipLease, DurableStorageError>> {
        Box::pin(async move { self.lock().acquire(resource, owner, ttl_millis) })
    }

    fn release<'a>(
        &'a self,
        lease: &'a raep_ports::OwnershipLease,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>> {
        Box::pin(async move {
            let mut state = self.lock();
            if state.leases.get(&lease.resource).is_some_and(|current| {
                current.owner == lease.owner && current.fencing_token == lease.fencing_token
            }) {
                state.leases.remove(&lease.resource);
            }
            Ok(())
        })
    }

    fn recover<'a>(
        &'a self,
        session: &'a str,
        max_entries: usize,
        max_bytes: usize,
        max_operations: usize,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<JournalRecovery<D>, DurableStorageError>> {
        Box::pin(async move {
            if max_entries == 0 || max_bytes == 0 || max_operations == 0 {
                return Err(DurableStorageError::RecoveryLimit { max: 0 });
            }
            let mut state = self.lock();
            ensure_fence(&state, session, fencing_token)?;
            state.recover(session, max_entries, max_bytes, max_operations)
        })
    }

    fn pending_work<'a>(
        &'a self,
        session: &'a str,
        max_operations: usize,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<PendingWork<D>, DurableStorageError>> {
        Box::pin(async move {
            let state = self.lock();
            ensure_fence(&state, session, fencing_token)?;
            state.pending_work(session, max_operations)
        })
    }

    fn append<'a>(
        &'a self,
        entry: JournalEntry<D>,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>> {
        Box::pin(async move {
            let mut state = self.lock();
            check_append(&state, &entry, fencing_token)?;
            let projection = project_interactions(&state, &entry, self.max_operations.get())?;
            apply_observation(&mut state, &entry)?;
            if let Some(ledger) = projection {
                state
                    .interactions
                    .insert(entry.session().as_str().to_owned(), ledger);
            }
            append_validated(&mut state, entry, self.max_entries.get());
            Ok(())
        })
    }

    fn append_and_settle_operation<'a>(
        &'a self,
        entry: JournalEntry<D>,
        key: &'a OperationKey<D::Resource>,
        fingerprint: &'a Fingerprint,
        outcome: &'a Response<D>,
        recorded_at_millis: i64,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>> {
        Box::pin(async move {
            entry.validate_operation(key)?;
            let mut state = self.lock();
            check_append(&state, &entry, fencing_token)?;
            settle(
                &mut state,
                entry.session(),
                key,
                fingerprint,
                outcome,
                (recorded_at_millis, self.max_operations.get()),
                Some(&entry),
            )?;
            append_validated(&mut state, entry, self.max_entries.get());
            Ok(())
        })
    }

    fn reserve_operation<'a>(
        &'a self,
        reservation: &'a OperationReservation<D>,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<DurableAdmission<D>, DurableStorageError>> {
        Box::pin(async move {
            let mut state = self.lock();
            ensure_fence(&state, reservation.session.as_str(), fencing_token)?;
            state.reserve(reservation, self.max_operations.get(), fencing_token)
        })
    }

    fn settle_operation<'a>(
        &'a self,
        session: &'a SessionId,
        key: &'a OperationKey<D::Resource>,
        fingerprint: &'a Fingerprint,
        outcome: &'a Response<D>,
        recorded_at_millis: i64,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>> {
        self.settle_receipt(
            session,
            key,
            fingerprint,
            outcome,
            recorded_at_millis,
            fencing_token,
        )
    }

    fn settle_closed<'a>(
        &'a self,
        session: &'a SessionId,
        key: &'a OperationKey<D::Resource>,
        fingerprint: &'a Fingerprint,
        now_millis: i64,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<CloseSettlement, DurableStorageError>> {
        Box::pin(async move {
            self.confirm_closed(session, key, fingerprint, now_millis, fencing_token)
        })
    }

    fn mark_operation_indeterminate<'a>(
        &'a self,
        session: &'a SessionId,
        key: &'a OperationKey<D::Resource>,
        fingerprint: &'a Fingerprint,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>> {
        Box::pin(async move {
            let mut state = self.lock();
            ensure_fence(&state, session.as_str(), fencing_token)?;
            validate_record(&state, session, key, fingerprint)?;
            if let Some(record) = state.operations.get_mut(key) {
                record.state = OperationState::Indeterminate;
                record.recorded_at_millis = None;
            }
            Ok(())
        })
    }

    fn pending_acks<'a>(
        &'a self,
        session: &'a str,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<Vec<PendingObservationAck>, DurableStorageError>> {
        Box::pin(async move {
            let state = self.lock();
            ensure_fence(&state, session, fencing_token)?;
            Ok(list_pending_acks(&state, session))
        })
    }

    fn clear_pending_ack<'a>(
        &'a self,
        session: &'a str,
        execution: &'a ExecutionId,
        cursor: &'a ObservationCursor,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>> {
        Box::pin(async move {
            let mut state = self.lock();
            ensure_fence(&state, session, fencing_token)?;
            clear_ack_state(&mut state, session, execution, cursor);
            Ok(())
        })
    }

    fn remove<'a>(
        &'a self,
        session: &'a str,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>> {
        Box::pin(async move {
            let mut state = self.lock();
            ensure_fence(&state, session, fencing_token)?;
            state.entries.remove(session);
            state.interactions.remove(session);
            state.high_water.remove(session);
            state.pending_executions.remove(session);
            state.pending_acks.remove(session);
            state.streams.remove(session);
            state
                .operations
                .retain(|_, record| record.session.as_str() != session);
            let State {
                operations,
                pending_submissions,
                ..
            } = &mut *state;
            pending_submissions.retain(|key, _| operations.contains_key(key));
            Ok(())
        })
    }
}
