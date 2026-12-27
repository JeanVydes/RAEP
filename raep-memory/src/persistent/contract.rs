//! `DurableSessionJournal` implementation for [`super::PersistentJournal`].

use raep_core::{Fingerprint, OperationKey};
use raep_ports::{
    BoxFuture, CloseSettlement, DurableAdmission, DurableSessionJournal, DurableStorageError,
    JournalEntry, JournalRecovery, ObservationCursor, OperationReservation, OwnershipLease,
    PendingObservationAck, PendingWork,
};
use raep_types::{Domain, ExecutionId, Response, SessionId};

use super::PersistentJournal;
use crate::journal::{
    append_validated, apply_observation, check_append, clear_ack_state, ensure_fence,
    list_pending_acks, project_interactions, settle, validate_record, OperationState, State,
};

impl<D: Domain> DurableSessionJournal<D> for PersistentJournal<D> {
    fn acquire<'a>(
        &'a self,
        resource: &'a str,
        owner: &'a str,
        ttl_millis: i64,
    ) -> BoxFuture<'a, Result<OwnershipLease, DurableStorageError>> {
        let resource = resource.to_owned();
        let owner = owner.to_owned();
        Box::pin(self.mutate(move |state| state.acquire(&resource, &owner, ttl_millis)))
    }

    fn release<'a>(
        &'a self,
        lease: &'a OwnershipLease,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>> {
        let lease = lease.clone();
        Box::pin(self.mutate(move |state| {
            if state.leases.get(&lease.resource).is_some_and(|current| {
                current.owner == lease.owner && current.fencing_token == lease.fencing_token
            }) {
                state.leases.remove(&lease.resource);
            }
            Ok(())
        }))
    }

    fn recover<'a>(
        &'a self,
        session: &'a str,
        max_entries: usize,
        max_bytes: usize,
        max_operations: usize,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<JournalRecovery<D>, DurableStorageError>> {
        let session = session.to_owned();
        Box::pin(async move {
            if max_entries == 0 || max_bytes == 0 || max_operations == 0 {
                return Err(DurableStorageError::RecoveryLimit { max: 0 });
            }
            self.mutate(move |state| {
                ensure_fence(state, &session, fencing_token)?;
                state.recover(&session, max_entries, max_bytes, max_operations)
            })
            .await
        })
    }

    fn pending_work<'a>(
        &'a self,
        session: &'a str,
        max_operations: usize,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<PendingWork<D>, DurableStorageError>> {
        let session = session.to_owned();
        Box::pin(self.read(move |state| {
            ensure_fence(state, &session, fencing_token)?;
            state.pending_work(&session, max_operations)
        }))
    }

    fn append<'a>(
        &'a self,
        entry: JournalEntry<D>,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>> {
        let max_entries = self.max_entries.get();
        let max_operations = self.max_operations.get();
        Box::pin(self.mutate(move |state| {
            check_append(state, &entry, fencing_token)?;
            let projection = project_interactions(state, &entry, max_operations)?;
            apply_observation(state, &entry)?;
            if let Some(ledger) = projection {
                state
                    .interactions
                    .insert(entry.session().as_str().to_owned(), ledger);
            }
            append_validated(state, entry, max_entries);
            Ok(())
        }))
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
        let max_entries = self.max_entries.get();
        let max_operations = self.max_operations.get();
        let key = key.clone();
        let fingerprint = fingerprint.clone();
        let outcome = outcome.clone();
        Box::pin(async move {
            entry.validate_operation(&key)?;
            self.mutate(move |state| {
                check_append(state, &entry, fencing_token)?;
                settle(
                    state,
                    entry.session(),
                    &key,
                    &fingerprint,
                    &outcome,
                    (recorded_at_millis, max_operations),
                    Some(&entry),
                )?;
                append_validated(state, entry, max_entries);
                Ok(())
            })
            .await
        })
    }

    fn reserve_operation<'a>(
        &'a self,
        reservation: &'a OperationReservation<D>,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<DurableAdmission<D>, DurableStorageError>> {
        let max_operations = self.max_operations.get();
        let reservation = reservation.clone();
        Box::pin(self.mutate(move |state| {
            ensure_fence(state, reservation.session.as_str(), fencing_token)?;
            state.reserve(&reservation, max_operations, fencing_token)
        }))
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
        let max_operations = self.max_operations.get();
        let session = session.clone();
        let key = key.clone();
        let fingerprint = fingerprint.clone();
        let outcome = outcome.clone();
        Box::pin(self.mutate(move |state| {
            state.settle_receipt_state(
                &session,
                &key,
                &fingerprint,
                &outcome,
                recorded_at_millis,
                max_operations,
                fencing_token,
            )
        }))
    }

    fn settle_closed<'a>(
        &'a self,
        session: &'a SessionId,
        key: &'a OperationKey<D::Resource>,
        fingerprint: &'a Fingerprint,
        now_millis: i64,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<CloseSettlement, DurableStorageError>> {
        let max_operations = self.max_operations.get();
        let session = session.clone();
        let key = key.clone();
        let fingerprint = fingerprint.clone();
        Box::pin(self.mutate(move |state| {
            state.confirm_closed_state(
                &session,
                &key,
                &fingerprint,
                now_millis,
                max_operations,
                fencing_token,
            )
        }))
    }

    fn mark_operation_indeterminate<'a>(
        &'a self,
        session: &'a SessionId,
        key: &'a OperationKey<D::Resource>,
        fingerprint: &'a Fingerprint,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>> {
        let session = session.clone();
        let key = key.clone();
        let fingerprint = fingerprint.clone();
        Box::pin(self.mutate(move |state| {
            ensure_fence(state, session.as_str(), fencing_token)?;
            validate_record(state, &session, &key, &fingerprint)?;
            if let Some(record) = state.operations.get_mut(&key) {
                record.state = OperationState::Indeterminate;
                record.recorded_at_millis = None;
            }
            Ok(())
        }))
    }

    fn pending_acks<'a>(
        &'a self,
        session: &'a str,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<Vec<PendingObservationAck>, DurableStorageError>> {
        let session = session.to_owned();
        Box::pin(self.read(move |state| {
            ensure_fence(state, &session, fencing_token)?;
            Ok(list_pending_acks(state, &session))
        }))
    }

    fn clear_pending_ack<'a>(
        &'a self,
        session: &'a str,
        execution: &'a ExecutionId,
        cursor: &'a ObservationCursor,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>> {
        let (session, execution, cursor) = (session.to_owned(), execution.clone(), cursor.clone());
        Box::pin(self.mutate(move |state| {
            ensure_fence(state, &session, fencing_token)?;
            clear_ack_state(state, &session, &execution, &cursor);
            Ok(())
        }))
    }

    fn remove<'a>(
        &'a self,
        session: &'a str,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>> {
        let session = session.to_owned();
        Box::pin(self.mutate(move |state| {
            ensure_fence(state, &session, fencing_token)?;
            state.entries.remove(&session);
            state.interactions.remove(&session);
            state.high_water.remove(&session);
            state.pending_executions.remove(&session);
            state.pending_acks.remove(&session);
            state.streams.remove(&session);
            state
                .operations
                .retain(|_, record| record.session.as_str() != session);
            let State {
                operations,
                pending_submissions,
                ..
            } = state;
            pending_submissions.retain(|key, _| operations.contains_key(key));
            Ok(())
        }))
    }
}
