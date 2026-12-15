#![warn(missing_docs)]

//! Volatile reference implementation of the complete durable-session port.

use raep_core::{Fingerprint, OperationKey};
use raep_ports::{
    BoxFuture, CloseSettlement, DurableAdmission, DurableSessionJournal, DurableStorageError,
    InteractionLedger, JournalEntry, JournalRecovery, OperationIntent, OperationReservation,
    OwnershipLease, PendingExecution, PendingSubmission,
};
use raep_types::{
    ExecutionId, InteractionId, InvocationOutcome, OperationContractId, Response, SessionId,
    StreamId,
};
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::Mutex;

/// Whether a reference store survives process restart.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Durability {
    /// State is volatile and lost when its process exits.
    Volatile,
}

#[derive(Clone, Debug)]
struct OperationRecord {
    session: SessionId,
    contract: Option<OperationContractId>,
    close: Option<(u64, i64)>,
    interaction: Option<InteractionId>,
    fingerprint: Fingerprint,
    state: OperationState,
    recorded_at_millis: Option<i64>,
}

#[derive(Clone, Debug)]
enum OperationState {
    InFlight,
    Indeterminate,
    Terminal(Box<Response>),
}

#[derive(Debug, Default)]
struct State {
    interactions: BTreeMap<String, InteractionLedger>,
    entries: BTreeMap<String, Vec<JournalEntry>>,
    high_water: BTreeMap<String, u64>,
    streams: BTreeMap<String, StreamId>,
    pending_executions: BTreeMap<String, BTreeMap<ExecutionId, PendingExecution>>,
    pending_submissions: BTreeMap<OperationKey, PendingSubmission>,
    operations: BTreeMap<OperationKey, OperationRecord>,
    leases: BTreeMap<String, OwnershipLease>,
    next_fence: u64,
}

/// In-memory reference implementation of [`DurableSessionJournal`].
///
/// It is deliberately volatile and intended for tests and local development.
/// Its small internal critical sections demonstrate the contract; production
/// hosts choose their own storage and concurrency strategy.
#[derive(Debug)]
pub struct MemoryJournal {
    state: Mutex<State>,
    max_entries: NonZeroUsize,
    max_operations: NonZeroUsize,
}

impl MemoryJournal {
    /// Declares the reference implementation's durability.
    pub const DURABILITY: Durability = Durability::Volatile;

    /// Creates a bounded reference journal.
    pub fn with_capacity(max_entries: NonZeroUsize) -> Self {
        Self::with_limits(max_entries, max_entries)
    }

    /// Creates a bounded reference journal with separate event and operation limits.
    pub fn with_limits(max_entries: NonZeroUsize, max_operations: NonZeroUsize) -> Self {
        Self {
            state: Mutex::new(State::default()),
            max_entries,
            max_operations,
        }
    }

    /// Returns retained events for one session.
    pub fn entries(&self, session: &str) -> Vec<JournalEntry> {
        self.lock()
            .entries
            .get(session)
            .cloned()
            .unwrap_or_default()
    }
}

mod close;
mod ownership;
use ownership::ensure_fence;
mod recovery;
mod reservation;
mod transaction;
use transaction::{
    append_validated, apply_observation, check_append, project_interactions, settle,
    validate_record,
};

impl DurableSessionJournal for MemoryJournal {
    fn acquire<'a>(
        &'a self,
        resource: &'a str,
        owner: &'a str,
        ttl_millis: i64,
    ) -> BoxFuture<'a, Result<OwnershipLease, DurableStorageError>> {
        Box::pin(async move { self.lock().acquire(resource, owner, ttl_millis) })
    }

    fn release<'a>(
        &'a self,
        lease: &'a OwnershipLease,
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
    ) -> BoxFuture<'a, Result<JournalRecovery, DurableStorageError>> {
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
    ) -> BoxFuture<'a, Result<raep_ports::PendingWork, DurableStorageError>> {
        Box::pin(async move {
            let state = self.lock();
            ensure_fence(&state, session, fencing_token)?;
            state.pending_work(session, max_operations)
        })
    }

    fn append<'a>(
        &'a self,
        entry: JournalEntry,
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
        entry: JournalEntry,
        key: &'a OperationKey,
        fingerprint: &'a Fingerprint,
        outcome: &'a Response,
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
        reservation: &'a OperationReservation,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<DurableAdmission, DurableStorageError>> {
        Box::pin(async move {
            let mut state = self.lock();
            ensure_fence(&state, reservation.session.as_str(), fencing_token)?;
            state.reserve(reservation, self.max_operations.get(), fencing_token)
        })
    }

    fn settle_operation<'a>(
        &'a self,
        session: &'a SessionId,
        key: &'a OperationKey,
        fingerprint: &'a Fingerprint,
        outcome: &'a Response,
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
        key: &'a OperationKey,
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
        key: &'a OperationKey,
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
