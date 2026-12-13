#![warn(missing_docs)]

//! Volatile reference implementation of the complete durable-session port.

use raep_core::{Fingerprint, OperationKey};
use raep_ports::{
    BoxFuture, DurableAdmission, DurableSessionJournal, DurableStorageError, JournalEntry,
    JournalRecovery, OperationIntent, OperationReservation, OwnershipLease, PendingExecution,
    PendingSubmission,
};
use raep_types::{
    ExecutionId, InvocationOutcome, OperationContractId, Response, SessionId, StreamId,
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
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entries
            .get(session)
            .cloned()
            .unwrap_or_default()
    }
}

fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}

fn ensure_fence(state: &State, resource: &str, token: u64) -> Result<(), DurableStorageError> {
    let valid = state.leases.get(resource).is_some_and(|lease| {
        lease.fencing_token == token && lease.expires_at_millis > now_millis()
    });
    if valid {
        Ok(())
    } else {
        Err(DurableStorageError::StaleOwner {
            fencing_token: token,
        })
    }
}

fn check_append(
    state: &State,
    entry: &JournalEntry,
    token: u64,
) -> Result<(), DurableStorageError> {
    entry.validate()?;
    let session = entry.session().as_str();
    ensure_fence(state, session, token)?;
    if state
        .streams
        .get(session)
        .is_some_and(|s| s != entry.stream())
    {
        return Err(DurableStorageError::Integrity("stream changed".into()));
    }
    let expected = expected_sequence(state, session)?;
    if entry.sequence() != expected {
        return Err(DurableStorageError::NonContiguous {
            sequence: entry.sequence(),
            expected,
        });
    }
    Ok(())
}

fn append_validated(state: &mut State, entry: JournalEntry, max_entries: usize) {
    let session = entry.session().as_str().to_owned();
    state
        .streams
        .entry(session.clone())
        .or_insert_with(|| entry.stream().clone());
    state.high_water.insert(session.clone(), entry.sequence());
    let log = state.entries.entry(session).or_default();
    log.push(entry);
    if let Some(excess) = log.len().checked_sub(max_entries) {
        log.drain(..excess);
    }
}

fn apply_observation(state: &mut State, entry: &JournalEntry) -> Result<(), DurableStorageError> {
    let Some(execution) = entry.envelope.message.execution() else {
        return Ok(());
    };
    let session = entry.session().as_str();
    let Some(pending) = state
        .pending_executions
        .get_mut(session)
        .and_then(|items| items.get_mut(execution))
    else {
        return Err(DurableStorageError::Integrity(
            "execution has no pending receipt".into(),
        ));
    };
    if entry
        .operation
        .as_ref()
        .is_some_and(|key| key != &pending.key)
    {
        return Err(DurableStorageError::Integrity(
            "observation changed its invocation".into(),
        ));
    }
    let cursor = entry.cursor.as_ref().ok_or_else(|| {
        DurableStorageError::Integrity("host observation lacks a checkpoint".into())
    })?;
    pending.advance(&entry.envelope.message, cursor)?;
    if entry.envelope.message.is_terminal() {
        if let Some(index) = state.pending_executions.get_mut(session) {
            index.remove(execution);
        }
    }
    Ok(())
}

fn validate_record<'a>(
    state: &'a State,
    session: &SessionId,
    key: &OperationKey,
    fingerprint: &Fingerprint,
) -> Result<&'a OperationRecord, DurableStorageError> {
    state
        .operations
        .get(key)
        .filter(|record| {
            &record.session == session
                && &record.fingerprint == fingerprint
                && !matches!(record.state, OperationState::Terminal(_))
        })
        .ok_or_else(|| {
            DurableStorageError::Integrity("missing, settled or mismatched reservation".into())
        })
}

fn settle(
    state: &mut State,
    session: &SessionId,
    key: &OperationKey,
    fingerprint: &Fingerprint,
    outcome: &Response,
    at: i64,
    entry: Option<&JournalEntry>,
) -> Result<(), DurableStorageError> {
    let record = validate_record(state, session, key, fingerprint)?;
    let prepared = state.pending_submissions.contains_key(key);
    let accepted = match outcome {
        Response::Accepted(accepted) if prepared => Some(&accepted.execution),
        Response::Invoked(InvocationOutcome::Started(execution)) if record.contract.is_some() => {
            Some(execution)
        }
        Response::Accepted(_) | Response::Invoked(InvocationOutcome::Started(_)) => {
            return Err(DurableStorageError::Integrity(
                "receipt has no matching intent".into(),
            ))
        }
        Response::Rejected(_) => None,
        _ if prepared => {
            return Err(DurableStorageError::Integrity(
                "submission requires execution or rejection".into(),
            ))
        }
        _ => None,
    };
    let contract = record.contract.clone();
    if let Some(execution) = accepted {
        let mut pending = PendingExecution {
            execution_id: execution.clone(),
            key: key.clone(),
            contract,
            cursor: None,
            output_cursor: None,
            last_lifecycle: None,
        };
        if let Some(event) = entry {
            event.validate_submission(key, outcome)?;
            let cursor = event.cursor.as_ref().ok_or_else(|| {
                DurableStorageError::Integrity("missing initial host checkpoint".into())
            })?;
            pending.advance(&event.envelope.message, cursor)?;
        }
        let index = state
            .pending_executions
            .entry(session.as_str().to_owned())
            .or_default();
        if index.contains_key(execution) {
            return Err(DurableStorageError::Integrity(
                "execution identity reused".into(),
            ));
        }
        if !entry.is_some_and(|event| event.envelope.message.is_terminal()) {
            index.insert(execution.clone(), pending);
        }
    } else if let Some(event) = entry {
        apply_observation(state, event)?;
    }
    state.pending_submissions.remove(key);
    if let Some(record) = state.operations.get_mut(key) {
        record.state = OperationState::Terminal(Box::new(outcome.clone()));
        record.recorded_at_millis = Some(at);
    }
    Ok(())
}

fn expected_sequence(state: &State, resource: &str) -> Result<u64, DurableStorageError> {
    state
        .high_water
        .get(resource)
        .copied()
        .unwrap_or(0)
        .checked_add(1)
        .ok_or_else(|| DurableStorageError::Integrity("journal sequence exhausted".to_owned()))
}

fn admission(record: &OperationRecord) -> DurableAdmission {
    if let OperationState::Terminal(outcome) = &record.state {
        DurableAdmission::Replayed {
            outcome: outcome.as_ref().clone(),
        }
    } else if matches!(record.state, OperationState::InFlight) {
        DurableAdmission::InFlight
    } else {
        DurableAdmission::Indeterminate
    }
}

fn expire_terminal_operations(
    state: &mut State,
    resource: &str,
    now: i64,
    retention: i64,
) -> Result<(), DurableStorageError> {
    if retention <= 0 {
        return Err(DurableStorageError::Backend(
            "operation retention must be positive".to_owned(),
        ));
    }
    let cutoff = now.saturating_sub(retention);
    let pending: std::collections::BTreeSet<_> = state
        .pending_executions
        .get(resource)
        .into_iter()
        .flat_map(|runs| runs.values())
        .map(|run| &run.key)
        .collect();
    let expired: Vec<_> = state
        .operations
        .iter()
        .filter(|(key, record)| {
            record.session.as_str() == resource
                && !pending.contains(*key)
                && matches!(record.state, OperationState::Terminal(_))
                && record.recorded_at_millis.is_some_and(|time| time < cutoff)
        })
        .map(|(key, _)| key.clone())
        .collect();
    for key in expired {
        state.operations.remove(&key);
        state.pending_submissions.remove(&key);
    }
    Ok(())
}

impl DurableSessionJournal for MemoryJournal {
    fn acquire<'a>(
        &'a self,
        resource: &'a str,
        owner: &'a str,
        ttl_millis: i64,
    ) -> BoxFuture<'a, Result<OwnershipLease, DurableStorageError>> {
        Box::pin(async move {
            if ttl_millis <= 0 || owner.is_empty() {
                return Err(DurableStorageError::Backend(
                    "owner and positive lease duration are required".to_owned(),
                ));
            }
            let now = now_millis();
            let expires_at_millis = now.checked_add(ttl_millis).ok_or_else(|| {
                DurableStorageError::Backend("lease deadline overflow".to_owned())
            })?;
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(current) = state.leases.get(resource) {
                if current.expires_at_millis > now && current.owner != owner {
                    return Err(DurableStorageError::LeaseHeld);
                }
                if current.expires_at_millis > now && current.owner == owner {
                    let mut renewed = current.clone();
                    renewed.expires_at_millis = expires_at_millis;
                    state.leases.insert(resource.to_owned(), renewed.clone());
                    return Ok(renewed);
                }
            }
            state.next_fence = state.next_fence.checked_add(1).ok_or_else(|| {
                DurableStorageError::Integrity("fencing token space exhausted".to_owned())
            })?;
            let lease = OwnershipLease {
                resource: resource.to_owned(),
                owner: owner.to_owned(),
                fencing_token: state.next_fence,
                expires_at_millis,
            };
            state.leases.insert(resource.to_owned(), lease.clone());
            Ok(lease)
        })
    }

    fn release<'a>(
        &'a self,
        lease: &'a OwnershipLease,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>> {
        Box::pin(async move {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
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
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            ensure_fence(&state, session, fencing_token)?;
            let operation_count = state
                .operations
                .values()
                .filter(|r| r.session.as_str() == session)
                .count();
            if operation_count > max_operations
                || state
                    .pending_executions
                    .get(session)
                    .is_some_and(|i| i.len() > max_operations)
            {
                return Err(DurableStorageError::RecoveryLimit {
                    max: max_operations,
                });
            }
            let high_water = state.high_water.get(session).copied().unwrap_or(0);
            let mut entries = Vec::new();
            let mut bytes = 0usize;
            let selected = state.entries.get(session).map_or_else(Vec::new, |entries| {
                entries.iter().rev().take(max_entries).collect::<Vec<_>>()
            });

            for entry in selected {
                let size = serde_json::to_vec(&entry.envelope)
                    .map_err(|error| DurableStorageError::Integrity(error.to_string()))?
                    .len();
                let total = bytes
                    .checked_add(size)
                    .ok_or(DurableStorageError::RecoveryLimit { max: max_bytes })?;
                if total > max_bytes {
                    if entries.is_empty() {
                        return Err(DurableStorageError::RecoveryLimit { max: max_bytes });
                    }
                    break;
                }
                bytes = total;
                entries.push(entry.clone());
            }
            entries.reverse();
            let stream = state
                .streams
                .entry(session.to_owned())
                .or_insert_with(StreamId::generate)
                .clone();
            for record in state
                .operations
                .values_mut()
                .filter(|r| r.session.as_str() == session)
            {
                if matches!(record.state, OperationState::InFlight) {
                    record.state = OperationState::Indeterminate;
                }
            }
            let pending_executions = state
                .pending_executions
                .get(session)
                .into_iter()
                .flat_map(|items| items.values())
                .take(max_operations)
                .cloned()
                .collect();
            let pending_submissions = state
                .pending_submissions
                .values()
                .filter(|item| {
                    state
                        .operations
                        .get(&item.key)
                        .is_some_and(|r| r.session.as_str() == session)
                })
                .take(max_operations)
                .cloned()
                .collect();
            Ok(JournalRecovery {
                stream,
                high_water,
                entries,
                pending_executions,
                pending_submissions,
            })
        })
    }

    fn pending_work<'a>(
        &'a self,
        session: &'a str,
        max_operations: usize,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<raep_ports::PendingWork, DurableStorageError>> {
        Box::pin(async move {
            let state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            ensure_fence(&state, session, fencing_token)?;
            let executions = state
                .pending_executions
                .get(session)
                .into_iter()
                .flat_map(|items| items.values())
                .cloned()
                .collect::<Vec<_>>();
            let submissions = state
                .pending_submissions
                .values()
                .filter(|item| {
                    state
                        .operations
                        .get(&item.key)
                        .is_some_and(|r| r.session.as_str() == session)
                })
                .cloned()
                .collect::<Vec<_>>();
            if executions.len() > max_operations || submissions.len() > max_operations {
                return Err(DurableStorageError::RecoveryLimit {
                    max: max_operations,
                });
            }
            Ok(raep_ports::PendingWork {
                executions,
                submissions,
            })
        })
    }

    fn append<'a>(
        &'a self,
        entry: JournalEntry,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>> {
        Box::pin(async move {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            check_append(&state, &entry, fencing_token)?;
            apply_observation(&mut state, &entry)?;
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
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            check_append(&state, &entry, fencing_token)?;
            settle(
                &mut state,
                entry.session(),
                key,
                fingerprint,
                outcome,
                recorded_at_millis,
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
            let key = &reservation.key;
            let fingerprint = &reservation.fingerprint;
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            ensure_fence(&state, reservation.session.as_str(), fencing_token)?;
            expire_terminal_operations(
                &mut state,
                reservation.session.as_str(),
                reservation.now_millis,
                reservation.retention_millis,
            )?;
            if let Some(record) = state.operations.get_mut(key) {
                if record.session != reservation.session || &record.fingerprint != fingerprint {
                    return Ok(DurableAdmission::Conflict);
                }
                if reservation.retry_with_stable_key
                    && matches!(&record.state, OperationState::Indeterminate)
                {
                    record.state = OperationState::InFlight;
                    record.recorded_at_millis = None;
                    return Ok(DurableAdmission::Reserved);
                }
                return Ok(admission(record));
            }
            let count = state
                .operations
                .values()
                .filter(|record| record.session == reservation.session)
                .count();
            if count >= self.max_operations.get() {
                return Err(DurableStorageError::Capacity {
                    max: self.max_operations.get(),
                });
            }
            state.operations.insert(
                key.clone(),
                OperationRecord {
                    session: reservation.session.clone(),
                    contract: match &reservation.intent {
                        OperationIntent::Invocation { contract } => Some(contract.clone()),
                        OperationIntent::Command | OperationIntent::Submission { .. } => None,
                    },
                    fingerprint: fingerprint.clone(),
                    state: OperationState::InFlight,
                    recorded_at_millis: None,
                },
            );
            if let OperationIntent::Submission { input, negotiated } = &reservation.intent {
                state.pending_submissions.insert(
                    key.clone(),
                    PendingSubmission {
                        key: key.clone(),
                        fingerprint: fingerprint.clone(),
                        input: input.as_ref().clone(),
                        negotiated: negotiated.clone(),
                    },
                );
            }
            Ok(DurableAdmission::Reserved)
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
        Box::pin(async move {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            ensure_fence(&state, session.as_str(), fencing_token)?;
            settle(
                &mut state,
                session,
                key,
                fingerprint,
                outcome,
                recorded_at_millis,
                None,
            )?;
            Ok(())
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
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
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
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            ensure_fence(&state, session, fencing_token)?;
            state.entries.remove(session);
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
