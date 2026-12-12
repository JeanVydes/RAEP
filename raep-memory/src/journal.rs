#![warn(missing_docs)]

//! Volatile reference implementation of the complete durable-session port.

use raep_core::{Fingerprint, OperationKey};
use raep_ports::{
    BoxFuture, DurableAdmission, DurableSessionJournal, DurableStorageError, JournalEntry,
    JournalRecovery, OwnershipLease, PendingExecution, PendingSubmission, SubmissionReservation,
};
use serde_json::Value;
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
    fingerprint: Fingerprint,
    state: OperationState,
    recorded_at_millis: Option<i64>,
}

#[derive(Clone, Debug)]
enum OperationState {
    InFlight,
    Indeterminate,
    Terminal(Value),
}

#[derive(Debug, Default)]
struct State {
    entries: BTreeMap<String, Vec<JournalEntry>>,
    high_water: BTreeMap<String, u64>,
    pending_executions: BTreeMap<String, BTreeMap<(String, String, String), PendingExecution>>,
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

fn update_pending(state: &mut State, entry: &JournalEntry) {
    let kind = entry.envelope.get("type").and_then(Value::as_str);
    let execution = entry.envelope["payload"]["execution_id"]
        .as_str()
        .map(str::to_owned);
    let turn = entry.envelope["payload"]["turn_id"]
        .as_str()
        .map(str::to_owned);
    let (Some(kind), Some(execution), Some(turn)) = (kind, execution, turn) else {
        return;
    };
    let principal = entry.operation_principal.clone().unwrap_or_default();
    let index = state
        .pending_executions
        .entry(entry.session.clone())
        .or_default();
    match kind {
        "USER_INPUT_ACCEPTED" => {
            let pending = PendingExecution {
                execution_id: execution.clone(),
                turn_id: turn.clone(),
                principal: principal.clone(),
            };
            index.insert((execution, turn, principal), pending);
        }
        "EXECUTION_OBSERVATION" if terminal_observation(&entry.envelope) => {
            index.retain(|(exec, turn_id, _), _| exec != &execution || turn_id != &turn);
        }
        _ => {}
    }
    if index.is_empty() {
        state.pending_executions.remove(&entry.session);
    }
}

fn terminal_observation(envelope: &Value) -> bool {
    let observation = &envelope["payload"]["observation"];
    observation["kind"].as_str() == Some("settled")
        || (observation["kind"].as_str() == Some("lifecycle")
            && observation["phase"].as_str() == Some("settled"))
}

fn append_validated(state: &mut State, entry: JournalEntry, max_entries: usize) {
    update_pending(state, &entry);
    let log = state.entries.entry(entry.session.clone()).or_default();
    log.push(entry.clone());
    if log.len() > max_entries {
        log.drain(..log.len() - max_entries);
    }
    state.high_water.insert(entry.session, entry.sequence);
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
            outcome: outcome.clone(),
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
    let expired: Vec<_> = state
        .operations
        .iter()
        .filter(|(key, record)| {
            key.resource() == resource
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
            for (key, record) in state
                .operations
                .iter_mut()
                .filter(|(key, _)| key.resource() == session)
            {
                if matches!(record.state, OperationState::InFlight) {
                    record.state = OperationState::Indeterminate;
                }
                let _ = key;
            }
            let operation_count = state
                .operations
                .keys()
                .filter(|key| key.resource() == session)
                .count();
            if operation_count > max_operations {
                return Err(DurableStorageError::RecoveryLimit {
                    max: max_operations,
                });
            }
            let high_water = state.high_water.get(session).copied().unwrap_or(0);
            let mut entries = Vec::new();
            let mut bytes = 0usize;
            let mut selected = state.entries.get(session).map_or_else(Vec::new, |entries| {
                entries.iter().rev().take(max_entries).collect::<Vec<_>>()
            });
            selected.reverse();
            for entry in selected {
                let size = serde_json::to_vec(&entry.envelope)
                    .map_err(|error| DurableStorageError::Integrity(error.to_string()))?
                    .len();
                if bytes.saturating_add(size) > max_bytes {
                    if entries.is_empty() {
                        return Err(DurableStorageError::RecoveryLimit { max: max_bytes });
                    }
                    break;
                }
                bytes += size;
                entries.push(entry.clone());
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
                .filter(|item| item.key.resource() == session)
                .take(max_operations)
                .cloned()
                .collect();
            Ok(JournalRecovery {
                high_water,
                entries,
                pending_executions,
                pending_submissions,
            })
        })
    }

    fn pending_executions<'a>(
        &'a self,
        session: &'a str,
        max_operations: usize,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<Vec<PendingExecution>, DurableStorageError>> {
        Box::pin(async move {
            let state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            ensure_fence(&state, session, fencing_token)?;
            let values = state
                .pending_executions
                .get(session)
                .into_iter()
                .flat_map(|items| items.values())
                .cloned()
                .collect::<Vec<_>>();
            if values.len() > max_operations {
                return Err(DurableStorageError::RecoveryLimit {
                    max: max_operations,
                });
            }
            Ok(values)
        })
    }

    fn pending_submissions<'a>(
        &'a self,
        session: &'a str,
        max_operations: usize,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<Vec<PendingSubmission>, DurableStorageError>> {
        Box::pin(async move {
            let state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            ensure_fence(&state, session, fencing_token)?;
            let values = state
                .pending_submissions
                .values()
                .filter(|item| item.key.resource() == session)
                .cloned()
                .collect::<Vec<_>>();
            if values.len() > max_operations {
                return Err(DurableStorageError::RecoveryLimit {
                    max: max_operations,
                });
            }
            Ok(values)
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
            ensure_fence(&state, &entry.session, fencing_token)?;
            let expected = expected_sequence(&state, &entry.session)?;
            if entry.sequence != expected {
                return Err(DurableStorageError::NonContiguous {
                    sequence: entry.sequence,
                    expected,
                });
            }
            append_validated(&mut state, entry, self.max_entries.get());
            Ok(())
        })
    }

    fn append_accepted_submission<'a>(
        &'a self,
        entry: JournalEntry,
        key: &'a OperationKey,
        fingerprint: &'a Fingerprint,
        outcome: &'a Value,
        recorded_at_millis: i64,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>> {
        Box::pin(async move {
            if entry.session != key.resource() {
                return Err(DurableStorageError::Integrity(
                    "accepted event and operation resource differ".to_owned(),
                ));
            }
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            ensure_fence(&state, key.resource(), fencing_token)?;
            let expected = expected_sequence(&state, &entry.session)?;
            if entry.sequence != expected {
                return Err(DurableStorageError::NonContiguous {
                    sequence: entry.sequence,
                    expected,
                });
            }
            let record = state.operations.get(key).ok_or_else(|| {
                DurableStorageError::Integrity("accepted operation was not reserved".to_owned())
            })?;
            if &record.fingerprint != fingerprint {
                return Err(DurableStorageError::Integrity(
                    "operation fingerprint changed".to_owned(),
                ));
            }
            state.pending_submissions.remove(key);
            state.operations.insert(
                key.clone(),
                OperationRecord {
                    fingerprint: fingerprint.clone(),
                    state: OperationState::Terminal(outcome.clone()),
                    recorded_at_millis: Some(recorded_at_millis),
                },
            );
            append_validated(&mut state, entry, self.max_entries.get());
            Ok(())
        })
    }

    fn reserve_operation<'a>(
        &'a self,
        key: &'a OperationKey,
        fingerprint: &'a Fingerprint,
        now_millis: i64,
        retention_millis: i64,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<DurableAdmission, DurableStorageError>> {
        Box::pin(async move {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            ensure_fence(&state, key.resource(), fencing_token)?;
            expire_terminal_operations(&mut state, key.resource(), now_millis, retention_millis)?;
            if let Some(record) = state.operations.get(key) {
                return Ok(if &record.fingerprint == fingerprint {
                    admission(record)
                } else {
                    DurableAdmission::Conflict
                });
            }
            let count = state
                .operations
                .keys()
                .filter(|candidate| candidate.resource() == key.resource())
                .count();
            if count >= self.max_operations.get() {
                return Err(DurableStorageError::Capacity {
                    max: self.max_operations.get(),
                });
            }
            state.operations.insert(
                key.clone(),
                OperationRecord {
                    fingerprint: fingerprint.clone(),
                    state: OperationState::InFlight,
                    recorded_at_millis: None,
                },
            );
            Ok(DurableAdmission::Reserved)
        })
    }

    fn reserve_submission<'a>(
        &'a self,
        submission: &'a SubmissionReservation,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<DurableAdmission, DurableStorageError>> {
        Box::pin(async move {
            let key = &submission.key;
            let fingerprint = &submission.fingerprint;
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            ensure_fence(&state, key.resource(), fencing_token)?;
            expire_terminal_operations(
                &mut state,
                key.resource(),
                submission.now_millis,
                submission.retention_millis,
            )?;
            if let Some(record) = state.operations.get(key) {
                return Ok(if &record.fingerprint == fingerprint {
                    admission(record)
                } else {
                    DurableAdmission::Conflict
                });
            }
            let count = state
                .operations
                .keys()
                .filter(|candidate| candidate.resource() == key.resource())
                .count();
            if count >= self.max_operations.get() {
                return Err(DurableStorageError::Capacity {
                    max: self.max_operations.get(),
                });
            }
            state.operations.insert(
                key.clone(),
                OperationRecord {
                    fingerprint: fingerprint.clone(),
                    state: OperationState::InFlight,
                    recorded_at_millis: None,
                },
            );
            state.pending_submissions.insert(
                key.clone(),
                PendingSubmission {
                    key: key.clone(),
                    fingerprint: fingerprint.clone(),
                    turn_id: submission.turn_id.clone(),
                    input: submission.input.clone(),
                },
            );
            Ok(DurableAdmission::Reserved)
        })
    }

    fn settle_operation<'a>(
        &'a self,
        key: &'a OperationKey,
        fingerprint: &'a Fingerprint,
        outcome: &'a Value,
        _accepted: bool,
        recorded_at_millis: i64,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>> {
        Box::pin(async move {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            ensure_fence(&state, key.resource(), fencing_token)?;
            let record = state.operations.get(key).ok_or_else(|| {
                DurableStorageError::Integrity("operation was not reserved".to_owned())
            })?;
            if &record.fingerprint != fingerprint {
                return Err(DurableStorageError::Integrity(
                    "operation fingerprint changed".to_owned(),
                ));
            }
            state.operations.insert(
                key.clone(),
                OperationRecord {
                    fingerprint: fingerprint.clone(),
                    state: OperationState::Terminal(outcome.clone()),
                    recorded_at_millis: Some(recorded_at_millis),
                },
            );
            state.pending_submissions.remove(key);
            Ok(())
        })
    }

    fn mark_operation_indeterminate<'a>(
        &'a self,
        key: &'a OperationKey,
        fingerprint: &'a Fingerprint,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>> {
        Box::pin(async move {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            ensure_fence(&state, key.resource(), fencing_token)?;
            let record = state.operations.get(key).ok_or_else(|| {
                DurableStorageError::Integrity("operation was not reserved".to_owned())
            })?;
            if &record.fingerprint != fingerprint {
                return Err(DurableStorageError::Integrity(
                    "operation fingerprint changed".to_owned(),
                ));
            }
            state.operations.insert(
                key.clone(),
                OperationRecord {
                    fingerprint: fingerprint.clone(),
                    state: OperationState::Indeterminate,
                    recorded_at_millis: None,
                },
            );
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
            state
                .pending_submissions
                .retain(|key, _| key.resource() != session);
            state.operations.retain(|key, _| key.resource() != session);
            Ok(())
        })
    }
}
