//! Private file-backed fixture used only by conformance integration tests.

use raep_core::{Fingerprint, OperationKey};
use raep_ports::{
    BoxFuture, DurableAdmission, DurableSessionJournal, DurableStorageError, JournalEntry,
    JournalRecovery, OwnershipLease, PendingExecution, PendingSubmission, SubmissionReservation,
};
use raep_types::UserInput;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct Snapshot {
    entries: BTreeMap<String, Vec<StoredEntry>>,
    high_water: BTreeMap<String, u64>,
    pending_executions: BTreeMap<String, Vec<StoredPendingExecution>>,
    pending_submissions: BTreeMap<String, StoredSubmission>,
    operations: BTreeMap<String, StoredOperation>,
    leases: BTreeMap<String, StoredLease>,
    next_fence: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct StoredEntry {
    sequence: u64,
    envelope: Value,
    operation_principal: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct StoredPendingExecution {
    execution_id: String,
    turn_id: String,
    principal: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct StoredLease {
    resource: String,
    owner: String,
    fencing_token: u64,
    expires_at_millis: i64,
}

impl From<&OwnershipLease> for StoredLease {
    fn from(lease: &OwnershipLease) -> Self {
        Self {
            resource: lease.resource.clone(),
            owner: lease.owner.clone(),
            fencing_token: lease.fencing_token,
            expires_at_millis: lease.expires_at_millis,
        }
    }
}

impl StoredLease {
    fn restore(&self) -> OwnershipLease {
        OwnershipLease {
            resource: self.resource.clone(),
            owner: self.owner.clone(),
            fencing_token: self.fencing_token,
            expires_at_millis: self.expires_at_millis,
        }
    }
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
struct StoredKey {
    principal: String,
    resource: String,
    operation: String,
}

impl From<&OperationKey> for StoredKey {
    fn from(key: &OperationKey) -> Self {
        Self {
            principal: key.principal().to_owned(),
            resource: key.resource().to_owned(),
            operation: key.operation().to_owned(),
        }
    }
}

impl StoredKey {
    fn id(&self) -> String {
        serde_json::to_string(self).expect("fixture key serializes")
    }

    fn restore(&self) -> Result<OperationKey, DurableStorageError> {
        OperationKey::new(
            self.principal.clone(),
            self.resource.clone(),
            self.operation.clone(),
        )
        .map_err(|error| DurableStorageError::Integrity(error.to_string()))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct StoredSubmission {
    fingerprint: String,
    turn_id: String,
    input: UserInput,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct StoredOperation {
    fingerprint: String,
    state: StoredOperationState,
    recorded_at_millis: Option<i64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
enum StoredOperationState {
    InFlight,
    Indeterminate,
    Terminal(Value),
}

/// Private, minimal durable implementation used by process-restart tests.
#[derive(Debug)]
pub struct DurableFixture {
    path: PathBuf,
    state: Mutex<Snapshot>,
}

impl DurableFixture {
    /// Opens an existing fixture snapshot or creates an empty one.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, DurableStorageError> {
        let path = path.as_ref().to_path_buf();
        let state = if path.exists() {
            let bytes = std::fs::read(&path).map_err(backend)?;
            serde_json::from_slice(&bytes).map_err(backend)?
        } else {
            Snapshot::default()
        };
        Ok(Self {
            path,
            state: Mutex::new(state),
        })
    }

    fn update<T>(
        &self,
        update: impl FnOnce(&mut Snapshot) -> Result<T, DurableStorageError>,
    ) -> Result<T, DurableStorageError> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let before = state.clone();
        let result = update(&mut state)?;
        if let Err(error) = self.persist(&state) {
            *state = before;
            return Err(error);
        }
        Ok(result)
    }

    fn persist(&self, state: &Snapshot) -> Result<(), DurableStorageError> {
        let parent = self.path.parent().unwrap_or_else(|| Path::new("."));
        std::fs::create_dir_all(parent).map_err(backend)?;
        let mut temp = self.path.as_os_str().to_owned();
        temp.push(format!(".tmp-{}", std::process::id()));
        let temp = PathBuf::from(temp);
        let bytes = serde_json::to_vec(state).map_err(backend)?;
        use std::io::Write;
        let mut file = std::fs::File::create(&temp).map_err(backend)?;
        file.write_all(&bytes).map_err(backend)?;
        file.sync_all().map_err(backend)?;
        std::fs::rename(&temp, &self.path).map_err(backend)?;
        std::fs::File::open(parent)
            .and_then(|directory| directory.sync_all())
            .map_err(backend)?;
        Ok(())
    }
}

fn backend(error: impl std::fmt::Display) -> DurableStorageError {
    DurableStorageError::Backend(error.to_string())
}

fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}

fn fence(state: &Snapshot, resource: &str, token: u64) -> Result<(), DurableStorageError> {
    if state
        .leases
        .get(resource)
        .is_some_and(|lease| lease.fencing_token == token && lease.expires_at_millis > now_millis())
    {
        Ok(())
    } else {
        Err(DurableStorageError::StaleOwner {
            fencing_token: token,
        })
    }
}

fn key_matches(key: &str, resource: &str) -> bool {
    serde_json::from_str::<StoredKey>(key).is_ok_and(|key| key.resource == resource)
}

fn current_admission(
    state: &Snapshot,
    key: &StoredKey,
    fingerprint: &Fingerprint,
) -> Result<Option<DurableAdmission>, DurableStorageError> {
    let Some(record) = state.operations.get(&key.id()) else {
        return Ok(None);
    };
    if record.fingerprint != fingerprint.as_str() {
        return Ok(Some(DurableAdmission::Conflict));
    }
    Ok(Some(match &record.state {
        StoredOperationState::InFlight => DurableAdmission::InFlight,
        StoredOperationState::Indeterminate => DurableAdmission::Indeterminate,
        StoredOperationState::Terminal(outcome) => DurableAdmission::Replayed {
            outcome: outcome.clone(),
        },
    }))
}

fn expire_operations(
    state: &mut Snapshot,
    resource: &str,
    now: i64,
    retention: i64,
) -> Result<(), DurableStorageError> {
    if retention <= 0 {
        return Err(backend("operation retention must be positive"));
    }
    let cutoff = now.saturating_sub(retention);
    let expired = state
        .operations
        .iter()
        .filter_map(|(id, record)| {
            let key = serde_json::from_str::<StoredKey>(id).ok()?;
            let terminal = matches!(record.state, StoredOperationState::Terminal(_));
            (key.resource == resource
                && terminal
                && record.recorded_at_millis.is_some_and(|time| time < cutoff))
            .then(|| id.clone())
        })
        .collect::<Vec<_>>();
    for id in expired {
        state.operations.remove(&id);
        state.pending_submissions.remove(&id);
    }
    Ok(())
}

fn update_pending(state: &mut Snapshot, entry: &JournalEntry) {
    let kind = entry.envelope.get("type").and_then(Value::as_str);
    let execution_id = entry.envelope["payload"]["execution_id"]
        .as_str()
        .map(str::to_owned);
    let turn_id = entry.envelope["payload"]["turn_id"]
        .as_str()
        .map(str::to_owned);
    let (Some(kind), Some(execution_id), Some(turn_id)) = (kind, execution_id, turn_id) else {
        return;
    };
    let principal = entry.operation_principal.clone().unwrap_or_default();
    let pending = state
        .pending_executions
        .entry(entry.session.clone())
        .or_default();
    match kind {
        "USER_INPUT_ACCEPTED" => {
            let item = StoredPendingExecution {
                execution_id: execution_id.clone(),
                turn_id: turn_id.clone(),
                principal: principal.clone(),
            };
            if let Some(existing) = pending
                .iter_mut()
                .find(|item| item.execution_id == execution_id && item.turn_id == turn_id)
            {
                *existing = item;
            } else {
                pending.push(item);
            }
        }
        "EXECUTION_OBSERVATION" => {
            let observation = &entry.envelope["payload"]["observation"];
            let terminal = observation["kind"].as_str() == Some("settled")
                || (observation["kind"].as_str() == Some("lifecycle")
                    && observation["phase"].as_str() == Some("settled"));
            if terminal {
                pending.retain(|item| item.execution_id != execution_id || item.turn_id != turn_id);
            }
        }
        _ => {}
    }
    if pending.is_empty() {
        state.pending_executions.remove(&entry.session);
    }
}

fn append(state: &mut Snapshot, entry: JournalEntry) {
    update_pending(state, &entry);
    state
        .high_water
        .insert(entry.session.clone(), entry.sequence);
    state
        .entries
        .entry(entry.session)
        .or_default()
        .push(StoredEntry {
            sequence: entry.sequence,
            envelope: entry.envelope,
            operation_principal: entry.operation_principal,
        });
}

fn restore_entries(
    state: &Snapshot,
    session: &str,
) -> Result<Vec<JournalEntry>, DurableStorageError> {
    state
        .entries
        .get(session)
        .into_iter()
        .flatten()
        .map(|entry| {
            Ok(JournalEntry {
                session: session.to_owned(),
                sequence: entry.sequence,
                envelope: entry.envelope.clone(),
                operation_principal: entry.operation_principal.clone(),
            })
        })
        .collect()
}

impl DurableSessionJournal for DurableFixture {
    fn acquire<'a>(
        &'a self,
        resource: &'a str,
        owner: &'a str,
        ttl_millis: i64,
    ) -> BoxFuture<'a, Result<OwnershipLease, DurableStorageError>> {
        Box::pin(async move {
            if owner.is_empty() || ttl_millis <= 0 {
                return Err(backend("owner and positive lease duration are required"));
            }
            self.update(|state| {
                let now = now_millis();
                let expiry = now
                    .checked_add(ttl_millis)
                    .ok_or_else(|| backend("lease overflow"))?;
                if let Some(current) = state.leases.get(resource) {
                    if current.expires_at_millis > now && current.owner != owner {
                        return Err(DurableStorageError::LeaseHeld);
                    }
                    if current.expires_at_millis > now && current.owner == owner {
                        let mut renewed = current.restore();
                        renewed.expires_at_millis = expiry;
                        state
                            .leases
                            .insert(resource.to_owned(), StoredLease::from(&renewed));
                        return Ok(renewed);
                    }
                }
                state.next_fence = state
                    .next_fence
                    .checked_add(1)
                    .ok_or_else(|| backend("fence exhausted"))?;
                let lease = OwnershipLease {
                    resource: resource.to_owned(),
                    owner: owner.to_owned(),
                    fencing_token: state.next_fence,
                    expires_at_millis: expiry,
                };
                state
                    .leases
                    .insert(resource.to_owned(), StoredLease::from(&lease));
                Ok(lease)
            })
        })
    }

    fn release<'a>(
        &'a self,
        lease: &'a OwnershipLease,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>> {
        Box::pin(async move {
            self.update(|state| {
                if state.leases.get(&lease.resource).is_some_and(|held| {
                    held.owner == lease.owner && held.fencing_token == lease.fencing_token
                }) {
                    state.leases.remove(&lease.resource);
                }
                Ok(())
            })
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
            self.update(|state| {
                fence(state, session, fencing_token)?;
                for (key, operation) in state
                    .operations
                    .iter_mut()
                    .filter(|(key, _)| key_matches(key, session))
                {
                    if matches!(operation.state, StoredOperationState::InFlight) {
                        operation.state = StoredOperationState::Indeterminate;
                    }
                    let _ = key;
                }
                let high_water = state.high_water.get(session).copied().unwrap_or(0);
                let mut entries = restore_entries(state, session)?;
                let mut kept = Vec::new();
                let mut bytes = 0usize;
                for entry in entries
                    .drain(..)
                    .rev()
                    .take(max_entries)
                    .collect::<Vec<_>>()
                    .into_iter()
                    .rev()
                {
                    let size = serde_json::to_vec(&entry.envelope).map_err(backend)?.len();
                    if bytes.saturating_add(size) > max_bytes {
                        if kept.is_empty() {
                            return Err(DurableStorageError::RecoveryLimit { max: max_bytes });
                        }
                        break;
                    }
                    bytes += size;
                    kept.push(entry);
                }
                let pending_executions = state
                    .pending_executions
                    .get(session)
                    .cloned()
                    .unwrap_or_default()
                    .into_iter()
                    .map(|item| PendingExecution {
                        execution_id: item.execution_id,
                        turn_id: item.turn_id,
                        principal: item.principal,
                    })
                    .collect::<Vec<_>>();
                if pending_executions.len() > max_operations {
                    return Err(DurableStorageError::RecoveryLimit {
                        max: max_operations,
                    });
                }
                let pending_submissions = state
                    .pending_submissions
                    .iter()
                    .filter(|(key, _)| key_matches(key, session))
                    .map(|(key, item)| {
                        Ok(PendingSubmission {
                            key: serde_json::from_str::<StoredKey>(key)
                                .map_err(backend)?
                                .restore()?,
                            fingerprint: Fingerprint::new(item.fingerprint.clone())
                                .map_err(backend)?,
                            turn_id: item.turn_id.clone(),
                            input: item.input.clone(),
                        })
                    })
                    .collect::<Result<Vec<_>, DurableStorageError>>()?;
                if pending_submissions.len() > max_operations {
                    return Err(DurableStorageError::RecoveryLimit {
                        max: max_operations,
                    });
                }
                Ok(JournalRecovery {
                    high_water,
                    entries: kept,
                    pending_executions,
                    pending_submissions,
                })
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
            fence(&state, session, fencing_token)?;
            let values = state
                .pending_executions
                .get(session)
                .cloned()
                .unwrap_or_default()
                .into_iter()
                .map(|item| PendingExecution {
                    execution_id: item.execution_id,
                    turn_id: item.turn_id,
                    principal: item.principal,
                })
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
            fence(&state, session, fencing_token)?;
            let values = state
                .pending_submissions
                .iter()
                .filter(|(key, _)| key_matches(key, session))
                .map(|(key, item)| {
                    Ok(PendingSubmission {
                        key: serde_json::from_str::<StoredKey>(key)
                            .map_err(backend)?
                            .restore()?,
                        fingerprint: Fingerprint::new(item.fingerprint.clone()).map_err(backend)?,
                        turn_id: item.turn_id.clone(),
                        input: item.input.clone(),
                    })
                })
                .collect::<Result<Vec<_>, DurableStorageError>>()?;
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
            self.update(|state| {
                fence(state, &entry.session, fencing_token)?;
                let expected = state
                    .high_water
                    .get(&entry.session)
                    .copied()
                    .unwrap_or(0)
                    .checked_add(1)
                    .ok_or_else(|| backend("sequence exhausted"))?;
                if entry.sequence != expected {
                    return Err(DurableStorageError::NonContiguous {
                        sequence: entry.sequence,
                        expected,
                    });
                }
                append(state, entry);
                Ok(())
            })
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
                return Err(backend("event and operation resource differ"));
            }
            let stored_key = StoredKey::from(key);
            let stored_id = stored_key.id();
            self.update(|state| {
                fence(state, key.resource(), fencing_token)?;
                let expected = state
                    .high_water
                    .get(key.resource())
                    .copied()
                    .unwrap_or(0)
                    .checked_add(1)
                    .ok_or_else(|| backend("sequence exhausted"))?;
                if entry.sequence != expected {
                    return Err(DurableStorageError::NonContiguous {
                        sequence: entry.sequence,
                        expected,
                    });
                }
                let operation = state
                    .operations
                    .get(&stored_id)
                    .ok_or_else(|| backend("operation was not reserved"))?;
                if operation.fingerprint != fingerprint.as_str() {
                    return Err(backend("fingerprint mismatch"));
                }
                state.operations.insert(
                    stored_id.clone(),
                    StoredOperation {
                        fingerprint: fingerprint.as_str().to_owned(),
                        state: StoredOperationState::Terminal(outcome.clone()),
                        recorded_at_millis: Some(recorded_at_millis),
                    },
                );
                state.pending_submissions.remove(&stored_id);
                append(state, entry);
                Ok(())
            })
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
            let stored_key = StoredKey::from(key);
            let stored_id = stored_key.id();
            self.update(|state| {
                fence(state, key.resource(), fencing_token)?;
                expire_operations(state, key.resource(), now_millis, retention_millis)?;
                if let Some(result) = current_admission(state, &stored_key, fingerprint)? {
                    return Ok(result);
                }
                if state
                    .operations
                    .keys()
                    .filter(|candidate| key_matches(candidate, key.resource()))
                    .count()
                    >= 4096
                {
                    return Err(DurableStorageError::Capacity { max: 4096 });
                }
                state.operations.insert(
                    stored_id,
                    StoredOperation {
                        fingerprint: fingerprint.as_str().to_owned(),
                        state: StoredOperationState::InFlight,
                        recorded_at_millis: None,
                    },
                );
                Ok(DurableAdmission::Reserved)
            })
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
            let stored_key = StoredKey::from(key);
            let stored_id = stored_key.id();
            self.update(|state| {
                fence(state, key.resource(), fencing_token)?;
                expire_operations(
                    state,
                    key.resource(),
                    submission.now_millis,
                    submission.retention_millis,
                )?;
                if let Some(result) = current_admission(state, &stored_key, fingerprint)? {
                    return Ok(result);
                }
                if state
                    .operations
                    .keys()
                    .filter(|candidate| key_matches(candidate, key.resource()))
                    .count()
                    >= 4096
                {
                    return Err(DurableStorageError::Capacity { max: 4096 });
                }
                state.operations.insert(
                    stored_id.clone(),
                    StoredOperation {
                        fingerprint: fingerprint.as_str().to_owned(),
                        state: StoredOperationState::InFlight,
                        recorded_at_millis: None,
                    },
                );
                state.pending_submissions.insert(
                    stored_id,
                    StoredSubmission {
                        fingerprint: fingerprint.as_str().to_owned(),
                        turn_id: submission.turn_id.clone(),
                        input: submission.input.clone(),
                    },
                );
                Ok(DurableAdmission::Reserved)
            })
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
            let stored_key = StoredKey::from(key);
            let stored_id = stored_key.id();
            self.update(|state| {
                fence(state, key.resource(), fencing_token)?;
                let operation = state
                    .operations
                    .get(&stored_id)
                    .ok_or_else(|| backend("operation was not reserved"))?;
                if operation.fingerprint != fingerprint.as_str() {
                    return Err(backend("fingerprint mismatch"));
                }
                state.operations.insert(
                    stored_id.clone(),
                    StoredOperation {
                        fingerprint: fingerprint.as_str().to_owned(),
                        state: StoredOperationState::Terminal(outcome.clone()),
                        recorded_at_millis: Some(recorded_at_millis),
                    },
                );
                state.pending_submissions.remove(&stored_id);
                Ok(())
            })
        })
    }

    fn mark_operation_indeterminate<'a>(
        &'a self,
        key: &'a OperationKey,
        fingerprint: &'a Fingerprint,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>> {
        Box::pin(async move {
            let stored_key = StoredKey::from(key);
            let stored_id = stored_key.id();
            self.update(|state| {
                fence(state, key.resource(), fencing_token)?;
                let operation = state
                    .operations
                    .get(&stored_id)
                    .ok_or_else(|| backend("operation was not reserved"))?;
                if operation.fingerprint != fingerprint.as_str() {
                    return Err(backend("fingerprint mismatch"));
                }
                state.operations.insert(
                    stored_id,
                    StoredOperation {
                        fingerprint: fingerprint.as_str().to_owned(),
                        state: StoredOperationState::Indeterminate,
                        recorded_at_millis: None,
                    },
                );
                Ok(())
            })
        })
    }

    fn remove<'a>(
        &'a self,
        session: &'a str,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>> {
        Box::pin(async move {
            self.update(|state| {
                fence(state, session, fencing_token)?;
                state.entries.remove(session);
                state.high_water.remove(session);
                state.pending_executions.remove(session);
                state
                    .pending_submissions
                    .retain(|key, _| !key_matches(key, session));
                state.operations.retain(|key, _| !key_matches(key, session));
                Ok(())
            })
        })
    }
}
