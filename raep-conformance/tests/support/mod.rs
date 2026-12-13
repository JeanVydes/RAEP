//! Private, single-writer file fixture for conformance and process restarts.
//! The snapshot is replaced atomically. Processes sharing a file run strictly
//! in sequence; there is no interprocess lock or production storage adapter.
use raep_core::{Fingerprint, OperationKey};
use raep_ports::{
    BoxFuture, DurableAdmission, DurableSessionJournal, DurableStorageError, JournalEntry,
    JournalRecovery, OperationIntent, OperationReservation, OwnershipLease, PendingExecution,
    PendingSubmission, PendingWork,
};
use raep_types::{ExecutionId, Response, SessionId, StreamId};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

mod snapshot;
use snapshot::Snapshot;

#[derive(Debug)]
pub struct DurableFixture {
    path: PathBuf,
    transaction: Mutex<()>,
}

impl DurableFixture {
    /// Opens an existing fixture snapshot or creates an empty one.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, DurableStorageError> {
        let path = path.as_ref().to_path_buf();
        let fixture = Self {
            path,
            transaction: Mutex::new(()),
        };
        fixture.load()?;
        Ok(fixture)
    }

    // The snapshot is the only authority. Reopen on each transaction so a
    // cached value cannot hide a missing or malformed persisted field.
    fn load(&self) -> Result<Snapshot, DurableStorageError> {
        match std::fs::read(&self.path) {
            Ok(bytes) => serde_json::from_slice(&bytes).map_err(backend),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Snapshot::default()),
            Err(error) => Err(backend(error)),
        }
    }

    /// Absolute Unix millisecond deadline, for deterministic restart coordination.
    pub fn lease_deadline_ms(&self, session: &str) -> Result<Option<i64>, DurableStorageError> {
        Ok(self
            .load()?
            .leases
            .get(session)
            .map(|lease| lease.expires_at_millis))
    }

    /// Inspect the crash window without acquiring a lease or turning pending work indeterminate.
    pub fn inspect(&self, session: &str) -> Result<(u64, PendingWork), DurableStorageError> {
        match self.load()?.sessions.get(session) {
            Some(s) => Ok((s.high_water(), s.pending(4096)?)),
            None => Ok((0, PendingWork::default())),
        }
    }

    fn update<T>(
        &self,
        update: impl FnOnce(&mut Snapshot) -> Result<T, DurableStorageError>,
    ) -> Result<T, DurableStorageError> {
        let _transaction = self
            .transaction
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut state = self.load()?;
        let result = update(&mut state)?;
        self.persist(&state)?;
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
                        let mut renewed = current.clone();
                        renewed.expires_at_millis = expiry;
                        state.leases.insert(resource.to_owned(), renewed.clone());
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
                state.leases.insert(resource.to_owned(), lease.clone());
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
        token: u64,
    ) -> BoxFuture<'a, Result<JournalRecovery, DurableStorageError>> {
        Box::pin(async move {
            self.update(|state| {
                fence(state, session, token)?;
                state
                    .sessions
                    .entry(session.to_owned())
                    .or_default()
                    .recover(max_entries, max_bytes, max_operations)
            })
        })
    }
    fn pending_work<'a>(
        &'a self,
        session: &'a str,
        max_operations: usize,
        token: u64,
    ) -> BoxFuture<'a, Result<PendingWork, DurableStorageError>> {
        Box::pin(async move {
            let _transaction = self
                .transaction
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let state = self.load()?;
            fence(&state, session, token)?;
            match state.sessions.get(session) {
                Some(s) => s.pending(max_operations),
                None => Ok(PendingWork::default()),
            }
        })
    }
    fn append<'a>(
        &'a self,
        entry: JournalEntry,
        token: u64,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>> {
        Box::pin(async move {
            self.update(|state| state.session(entry.session(), token)?.append(entry))
        })
    }
    fn append_and_settle_operation<'a>(
        &'a self,
        entry: JournalEntry,
        key: &'a OperationKey,
        fingerprint: &'a Fingerprint,
        outcome: &'a Response,
        now: i64,
        token: u64,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>> {
        Box::pin(async move {
            self.update(|state| {
                let session = state.session(entry.session(), token)?;
                entry.validate_operation(key)?;
                if matches!(
                    outcome,
                    Response::Accepted(_)
                        | Response::Invoked(raep_types::InvocationOutcome::Started(_))
                ) {
                    entry.validate_submission(key, outcome)?;
                }
                session.settle(key, fingerprint, outcome, now)?;
                session.append(entry)
            })?;
            after_commit(outcome);
            Ok(())
        })
    }
    fn reserve_operation<'a>(
        &'a self,
        reservation: &'a OperationReservation,
        token: u64,
    ) -> BoxFuture<'a, Result<DurableAdmission, DurableStorageError>> {
        Box::pin(async move {
            self.update(|state| {
                state
                    .session(&reservation.session, token)?
                    .reserve(reservation)
            })
        })
    }
    fn settle_operation<'a>(
        &'a self,
        session: &'a SessionId,
        key: &'a OperationKey,
        fingerprint: &'a Fingerprint,
        outcome: &'a Response,
        now: i64,
        token: u64,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>> {
        Box::pin(async move {
            self.update(|state| {
                state
                    .session(session, token)?
                    .settle(key, fingerprint, outcome, now)
            })?;
            after_commit(outcome);
            Ok(())
        })
    }
    fn mark_operation_indeterminate<'a>(
        &'a self,
        session: &'a SessionId,
        key: &'a OperationKey,
        fingerprint: &'a Fingerprint,
        token: u64,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>> {
        Box::pin(async move {
            self.update(|state| state.session(session, token)?.interrupt(key, fingerprint))
        })
    }
    fn remove<'a>(
        &'a self,
        session: &'a str,
        token: u64,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>> {
        Box::pin(async move {
            self.update(|state| {
                fence(state, session, token)?;
                state.sessions.remove(session);
                Ok(())
            })
        })
    }
}

// Only the subprocess exercising the response-loss window sets this variable.
// update() has already synced the replacement and its parent directory.
fn after_commit(outcome: &Response) {
    if matches!(outcome, Response::Accepted(_))
        && std::env::var("RAEP_TEST_EXIT_AFTER_COMMIT").as_deref() == Ok("1")
    {
        std::process::exit(87);
    }
}
