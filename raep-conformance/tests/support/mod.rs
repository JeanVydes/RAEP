//! Private, single-writer file fixture for conformance and process restarts.
//! The snapshot is replaced atomically. Processes sharing a file run strictly
//! in sequence; there is no interprocess lock or production storage adapter.
use raep_core::{Fingerprint, OperationKey};
use raep_ports::{
    BoxFuture, CloseSettlement, DurableAdmission, DurableSessionJournal, DurableStorageError,
    JournalEntry, JournalRecovery, OperationIntent, OperationReservation, OwnershipLease,
    PendingExecution, PendingSubmission, PendingWork,
};
use raep_reference::*;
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

mod persistence;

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

impl DurableSessionJournal<ReferenceDomain> for DurableFixture {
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
    ) -> BoxFuture<'a, Result<JournalRecovery<ReferenceDomain>, DurableStorageError>> {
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
    ) -> BoxFuture<'a, Result<PendingWork<ReferenceDomain>, DurableStorageError>> {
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
        entry: JournalEntry<ReferenceDomain>,
        token: u64,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>> {
        Box::pin(async move {
            self.update(|state| state.session(entry.session(), token)?.append(entry))
        })
    }
    fn append_and_settle_operation<'a>(
        &'a self,
        entry: JournalEntry<ReferenceDomain>,
        key: &'a OperationKey<ReferenceResource>,
        fingerprint: &'a Fingerprint,
        outcome: &'a Response,
        now: i64,
        token: u64,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>> {
        Box::pin(async move {
            self.update(|state| {
                let session = state.session(entry.session(), token)?;
                entry.validate_operation(key)?;
                session.prevent_close_append(key, outcome)?;
                if matches!(
                    outcome,
                    Response::Accepted(_)
                        | Response::Invoked(raep_reference::InvocationOutcome::Started(_))
                ) {
                    entry.validate_submission(key, outcome)?;
                }
                session.settle(key, fingerprint, outcome, (now, token))?;
                session.append(entry)
            })?;
            after_commit(outcome);
            Ok(())
        })
    }
    fn reserve_operation<'a>(
        &'a self,
        reservation: &'a OperationReservation<ReferenceDomain>,
        token: u64,
    ) -> BoxFuture<'a, Result<DurableAdmission<ReferenceDomain>, DurableStorageError>> {
        Box::pin(async move {
            self.update(|state| {
                fence(state, reservation.session.as_str(), token)?;
                if state.sessions.iter().any(|(session, other)| {
                    session != reservation.session.as_str() && other.contains(&reservation.key)
                }) {
                    return Ok(DurableAdmission::Conflict);
                }
                state
                    .sessions
                    .entry(reservation.session.to_string())
                    .or_default()
                    .reserve(reservation, token)
            })
        })
    }
    fn settle_operation<'a>(
        &'a self,
        session: &'a SessionId,
        key: &'a OperationKey<ReferenceResource>,
        fingerprint: &'a Fingerprint,
        outcome: &'a Response,
        now: i64,
        token: u64,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>> {
        Box::pin(async move {
            self.update(|state| {
                state
                    .session(session, token)?
                    .settle(key, fingerprint, outcome, (now, token))
            })?;
            after_commit(outcome);
            Ok(())
        })
    }
    fn settle_closed<'a>(
        &'a self,
        session: &'a SessionId,
        key: &'a OperationKey<ReferenceResource>,
        fingerprint: &'a Fingerprint,
        now: i64,
        token: u64,
    ) -> BoxFuture<'a, Result<CloseSettlement, DurableStorageError>> {
        Box::pin(async move {
            let outcome = self.update(|state| {
                state
                    .session(session, token)?
                    .settle_closed(session, key, fingerprint, now, token)
            })?;
            if outcome == CloseSettlement::Confirmed {
                after_commit(&Response::Closed(session.clone()));
            }
            Ok(outcome)
        })
    }
    fn mark_operation_indeterminate<'a>(
        &'a self,
        session: &'a SessionId,
        key: &'a OperationKey<ReferenceResource>,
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
    let window = std::env::var("RAEP_TEST_EXIT_AFTER_COMMIT");
    if (matches!(outcome, Response::Accepted(_)) && window.as_deref() == Ok("1"))
        || (matches!(outcome, Response::Closed(_)) && window.as_deref() == Ok("close"))
    {
        std::process::exit(87);
    }
}
