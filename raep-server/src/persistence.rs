#![warn(missing_docs)]

//! Durable session journal composition.
//!
//! The adapter composes the independent journal and ownership ports without
//! making a database mandatory for the protocol server. It takes a per-session
//! lock to preserve publication order. The current port traits require mutable
//! access, so one adapter instance also serializes access to each shared port
//! value while its I/O future is pending. `SqliteStore` additionally owns one
//! serialized worker connection; this is a measurable cross-session
//! throughput limit, not a claim of parallel database operations.

use raep_ports::{BoxFuture, JournalEntry, JournalStore, OwnershipLease, OwnershipPort};
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use tokio::sync::Mutex as AsyncMutex;

/// A bounded recovery snapshot for one session.
#[derive(Clone, Debug, PartialEq)]
pub struct JournalRecovery {
    /// Durable high-water mark, including events older than replay retention.
    pub high_water: u64,
    /// Recent retained entries, oldest first.
    pub entries: Vec<JournalEntry>,
    /// Executions accepted but not yet represented by a terminal observation.
    pub pending_executions: Vec<raep_ports::PendingExecution>,
}

/// Durable journal operations required by a production protocol server.
pub trait DurableSessionJournal: Send + Sync + std::fmt::Debug {
    /// Loads a bounded tail of a session's journal and its durable cursor.
    fn recover<'a>(
        &'a self,
        session: &'a str,
        max_items: usize,
        max_bytes: usize,
        max_operations: usize,
    ) -> BoxFuture<'a, Result<JournalRecovery, String>>;

    /// Refreshes the bounded durable set of executions without a terminal result.
    fn pending_executions<'a>(
        &'a self,
        session: &'a str,
        max_operations: usize,
    ) -> BoxFuture<'a, Result<Vec<raep_ports::PendingExecution>, String>>;

    /// Appends one sequenced event durably before it becomes live.
    fn append<'a>(&'a self, entry: JournalEntry) -> BoxFuture<'a, Result<(), String>>;

    /// Reserves or classifies a request's durable idempotency key.
    fn reserve_operation<'a>(
        &'a self,
        key: &'a raep_core::OperationKey,
        fingerprint: &'a raep_core::Fingerprint,
    ) -> BoxFuture<'a, Result<raep_ports::DurableAdmission, String>>;

    /// Persists a successful or rejected operation outcome.
    fn settle_operation<'a>(
        &'a self,
        key: &'a raep_core::OperationKey,
        fingerprint: &'a raep_core::Fingerprint,
        outcome: &'a serde_json::Value,
        accepted: bool,
        recorded_at_millis: i64,
    ) -> BoxFuture<'a, Result<(), String>>;

    /// Marks an admitted operation indeterminate without making it retryable.
    fn mark_operation_indeterminate<'a>(
        &'a self,
        key: &'a raep_core::OperationKey,
        fingerprint: &'a raep_core::Fingerprint,
    ) -> BoxFuture<'a, Result<(), String>>;

    /// Removes a session's retained journal after its owner has fenced writes.
    fn remove<'a>(&'a self, session: &'a str) -> BoxFuture<'a, Result<(), String>>;
}

/// Adapts journal and ownership ports to the server's durable publication
/// boundary.
pub struct DurableJournalAdapter<J, O> {
    journal: Arc<AsyncMutex<J>>,
    ownership: Arc<AsyncMutex<O>>,
    owner: String,
    lease_ttl_millis: i64,
    session_locks: Mutex<BTreeMap<String, Weak<AsyncMutex<()>>>>,
}

impl<J, O> std::fmt::Debug for DurableJournalAdapter<J, O> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DurableJournalAdapter")
            .field("owner", &self.owner)
            .field("lease_ttl_millis", &self.lease_ttl_millis)
            .finish_non_exhaustive()
    }
}

impl<J, O> DurableJournalAdapter<J, O> {
    /// Creates a per-session fenced adapter around independently installed
    /// journal and ownership ports.
    ///
    /// The port values are guarded separately. The adapter never holds a
    /// server directory lock while waiting for I/O. Its resource lock preserves
    /// same-session ordering; the shared mutable port guards are held across
    /// port calls and currently serialize different resources on one adapter.
    ///
    /// # Errors
    ///
    /// Returns an error when the owner is empty or the lease duration is not
    /// positive.
    pub fn new(
        journal: Arc<AsyncMutex<J>>,
        ownership: Arc<AsyncMutex<O>>,
        owner: impl Into<String>,
        lease_ttl_millis: i64,
    ) -> Result<Self, &'static str> {
        let owner = owner.into();
        if owner.trim().is_empty() || lease_ttl_millis <= 0 {
            return Err("durable journal owner and positive lease duration are required");
        }
        Ok(Self {
            journal,
            ownership,
            owner,
            lease_ttl_millis,
            session_locks: Mutex::new(BTreeMap::new()),
        })
    }

    fn session_lock(&self, session: &str) -> Arc<AsyncMutex<()>> {
        let mut locks = self
            .session_locks
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        locks.retain(|_, lock| lock.strong_count() > 0);
        if let Some(lock) = locks.get(session).and_then(Weak::upgrade) {
            return lock;
        }
        let lock = Arc::new(AsyncMutex::new(()));
        locks.insert(session.to_owned(), Arc::downgrade(&lock));
        lock
    }
}

impl<J, O> DurableSessionJournal for DurableJournalAdapter<J, O>
where
    J: JournalStore + raep_ports::IdempotencyStore + Send + 'static,
    O: OwnershipPort + Send + 'static,
{
    fn recover<'a>(
        &'a self,
        session: &'a str,
        max_items: usize,
        max_bytes: usize,
        max_operations: usize,
    ) -> BoxFuture<'a, Result<JournalRecovery, String>> {
        Box::pin(async move {
            if max_items == 0 || max_bytes == 0 || max_operations == 0 {
                return Err("journal recovery limits must be positive".to_owned());
            }
            let lock = self.session_lock(session);
            let _session_guard = lock.lock().await;
            let lease = self
                .ownership
                .lock()
                .await
                .acquire(session, &self.owner, self.lease_ttl_millis)
                .await
                .map_err(|error| error.to_string())?;
            raep_ports::IdempotencyStore::recover(
                &mut *self.journal.lock().await,
                session,
                max_operations,
                lease.fencing_token,
            )
            .await
            .map_err(|error| error.to_string())?;
            let high_water = self
                .journal
                .lock()
                .await
                .high_water(session)
                .await
                .map_err(|error| error.to_string())?
                .unwrap_or(0);
            let pending_executions = raep_ports::JournalStore::pending_executions(
                &mut *self.journal.lock().await,
                session,
                max_operations,
                lease.fencing_token,
            )
            .await
            .map_err(|error| error.to_string())?;
            let window_items = u64::try_from(max_items).unwrap_or(u64::MAX);
            let mut cursor = high_water.saturating_sub(window_items);
            let mut entries = VecDeque::<JournalEntry>::new();
            let mut retained_bytes = 0usize;
            while cursor < high_water {
                let page = self
                    .journal
                    .lock()
                    .await
                    .read_after(session, cursor, max_items.min(256), max_bytes)
                    .await
                    .map_err(|error| error.to_string())?;
                if page.truncated {
                    let oldest = page.oldest.ok_or_else(|| {
                        "truncated journal page has no oldest sequence".to_owned()
                    })?;
                    let retained_start = oldest.saturating_sub(1);
                    if retained_start > cursor {
                        cursor = retained_start;
                        continue;
                    }
                }
                if page.entries.is_empty() {
                    return Err("journal scan stopped before its high-water mark".to_owned());
                }
                for entry in page.entries {
                    let expected = cursor
                        .checked_add(1)
                        .ok_or_else(|| "journal sequence space is exhausted".to_owned())?;
                    if entry.sequence != expected || entry.session != session {
                        return Err("journal scan found a sequence or session gap".to_owned());
                    }
                    cursor = entry.sequence;
                    let size = serde_json::to_vec(&entry.envelope)
                        .map_err(|error| error.to_string())?
                        .len();
                    if size > max_bytes {
                        return Err("journal entry exceeds the recovery byte limit".to_owned());
                    }
                    retained_bytes = retained_bytes.saturating_add(size);
                    entries.push_back(entry.clone());
                    while entries.len() > max_items || retained_bytes > max_bytes {
                        if let Some(removed) = entries.pop_front() {
                            retained_bytes = retained_bytes.saturating_sub(
                                serde_json::to_vec(&removed.envelope)
                                    .map_err(|error| error.to_string())?
                                    .len(),
                            );
                        }
                    }
                }
            }
            if cursor != high_water {
                return Err("journal scan did not reach its high-water mark".to_owned());
            }
            Ok(JournalRecovery {
                high_water,
                entries: entries.into_iter().collect(),
                pending_executions,
            })
        })
    }

    fn pending_executions<'a>(
        &'a self,
        session: &'a str,
        max_operations: usize,
    ) -> BoxFuture<'a, Result<Vec<raep_ports::PendingExecution>, String>> {
        Box::pin(async move {
            if max_operations == 0 {
                return Err("pending execution recovery limit must be positive".to_owned());
            }
            let lock = self.session_lock(session);
            let _session_guard = lock.lock().await;
            let lease = self
                .ownership
                .lock()
                .await
                .acquire(session, &self.owner, self.lease_ttl_millis)
                .await
                .map_err(|error| error.to_string())?;
            raep_ports::JournalStore::pending_executions(
                &mut *self.journal.lock().await,
                session,
                max_operations,
                lease.fencing_token,
            )
            .await
            .map_err(|error| error.to_string())
        })
    }

    fn append<'a>(&'a self, entry: JournalEntry) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let lock = self.session_lock(&entry.session);
            let _session_guard = lock.lock().await;
            let lease: OwnershipLease = self
                .ownership
                .lock()
                .await
                .acquire(&entry.session, &self.owner, self.lease_ttl_millis)
                .await
                .map_err(|error| error.to_string())?;
            self.journal
                .lock()
                .await
                .append(std::slice::from_ref(&entry), lease.fencing_token)
                .await
                .map_err(|error| error.to_string())
        })
    }

    fn reserve_operation<'a>(
        &'a self,
        key: &'a raep_core::OperationKey,
        fingerprint: &'a raep_core::Fingerprint,
    ) -> BoxFuture<'a, Result<raep_ports::DurableAdmission, String>> {
        Box::pin(async move {
            let lock = self.session_lock(key.resource());
            let _session_guard = lock.lock().await;
            let lease = self
                .ownership
                .lock()
                .await
                .acquire(key.resource(), &self.owner, self.lease_ttl_millis)
                .await
                .map_err(|error| error.to_string())?;
            self.journal
                .lock()
                .await
                .reserve(key, fingerprint, lease.fencing_token)
                .await
                .map_err(|error| error.to_string())
        })
    }

    fn settle_operation<'a>(
        &'a self,
        key: &'a raep_core::OperationKey,
        fingerprint: &'a raep_core::Fingerprint,
        outcome: &'a serde_json::Value,
        accepted: bool,
        recorded_at_millis: i64,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let lock = self.session_lock(key.resource());
            let _session_guard = lock.lock().await;
            let lease = self
                .ownership
                .lock()
                .await
                .acquire(key.resource(), &self.owner, self.lease_ttl_millis)
                .await
                .map_err(|error| error.to_string())?;
            self.journal
                .lock()
                .await
                .settle(
                    key,
                    fingerprint,
                    outcome,
                    accepted,
                    recorded_at_millis,
                    lease.fencing_token,
                )
                .await
                .map_err(|error| error.to_string())
        })
    }

    fn mark_operation_indeterminate<'a>(
        &'a self,
        key: &'a raep_core::OperationKey,
        fingerprint: &'a raep_core::Fingerprint,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let lock = self.session_lock(key.resource());
            let _session_guard = lock.lock().await;
            let lease = self
                .ownership
                .lock()
                .await
                .acquire(key.resource(), &self.owner, self.lease_ttl_millis)
                .await
                .map_err(|error| error.to_string())?;
            self.journal
                .lock()
                .await
                .mark_indeterminate(key, fingerprint, lease.fencing_token)
                .await
                .map_err(|error| error.to_string())
        })
    }

    fn remove<'a>(&'a self, session: &'a str) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let lock = self.session_lock(session);
            let _session_guard = lock.lock().await;
            let lease = self
                .ownership
                .lock()
                .await
                .acquire(session, &self.owner, self.lease_ttl_millis)
                .await
                .map_err(|error| error.to_string())?;
            raep_ports::IdempotencyStore::remove(
                &mut *self.journal.lock().await,
                session,
                lease.fencing_token,
            )
            .await
            .map_err(|error| error.to_string())?;
            raep_ports::JournalStore::remove(&mut *self.journal.lock().await, session)
                .await
                .map_err(|error| error.to_string())?;
            self.ownership
                .lock()
                .await
                .release(&lease)
                .await
                .map_err(|error| error.to_string())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn per_session_locks_do_not_grow_with_session_churn() {
        let adapter = DurableJournalAdapter::<(), ()>::new(
            Arc::new(AsyncMutex::new(())),
            Arc::new(AsyncMutex::new(())),
            "owner:one",
            1_000,
        )
        .expect("valid adapter");

        for index in 0..10_000 {
            drop(adapter.session_lock(&format!("session-{index}")));
        }

        assert!(
            adapter
                .session_locks
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .len()
                <= 1
        );
        let first = adapter.session_lock("active");
        let second = adapter.session_lock("active");
        assert!(Arc::ptr_eq(&first, &second));
    }
}
