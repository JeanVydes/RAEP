#![warn(missing_docs)]

use raep_ports::{
    JournalEntry, JournalError, JournalStore, JournalWindow, OwnershipLease, OwnershipPort,
};
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use thiserror::Error;

/// Whether an adapter's state survives a process restart.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Durability {
    /// State lives in the process only and is lost on restart.
    Volatile,
    /// State survives a restart of the process.
    Durable,
}

/// Failure of a [`MemoryJournal`] operation.
#[derive(Clone, Debug, Error, PartialEq)]
pub enum MemoryJournalError {
    /// The journal contract rejected the operation.
    #[error(transparent)]
    Journal(#[from] JournalError),
    /// The session sequence space is exhausted: no sequence remains.
    #[error("the journal sequence space is exhausted")]
    SequenceExhausted,
}

/// A volatile, bounded, in-memory journal with fenced appends.
///
/// It implements [`JournalStore`] for tests and local development only. Its
/// state lives in process memory, so [`MemoryJournal::DURABILITY`] is
/// [`Durability::Volatile`]: it provides no durable recovery and must not back
/// a deployment that advertises it. A restart loses every session.
///
/// Each session retains at most the configured number of entries, while its
/// high-water mark is tracked independently of eviction and survives it.
/// Appends are fenced by an owner token installed from an ownership
/// acquisition ([`MemoryJournal::set_owner_token`]); a batch append is
/// validated in full before anything is written, so it is all-or-nothing.
///
/// [`JournalStore::remove`] purges a session completely: retained entries, the
/// owner token and the high-water mark. A session appended to after removal
/// starts again at sequence 1, which is why removal belongs to the end of a
/// session's retention and not to ordinary cleanup.
///
/// Construction requires a positive capacity and there is no `Default`:
///
/// ```compile_fail
/// # use raep_memory::MemoryJournal;
/// let _ = MemoryJournal::default();
/// ```
///
/// ```compile_fail
/// # use raep_memory::MemoryJournal;
/// let _ = MemoryJournal::with_capacity(0);
/// ```
#[derive(Debug)]
pub struct MemoryJournal {
    entries: BTreeMap<String, Vec<JournalEntry>>,
    pending_executions:
        BTreeMap<String, BTreeMap<(String, String, String), raep_ports::PendingExecution>>,
    owner_token: BTreeMap<String, u64>,
    high_water: BTreeMap<String, u64>,
    max_entries: NonZeroUsize,
}

impl MemoryJournal {
    /// Declares that this adapter does not survive a process restart.
    pub const DURABILITY: Durability = Durability::Volatile;

    /// Creates a journal retaining at most `max_entries` entries per session.
    ///
    /// The high-water mark of a session is not bounded by this retention: it
    /// only bounds replayable history.
    pub fn with_capacity(max_entries: NonZeroUsize) -> Self {
        Self {
            entries: BTreeMap::new(),
            pending_executions: BTreeMap::new(),
            owner_token: BTreeMap::new(),
            high_water: BTreeMap::new(),
            max_entries,
        }
    }

    /// Records the fencing token of a session's current owner.
    ///
    /// The token must come from an ownership acquisition; [`JournalStore::append`]
    /// never establishes ownership by itself. Zero, and any token that is not
    /// strictly greater than the recorded one, is rejected as
    /// [`JournalError::StaleOwner`], so an older lease cannot regain
    /// ownership of a session.
    pub fn set_owner_token(&mut self, session: &str, token: u64) -> Result<(), JournalError> {
        let current = self.owner_token.get(session).copied().unwrap_or(0);
        if token <= current {
            return Err(JournalError::StaleOwner { token });
        }
        self.owner_token.insert(session.to_owned(), token);
        Ok(())
    }

    /// Returns the retained entries of a session.
    pub fn entries(&self, session: &str) -> &[JournalEntry] {
        self.entries.get(session).map_or(&[], Vec::as_slice)
    }
}

fn update_pending_executions(
    index: &mut BTreeMap<String, BTreeMap<(String, String, String), raep_ports::PendingExecution>>,
    entry: &JournalEntry,
) {
    let kind = entry
        .envelope
        .get("type")
        .and_then(serde_json::Value::as_str);
    let execution_id = entry.envelope["payload"]["execution_id"]
        .as_str()
        .map(str::to_owned);
    let turn_id = entry.envelope["payload"]["turn_id"]
        .as_str()
        .map(str::to_owned);
    let (Some(kind), Some(execution_id), Some(turn_id)) = (kind, execution_id, turn_id) else {
        return;
    };
    let session = index.entry(entry.session.clone()).or_default();
    let principal = entry.operation_principal.clone().unwrap_or_default();
    let key = (execution_id.clone(), turn_id.clone(), principal.clone());
    match kind {
        "USER_INPUT_ACCEPTED" => {
            session.insert(
                key,
                raep_ports::PendingExecution {
                    execution_id,
                    turn_id,
                    principal,
                },
            );
        }
        "EXECUTION_OBSERVATION" if terminal_observation(&entry.envelope) => {
            session
                .retain(|(execution, turn, _), _| execution != &execution_id || turn != &turn_id);
        }
        _ => {}
    }
    if session.is_empty() {
        index.remove(&entry.session);
    }
}

fn terminal_observation(envelope: &serde_json::Value) -> bool {
    let observation = &envelope["payload"]["observation"];
    observation["kind"].as_str() == Some("settled")
        || (observation["kind"].as_str() == Some("lifecycle")
            && observation["phase"].as_str() == Some("settled"))
}

impl JournalStore for MemoryJournal {
    type Error = MemoryJournalError;

    fn append<'a>(
        &'a mut self,
        entries: &'a [JournalEntry],
        fencing_token: u64,
    ) -> raep_ports::BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async move {
            // Validate the whole batch against the prospective state first:
            // a failure at any position leaves the journal unchanged.
            let mut next_sequences: BTreeMap<&str, Option<u64>> = BTreeMap::new();
            for entry in entries {
                let session = entry.session.as_str();
                let owner =
                    self.owner_token
                        .get(session)
                        .copied()
                        .ok_or(JournalError::StaleOwner {
                            token: fencing_token,
                        })?;
                if owner != fencing_token {
                    return Err(JournalError::StaleOwner {
                        token: fencing_token,
                    }
                    .into());
                }
                let expected = match next_sequences.get(session) {
                    Some(expected) => *expected,
                    None => {
                        let expected = self
                            .high_water
                            .get(session)
                            .map_or(Some(1), |high| high.checked_add(1));
                        next_sequences.insert(session, expected);
                        expected
                    }
                };
                let expected = expected.ok_or(MemoryJournalError::SequenceExhausted)?;
                if entry.sequence != expected {
                    return Err(JournalError::NonContiguous {
                        sequence: entry.sequence,
                        expected,
                    }
                    .into());
                }
                next_sequences.insert(session, expected.checked_add(1));
            }
            // Commit: this phase cannot fail.
            let max = self.max_entries.get();
            for entry in entries {
                update_pending_executions(&mut self.pending_executions, entry);
                let log = self.entries.entry(entry.session.clone()).or_default();
                log.push(entry.clone());
                if let Some(excess) = log.len().checked_sub(max).filter(|excess| *excess > 0) {
                    log.drain(..excess);
                }
                self.high_water
                    .insert(entry.session.clone(), entry.sequence);
            }
            Ok(())
        })
    }

    fn read_after<'a>(
        &'a self,
        session: &'a str,
        after: u64,
        max_items: usize,
        max_bytes: usize,
    ) -> raep_ports::BoxFuture<'a, Result<JournalWindow, Self::Error>> {
        Box::pin(async move {
            let log = self.entries.get(session).map_or(&[][..], Vec::as_slice);
            let oldest = log.first().map(|entry| entry.sequence);
            let newest = log.last().map(|entry| entry.sequence);
            let truncated = oldest
                .zip(after.checked_add(1))
                .is_some_and(|(oldest, requested)| requested < oldest);
            // Bound the work, not just the output: stop at the requested item
            // and byte budgets while walking, never after building the page.
            let mut bytes = 0usize;
            let mut entries = Vec::new();
            for entry in log.iter().filter(|entry| entry.sequence > after) {
                if entries.len() >= max_items {
                    break;
                }
                // `Value` formats itself; no extra dependency is needed.
                let size = entry.envelope.to_string().len();
                let Some(next_bytes) = bytes.checked_add(size) else {
                    break;
                };
                if next_bytes > max_bytes {
                    break;
                }
                bytes = next_bytes;
                entries.push(entry.clone());
            }
            Ok(JournalWindow {
                entries,
                oldest,
                newest,
                truncated,
            })
        })
    }

    fn high_water<'a>(
        &'a self,
        session: &'a str,
    ) -> raep_ports::BoxFuture<'a, Result<Option<u64>, Self::Error>> {
        Box::pin(async move { Ok(self.high_water.get(session).copied()) })
    }

    fn pending_executions<'a>(
        &'a mut self,
        session: &'a str,
        max_items: usize,
        fencing_token: u64,
    ) -> raep_ports::BoxFuture<'a, Result<Vec<raep_ports::PendingExecution>, Self::Error>> {
        Box::pin(async move {
            if self.owner_token.get(session).copied() != Some(fencing_token) {
                return Err(JournalError::StaleOwner {
                    token: fencing_token,
                }
                .into());
            }
            let pending = self.pending_executions.get(session);
            if pending.is_some_and(|executions| executions.len() > max_items) {
                return Err(JournalError::RecoveryLimit { max: max_items }.into());
            }
            Ok(self
                .pending_executions
                .get(session)
                .into_iter()
                .flat_map(|executions| executions.values())
                .take(max_items)
                .cloned()
                .collect())
        })
    }

    fn remove<'a>(
        &'a mut self,
        session: &'a str,
    ) -> raep_ports::BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async move {
            self.entries.remove(session);
            self.pending_executions.remove(session);
            self.owner_token.remove(session);
            self.high_water.remove(session);
            Ok(())
        })
    }
}

/// Failure of a [`MemoryOwnership`] operation.
#[derive(Clone, Debug, Error, PartialEq)]
pub enum MemoryOwnershipError {
    /// Another owner holds an unexpired lease on the resource.
    #[error("lease held by {owner} until {expires_at_millis}")]
    LeaseHeld {
        /// Current lease owner.
        owner: String,
        /// Absolute expiry of the current lease in Unix milliseconds.
        expires_at_millis: i64,
    },
    /// The fencing token space is exhausted.
    #[error("the fencing token space is exhausted")]
    TokenExhausted,
    /// The lease deadline does not fit the millisecond timeline.
    #[error("the lease deadline overflows the millisecond timeline")]
    DeadlineOverflow,
    /// The requested lease duration is not positive.
    #[error("lease ttl must be positive, got {ttl_millis}")]
    InvalidTtl {
        /// Requested duration in milliseconds.
        ttl_millis: i64,
    },
    /// The clock was asked to move backwards, which would un-expire a lease.
    #[error("the clock cannot move backwards from {current} to {requested}")]
    ClockWentBackwards {
        /// Current timestamp.
        current: i64,
        /// Requested timestamp.
        requested: i64,
    },
}

/// A single-process ownership adapter with monotonically increasing tokens.
///
/// Leases are held in process memory and expire against an explicit clock that
/// the caller advances with [`MemoryOwnership::advance_to`]. An unexpired lease
/// held by another owner cannot be acquired; an expired lease can be taken over
/// by any owner, and every acquisition or renewal returns a strictly greater
/// fencing token. A non-positive `ttl_millis` is rejected: a lease that is
/// already expired would grant no exclusivity while still consuming a token.
#[derive(Debug, Default)]
pub struct MemoryOwnership {
    leases: BTreeMap<String, OwnershipLease>,
    next_token: u64,
    now_millis: i64,
}

impl MemoryOwnership {
    /// Returns the timestamp leases are evaluated against.
    pub fn now_millis(&self) -> i64 {
        self.now_millis
    }

    /// Moves the clock forward to `now_millis`.
    ///
    /// Returns [`MemoryOwnershipError::ClockWentBackwards`] when the requested
    /// timestamp precedes the current one: moving time backwards would revive
    /// an expired lease.
    pub fn advance_to(&mut self, now_millis: i64) -> Result<(), MemoryOwnershipError> {
        if now_millis < self.now_millis {
            return Err(MemoryOwnershipError::ClockWentBackwards {
                current: self.now_millis,
                requested: now_millis,
            });
        }
        self.now_millis = now_millis;
        Ok(())
    }
}

impl OwnershipPort for MemoryOwnership {
    type Error = MemoryOwnershipError;

    fn acquire<'a>(
        &'a mut self,
        resource: &'a str,
        owner: &'a str,
        ttl_millis: i64,
    ) -> raep_ports::BoxFuture<'a, Result<OwnershipLease, Self::Error>> {
        Box::pin(async move {
            if ttl_millis <= 0 {
                return Err(MemoryOwnershipError::InvalidTtl { ttl_millis });
            }
            let now = self.now_millis;
            let expires_at_millis = now
                .checked_add(ttl_millis)
                .ok_or(MemoryOwnershipError::DeadlineOverflow)?;
            let blocked = self
                .leases
                .get(resource)
                .filter(|held| held.is_valid_at(now) && held.owner != owner);
            if let Some(held) = blocked {
                return Err(MemoryOwnershipError::LeaseHeld {
                    owner: held.owner.clone(),
                    expires_at_millis: held.expires_at_millis,
                });
            }
            let fencing_token = self
                .next_token
                .checked_add(1)
                .ok_or(MemoryOwnershipError::TokenExhausted)?;
            self.next_token = fencing_token;
            let lease = OwnershipLease {
                resource: resource.to_owned(),
                owner: owner.to_owned(),
                fencing_token,
                expires_at_millis,
            };
            self.leases.insert(resource.to_owned(), lease.clone());
            Ok(lease)
        })
    }

    fn release<'a>(
        &'a mut self,
        lease: &'a OwnershipLease,
    ) -> raep_ports::BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async move {
            if self
                .leases
                .get(&lease.resource)
                .is_some_and(|held| held.fencing_token == lease.fencing_token)
            {
                self.leases.remove(&lease.resource);
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_lite::future::block_on;
    use serde_json::Value;

    fn entry(session: &str, sequence: u64) -> JournalEntry {
        JournalEntry {
            session: session.to_owned(),
            sequence,
            envelope: Value::Null,
            operation_principal: None,
        }
    }

    #[test]
    fn sequence_exhaustion_at_the_high_water_mark_is_typed() {
        let mut journal = MemoryJournal::with_capacity(NonZeroUsize::MIN);
        journal.set_owner_token("s", 1).unwrap();
        journal.high_water.insert("s".to_owned(), u64::MAX);
        assert_eq!(
            block_on(journal.append(&[entry("s", u64::MAX)], 1)),
            Err(MemoryJournalError::SequenceExhausted)
        );
        assert!(journal.entries("s").is_empty());
        assert_eq!(journal.high_water.get("s"), Some(&u64::MAX));
    }

    #[test]
    fn sequence_exhaustion_inside_a_batch_leaves_no_partial_state() {
        let mut journal = MemoryJournal::with_capacity(NonZeroUsize::MIN);
        journal.set_owner_token("s", 1).unwrap();
        journal.high_water.insert("s".to_owned(), u64::MAX - 1);
        assert_eq!(
            block_on(journal.append(&[entry("s", u64::MAX), entry("s", u64::MAX)], 1)),
            Err(MemoryJournalError::SequenceExhausted)
        );
        assert!(journal.entries("s").is_empty());
        assert_eq!(journal.high_water.get("s"), Some(&(u64::MAX - 1)));
    }

    #[test]
    fn fencing_token_exhaustion_is_typed() {
        let mut ownership = MemoryOwnership {
            next_token: u64::MAX,
            ..MemoryOwnership::default()
        };
        assert_eq!(
            block_on(ownership.acquire("session", "node-a", 10)),
            Err(MemoryOwnershipError::TokenExhausted)
        );
        assert!(ownership.leases.is_empty());
    }

    #[test]
    fn a_non_positive_lease_duration_is_rejected() {
        let mut ownership = MemoryOwnership::default();
        for ttl in [0, -1] {
            assert_eq!(
                block_on(ownership.acquire("session", "node-a", ttl)),
                Err(MemoryOwnershipError::InvalidTtl { ttl_millis: ttl })
            );
        }
        assert!(ownership.leases.is_empty());
    }

    #[test]
    fn a_lease_deadline_overflow_is_typed() {
        let mut ownership = MemoryOwnership::default();
        ownership.advance_to(i64::MAX).unwrap();
        assert_eq!(
            block_on(ownership.acquire("session", "node-a", 1)),
            Err(MemoryOwnershipError::DeadlineOverflow)
        );
    }
}
