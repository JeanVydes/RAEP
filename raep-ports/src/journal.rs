#![warn(missing_docs)]

//! Durable event-journal and ownership contracts.
//!
//! The journal is the durable source of a session stream; the in-memory
//! replay window is a bounded projection of it. RAEP defines the observable
//! contract and never a database layout: an adapter may use a table, a file
//! per session or an external log service.

use crate::{AdapterError, BoxFuture};
use serde_json::Value;
use thiserror::Error;

/// One recorded event, already in its wire form.
#[derive(Clone, Debug, PartialEq)]
pub struct JournalEntry {
    /// Session the event belongs to.
    pub session: String,
    /// Sequence assigned by the stream owner.
    pub sequence: u64,
    /// The complete envelope a client will receive.
    pub envelope: Value,
    /// Authenticated operation owner for internal recovery of accepted work.
    /// This metadata is never serialized into the client envelope.
    pub operation_principal: Option<String>,
}

/// What a replay read found.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct JournalWindow {
    /// Entries strictly after the requested sequence, oldest first.
    pub entries: Vec<JournalEntry>,
    /// Oldest retained sequence, if the journal holds any.
    pub oldest: Option<u64>,
    /// Newest retained sequence, if the journal holds any.
    pub newest: Option<u64>,
    /// True when entries before `oldest` were requested and are gone.
    pub truncated: bool,
}

/// An accepted runtime execution that has no durable terminal observation.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct PendingExecution {
    /// Runtime execution identity.
    pub execution_id: String,
    /// Client turn identity for this use of the execution id.
    pub turn_id: String,
    /// Authenticated principal that submitted this turn.
    pub principal: String,
}

/// Failure of a journal adapter.
#[derive(Clone, Debug, Error, PartialEq)]
pub enum JournalError {
    /// The backend could not be reached.
    #[error("journal backend unavailable: {0}")]
    Backend(String),
    /// A write used a stale fencing token.
    #[error("journal write rejected: stale owner (token {token})")]
    StaleOwner {
        /// Token the writer presented.
        token: u64,
    },
    /// The journal rejected a non-contiguous sequence.
    #[error("journal rejected sequence {sequence}, expected {expected}")]
    NonContiguous {
        /// Presented sequence.
        sequence: u64,
        /// Required next sequence.
        expected: u64,
    },
    /// The journal content failed an integrity check.
    #[error("journal is corrupted at sequence {sequence}")]
    Corrupted {
        /// First bad sequence.
        sequence: u64,
    },
    /// The retained pending execution set exceeds the caller's recovery bound.
    #[error("pending execution recovery exceeds the configured limit ({max})")]
    RecoveryLimit {
        /// Maximum pending executions requested.
        max: usize,
    },
    /// The adapter ran out of storage.
    #[error("journal storage is exhausted")]
    StorageExhausted,
}

/// Durable storage for a session's event stream.
pub trait JournalStore {
    /// Adapter-specific failure.
    type Error: AdapterError;

    /// Appends entries under an ownership token.
    ///
    /// The adapter must reject a stale token and a non-contiguous sequence,
    /// and must make each entry durable before returning.
    fn append<'a>(
        &'a mut self,
        entries: &'a [JournalEntry],
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<(), Self::Error>>;

    /// Reads entries after a sequence, bounded in items and bytes.
    fn read_after<'a>(
        &'a self,
        session: &'a str,
        after: u64,
        max_items: usize,
        max_bytes: usize,
    ) -> BoxFuture<'a, Result<JournalWindow, Self::Error>>;

    /// Returns the durable high-water mark of a session.
    fn high_water<'a>(
        &'a self,
        session: &'a str,
    ) -> BoxFuture<'a, Result<Option<u64>, Self::Error>>;

    /// Reads a bounded, indexed set of accepted executions without terminal
    /// observations. Implementations maintain this index atomically with
    /// journal appends.
    fn pending_executions<'a>(
        &'a mut self,
        session: &'a str,
        max_items: usize,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<Vec<PendingExecution>, Self::Error>>;

    /// Deletes a session's journal.
    fn remove<'a>(&'a mut self, session: &'a str) -> BoxFuture<'a, Result<(), Self::Error>>;
}

/// Exclusive server-side ownership of one session's writes.
///
/// This is distinct from controller attachment: the lease says which server
/// instance may write authoritatively, the attachment says which client may
/// operate.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OwnershipLease {
    /// Resource owned.
    pub resource: String,
    /// Owning instance.
    pub owner: String,
    /// Fencing token, increasing across owners.
    pub fencing_token: u64,
    /// Expiry in Unix milliseconds.
    pub expires_at_millis: i64,
}

impl OwnershipLease {
    /// Returns whether the lease is still valid at a timestamp.
    pub fn is_valid_at(&self, now_millis: i64) -> bool {
        now_millis < self.expires_at_millis
    }
}

/// Acquires and renews ownership leases.
pub trait OwnershipPort {
    /// Adapter-specific failure.
    type Error: AdapterError;

    /// Acquires or renews a lease, returning a fenced token.
    fn acquire<'a>(
        &'a mut self,
        resource: &'a str,
        owner: &'a str,
        ttl_millis: i64,
    ) -> BoxFuture<'a, Result<OwnershipLease, Self::Error>>;

    /// Releases a lease only if the token still matches.
    fn release<'a>(
        &'a mut self,
        lease: &'a OwnershipLease,
    ) -> BoxFuture<'a, Result<(), Self::Error>>;
}
