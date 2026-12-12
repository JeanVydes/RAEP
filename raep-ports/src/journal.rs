#![warn(missing_docs)]

//! Backend-independent durable storage contracts for protocol sessions.
//!
//! The journal, operation receipts, pending execution index and ownership
//! fence form one observable contract. An implementation may use a database,
//! event log, object store or another mechanism. RAEP never prescribes its
//! schema or process-wide synchronization strategy.

use crate::BoxFuture;
use raep_core::{Fingerprint, OperationKey};
use raep_types::UserInput;
use serde_json::Value;
use thiserror::Error;

/// One sequenced event in its complete client-visible wire form.
#[derive(Clone, Debug, PartialEq)]
pub struct JournalEntry {
    /// Session the event belongs to.
    pub session: String,
    /// Session-local sequence.
    pub sequence: u64,
    /// Complete envelope that replay returns to clients.
    pub envelope: Value,
    /// Authenticated principal associated with accepted work, kept outside the
    /// public event envelope for authorization during recovery.
    pub operation_principal: Option<String>,
}

/// One accepted execution that has not reached a terminal observation.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct PendingExecution {
    /// Runtime execution identity.
    pub execution_id: String,
    /// Client turn identity.
    pub turn_id: String,
    /// Authenticated principal that submitted the turn.
    pub principal: String,
}

/// A prepared input whose runtime result needs reconciliation.
#[derive(Clone, Debug, PartialEq)]
pub struct PendingSubmission {
    /// Stable identity of the admitted operation.
    pub key: OperationKey,
    /// Canonical fingerprint bound to the identity.
    pub fingerprint: Fingerprint,
    /// Client turn correlated with the execution.
    pub turn_id: String,
    /// Exact input stored before the runtime call.
    pub input: UserInput,
}

/// Complete runtime-independent intent atomically admitted before execution.
#[derive(Clone, Debug, PartialEq)]
pub struct SubmissionReservation {
    /// Stable operation identity.
    pub key: OperationKey,
    /// Canonical request fingerprint.
    pub fingerprint: Fingerprint,
    /// Client turn correlated with the operation.
    pub turn_id: String,
    /// Bounded input that the runtime will receive.
    pub input: UserInput,
    /// Current admission time used to expire old terminal receipts.
    pub now_millis: i64,
    /// Minimum period for replaying terminal outcomes.
    pub retention_millis: i64,
}

/// A bounded snapshot used to restore one session before serving a client.
#[derive(Clone, Debug, PartialEq)]
pub struct JournalRecovery {
    /// Durable sequence high-water mark, including evicted events.
    pub high_water: u64,
    /// Retained events, oldest first, within the caller's item and byte bounds.
    pub entries: Vec<JournalEntry>,
    /// Accepted executions without terminal observations.
    pub pending_executions: Vec<PendingExecution>,
    /// Prepared inputs whose result has not been settled.
    pub pending_submissions: Vec<PendingSubmission>,
}

/// Durable operation admission classification.
#[derive(Clone, Debug, PartialEq)]
pub enum DurableAdmission {
    /// No prior record exists and this call reserved execution.
    Reserved,
    /// The exact operation is executing under another request.
    InFlight,
    /// A terminal outcome is available for replay.
    Replayed {
        /// Original operation outcome.
        outcome: Value,
    },
    /// The operation may have taken effect and requires reconciliation.
    Indeterminate,
    /// An operation identity was reused with different semantics.
    Conflict,
}

/// Fenced ownership of one session's durable writes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OwnershipLease {
    /// Resource held.
    pub resource: String,
    /// Process identity that owns the resource.
    pub owner: String,
    /// Increasing token that fences every older owner generation.
    pub fencing_token: u64,
    /// Lease deadline in Unix milliseconds.
    pub expires_at_millis: i64,
}

/// Typed storage failure at the backend-independent port boundary.
#[derive(Clone, Debug, Error, PartialEq)]
pub enum DurableStorageError {
    /// The implementation could not complete a storage operation.
    #[error("durable storage operation failed: {0}")]
    Backend(String),
    /// A write used a token that is no longer the current owner.
    #[error("durable write rejected for stale fencing token {fencing_token}")]
    StaleOwner {
        /// Token presented by the caller.
        fencing_token: u64,
    },
    /// The event sequence was not the next contiguous session sequence.
    #[error("durable journal received sequence {sequence}; expected {expected}")]
    NonContiguous {
        /// Sequence presented.
        sequence: u64,
        /// Required next sequence.
        expected: u64,
    },
    /// A requested bounded result set exceeds the caller's limit.
    #[error("durable recovery exceeds configured bound {max}")]
    RecoveryLimit {
        /// Requested maximum item count.
        max: usize,
    },
    /// The implementation found inconsistent or corrupt durable data.
    #[error("durable session state is inconsistent: {0}")]
    Integrity(String),
    /// The requested lease is held by another live owner.
    #[error("durable session is owned by another live process")]
    LeaseHeld,
    /// Retained state cannot be evicted without discarding unfinished work.
    #[error("durable operation capacity {max} is exhausted by unfinished work")]
    Capacity {
        /// Configured maximum item count.
        max: usize,
    },
}

/// The durable storage contract used by RAEP protocol servers.
///
/// Every method takes `&self`. Implementations own their synchronization and
/// may execute independent session operations concurrently. The contract
/// serializes and fences writes per resource; it does not impose a
/// process-wide lock.
///
/// Atomicity requirements:
///
/// - `reserve_submission` stores the operation identity and full bounded input
///   in the same durable mutation, before any runtime side effect.
/// - `append` advances the high-water mark and updates the pending-execution
///   index atomically with each event.
/// - `append_accepted_submission` appends `USER_INPUT_ACCEPTED`, updates the
///   pending-execution index and settles the operation outcome atomically.
/// - Terminal operation outcomes remain replayable for the caller-supplied
///   retention interval measured from `recorded_at_millis`; admission may
///   forget them only after expiry. In-flight and indeterminate operations
///   must never be evicted to make room.
/// - `recover` marks unfinished operations indeterminate under the supplied
///   fence; pending submissions remain available for stable-key runtime
///   reconciliation until a terminal outcome is committed.
/// - Every mutation validates the supplied fencing token in the same atomic
///   operation as its state change.
pub trait DurableSessionJournal: Send + Sync + std::fmt::Debug {
    /// Acquires or renews ownership of one session.
    ///
    /// Renewals for the same live owner preserve its token. A new owner
    /// receives a strictly greater token. Concurrent sessions must not be
    /// serialized by the RAEP caller.
    fn acquire<'a>(
        &'a self,
        resource: &'a str,
        owner: &'a str,
        ttl_millis: i64,
    ) -> BoxFuture<'a, Result<OwnershipLease, DurableStorageError>>;

    /// Releases only the matching owner generation.
    fn release<'a>(
        &'a self,
        lease: &'a OwnershipLease,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>>;

    /// Recovers a bounded journal tail and outstanding work under a current
    /// ownership fence. Unfinished operation rows become indeterminate in the
    /// same recovery mutation.
    fn recover<'a>(
        &'a self,
        session: &'a str,
        max_entries: usize,
        max_bytes: usize,
        max_operations: usize,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<JournalRecovery, DurableStorageError>>;

    /// Refreshes executions without terminal observations.
    fn pending_executions<'a>(
        &'a self,
        session: &'a str,
        max_operations: usize,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<Vec<PendingExecution>, DurableStorageError>>;

    /// Refreshes prepared submissions awaiting runtime reconciliation.
    fn pending_submissions<'a>(
        &'a self,
        session: &'a str,
        max_operations: usize,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<Vec<PendingSubmission>, DurableStorageError>>;

    /// Appends one contiguous event durably and updates execution recovery
    /// indexes in the same atomic mutation.
    fn append<'a>(
        &'a self,
        entry: JournalEntry,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>>;

    /// Atomically appends the accepted event and settles its operation result.
    fn append_accepted_submission<'a>(
        &'a self,
        entry: JournalEntry,
        key: &'a OperationKey,
        fingerprint: &'a Fingerprint,
        outcome: &'a Value,
        recorded_at_millis: i64,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>>;

    /// Reserves or classifies an operation identity, expiring only terminal
    /// outcomes older than the supplied retention interval.
    fn reserve_operation<'a>(
        &'a self,
        key: &'a OperationKey,
        fingerprint: &'a Fingerprint,
        now_millis: i64,
        retention_millis: i64,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<DurableAdmission, DurableStorageError>>;

    /// Atomically reserves a user input, stores its recovery payload and
    /// applies terminal outcome retention.
    fn reserve_submission<'a>(
        &'a self,
        submission: &'a SubmissionReservation,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<DurableAdmission, DurableStorageError>>;

    /// Persists a successful or rejected operation outcome.
    fn settle_operation<'a>(
        &'a self,
        key: &'a OperationKey,
        fingerprint: &'a Fingerprint,
        outcome: &'a Value,
        accepted: bool,
        recorded_at_millis: i64,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>>;

    /// Marks an admitted operation indeterminate without making it retryable.
    fn mark_operation_indeterminate<'a>(
        &'a self,
        key: &'a OperationKey,
        fingerprint: &'a Fingerprint,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>>;

    /// Retires all retained state for a resource under the current fence.
    fn remove<'a>(
        &'a self,
        session: &'a str,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>>;
}
