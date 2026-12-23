#![warn(missing_docs)]

//! Backend-independent durable storage contracts for protocol sessions.
//!
//! The journal, operation receipts, pending execution index and ownership
//! fence form one observable contract. An implementation may use a database,
//! event log, object store or another mechanism. RAEP never prescribes its
//! schema or process-wide synchronization strategy.

use crate::BoxFuture;
use raep_core::{Fingerprint, OperationKey};
use raep_types::{Domain, Response, SessionId};
use thiserror::Error;

mod entry;
pub use entry::JournalEntry;
mod interactions;
mod pending;
pub use interactions::{InteractionDenial, InteractionLedger};
pub use pending::*;

/// Durable operation admission classification.
#[derive(PartialEq)]
pub enum DurableAdmission<D: Domain> {
    /// Execution capacity was unavailable. No record was created or reclaimed.
    EffectLimit,
    /// The challenge is not eligible. No new reservation was made.
    InteractionDenied(InteractionDenial),
    /// No prior record exists and this call reserved execution.
    Fresh,
    /// Atomically reclaimed an exact indeterminate reservation under the fence.
    /// For a submission this permits only lookup of the original host receipt.
    Reclaimed,
    /// The exact operation is executing under another request.
    InFlight,
    /// A terminal outcome is available for replay.
    Replayed {
        /// Original operation outcome.
        outcome: Box<Response<D>>,
    },
    /// The operation may have taken effect and requires reconciliation.
    Indeterminate,
    /// An operation identity was reused with different semantics.
    Conflict,
}

/// Fenced ownership of one session's durable writes.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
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

/// Result of committing or confirming the exact positive Close receipt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CloseSettlement {
    /// The exact receipt is committed and still retained.
    Confirmed,
    /// The exact old receipt expired and was durably removed.
    RetiredExpired,
}

/// The durable storage contract used by RAEP protocol servers.
///
/// Implementations MUST store the exact `DomainIdentity` (available as
/// `D::identity()`) with persisted state and MUST verify it before returning
/// entries, pending executions or pending submissions. Opening state from a
/// different domain or vocabulary version MUST fail with
/// `DurableStorageError::Integrity` without modifying, deleting or silently
/// reinterpreting the stored data. Live compatibility declared by a domain
/// does not authorize interpreting previously persisted values.
///
/// Every method takes `&self`. Implementations own their synchronization and
/// may execute independent session operations concurrently. The contract
/// serializes and fences writes per resource; it does not impose a
/// process-wide lock.
///
/// Atomicity requirements:
///
/// - `reserve_operation` stores the operation identity and full bounded input
///   in the same durable mutation, before any runtime side effect.
/// - `append` advances the high-water mark and updates the pending-execution
///   index atomically with each event.
/// - `append_and_settle_operation` appends one sequenced event, updates the
///   pending-execution index, removes a prepared submission when one exists,
///   and settles the correlated outcome atomically. A host event can be
///   combined with acceptance only when it has an exact observation cursor.
/// - A standalone accepted or started receipt creates pending work without
///   publishing anything. Observation append never creates a new execution.
/// - Terminal operation outcomes remain replayable for the caller-supplied
///   retention interval measured from `recorded_at_millis`; admission may
///   forget them only after expiry. In-flight and indeterminate operations
///   must never be evicted to make room.
/// - `recover` marks unfinished operations indeterminate under the supplied
///   fence; pending submissions remain available for stable-key runtime
///   reconciliation until a terminal outcome is committed. An exact retry
///   may reclaim an indeterminate operation only when the reservation marks
///   `retry_with_stable_key` and the runtime port guarantees the same stable
///   identity and fingerprint.
/// - Every mutation validates the supplied fencing token in the same atomic
///   operation as its state change.
pub trait DurableSessionJournal<D: Domain>: Send + Sync + std::fmt::Debug {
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
    ) -> BoxFuture<'a, Result<JournalRecovery<D>, DurableStorageError>>;

    /// Reads one consistent bounded snapshot of outstanding work after initial
    /// journal recovery. Implementations reject the snapshot if either list
    /// exceeds `max_operations` rather than truncating reconciliation data.
    fn pending_work<'a>(
        &'a self,
        session: &'a str,
        max_operations: usize,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<PendingWork<D>, DurableStorageError>>;

    /// Appends one contiguous event durably and updates execution recovery
    /// indexes in the same atomic mutation.
    fn append<'a>(
        &'a self,
        entry: JournalEntry<D>,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>>;

    /// Atomically appends an operation-correlated event and settles its
    /// retained outcome when both are actually available together. Pending
    /// work and the observation cursor are updated in the same transaction.
    fn append_and_settle_operation<'a>(
        &'a self,
        entry: JournalEntry<D>,
        key: &'a OperationKey<D::Resource>,
        fingerprint: &'a Fingerprint,
        outcome: &'a Response<D>,
        recorded_at_millis: i64,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>>;

    /// Reserves or classifies an operation identity, expiring only terminal
    /// outcomes older than the supplied retention interval whose execution
    /// is no longer pending. Close retains its original interval. An exact
    /// lookup that observes its elapsed interval retires it and refuses the
    /// effect; earlier clocks cannot replay the removed receipt. After bounded
    /// collection, the runtime's closed-session gate still forbids a new Close.
    /// Live work must retain its admission key. A submission
    /// intent also stores its bounded input before any runtime side effect.
    fn reserve_operation<'a>(
        &'a self,
        reservation: &'a OperationReservation<D>,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<DurableAdmission<D>, DurableStorageError>>;

    /// Persists a successful or rejected operation outcome. An Accepted
    /// response moves the prepared input to pending execution in this same
    /// transaction, without manufacturing a host observation. A later append
    /// advances the opaque host cursor or removes the pending execution.
    /// Never overwrite a terminal receipt or change its owning session.
    /// Positive Close outcomes use the dedicated closure settlement.
    fn settle_operation<'a>(
        &'a self,
        session: &'a SessionId,
        key: &'a OperationKey<D::Resource>,
        fingerprint: &'a Fingerprint,
        outcome: &'a Response<D>,
        recorded_at_millis: i64,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>>;

    /// Commit or confirm the exact positive outcome of a Close reservation.
    /// Only its original live fence qualifies. An exact retained receipt keeps
    /// its original timestamp and interval; an elapsed one is atomically
    /// retired. Failures do not certify commitment or retirement.
    fn settle_closed<'a>(
        &'a self,
        session: &'a SessionId,
        key: &'a OperationKey<D::Resource>,
        fingerprint: &'a Fingerprint,
        now_millis: i64,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<CloseSettlement, DurableStorageError>>;

    /// Marks an admitted operation indeterminate without making it retryable.
    fn mark_operation_indeterminate<'a>(
        &'a self,
        session: &'a SessionId,
        key: &'a OperationKey<D::Resource>,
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

impl<D: Domain> Clone for DurableAdmission<D> {
    fn clone(&self) -> Self {
        match self {
            Self::EffectLimit => Self::EffectLimit,
            Self::InteractionDenied(denial) => Self::InteractionDenied(*denial),
            Self::Fresh => Self::Fresh,
            Self::Reclaimed => Self::Reclaimed,
            Self::InFlight => Self::InFlight,
            Self::Replayed { outcome } => Self::Replayed {
                outcome: outcome.clone(),
            },
            Self::Indeterminate => Self::Indeterminate,
            Self::Conflict => Self::Conflict,
        }
    }
}

impl<D: Domain> std::fmt::Debug for DurableAdmission<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("DurableAdmission")
    }
}
