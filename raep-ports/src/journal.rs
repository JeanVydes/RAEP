#![warn(missing_docs)]

//! Backend-independent durable storage contracts for protocol sessions.
//!
//! The journal, operation receipts, pending execution index and ownership
//! fence form one observable contract. An implementation may use a database,
//! event log, object store or another mechanism. RAEP never prescribes its
//! schema or process-wide synchronization strategy.

use crate::BoxFuture;
use crate::ObservationCursor;
use raep_core::{Fingerprint, OperationKey};
use raep_types::{
    Envelope, Event, ExecutionId, InvocationOutcome, Message, OperationContractId, Response,
    SessionId, StreamId,
};
use thiserror::Error;

/// One retained event. Index the position from the envelope, never from an independent counter.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JournalEntry {
    /// Complete event returned verbatim on replay.
    pub envelope: Envelope<Event>,
    /// Stable invocation, not a retransmission identity.
    pub operation: Option<OperationKey>,
    /// Exact host position consumed atomically with this event. Never sent as sequence.
    pub cursor: Option<ObservationCursor>,
}

impl JournalEntry {
    /// Session whose fence protects this append.
    pub fn session(&self) -> &SessionId {
        &self.envelope.header.metadata.session
    }
    /// Persistent stream identity.
    pub fn stream(&self) -> &StreamId {
        &self.envelope.header.metadata.position.stream
    }
    /// Nonzero stream position.
    pub fn sequence(&self) -> u64 {
        self.envelope.header.metadata.position.sequence.get()
    }
    /// A host checkpoint belongs to an execution observation, not a receipt.
    pub fn validate(&self) -> Result<(), DurableStorageError> {
        if self.cursor.is_some() != self.envelope.message.execution().is_some() {
            return Err(DurableStorageError::Integrity(
                "unbound execution journal entry".into(),
            ));
        }
        Ok(())
    }
    /// The session fence must also match the reservation's session.
    pub fn validate_operation(&self, key: &OperationKey) -> Result<(), DurableStorageError> {
        self.validate()?;
        if self.operation.as_ref() != Some(key) {
            return Err(DurableStorageError::Integrity(
                "operation reservation mismatch".into(),
            ));
        }
        Ok(())
    }
    /// Only for an optional combined event + receipt transaction. A separate
    /// receipt settlement does not require or synthesize an event.
    pub fn validate_submission(
        &self,
        key: &OperationKey,
        outcome: &Response,
    ) -> Result<(), DurableStorageError> {
        self.validate_operation(key)?;
        let execution = match outcome {
            Response::Accepted(accepted) => Some(&accepted.execution),
            Response::Invoked(InvocationOutcome::Started(execution)) => Some(execution),
            _ => None,
        };
        if execution.is_none()
            || self.cursor.is_none()
            || self.envelope.message.execution() != execution
        {
            return Err(DurableStorageError::Integrity(
                "accepted execution differs from receipt".into(),
            ));
        }
        Ok(())
    }
}

/// One accepted execution without a terminal observation.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PendingExecution {
    /// Exact contract for a started operation; absent for a regular submission.
    pub contract: Option<OperationContractId>,
    /// Runtime-issued execution identity.
    pub execution_id: ExecutionId,
    /// Submission authority and stable invocation.
    pub key: OperationKey,
    /// Exact host position to resume after; absent before the first observation.
    pub cursor: Option<ObservationCursor>,
    /// Most recent authoritative lifecycle, even if its event has been evicted.
    /// Activities and opaque runtime observations never update it.
    pub last_lifecycle: Option<raep_types::ExecutionLifecycle>,
    /// Checkpoint of the one validated operation output. Kept even after
    /// later observations advance the cursor or evict the result from replay.
    pub output_cursor: Option<ObservationCursor>,
}
impl PendingExecution {
    /// Advances the host checkpoint and eventual-result evidence together.
    /// Validate the output payload against the registered schema before
    /// calling this method. The journal stores the resulting projection in the
    /// same transaction as the event, or removes it on a terminal event.
    /// A volatile dispatcher uses a staged copy until publication succeeds.
    ///
    /// # Errors
    /// Returns integrity errors without mutation on wrong execution, duplicate
    /// cursor, mismatched or repeated result, or success lacking a result.
    pub fn advance(
        &mut self,
        event: &Event,
        cursor: &ObservationCursor,
    ) -> Result<(), DurableStorageError> {
        use raep_types::{ExecutionObservation, ExecutionOutcome};
        let invalid = |reason: &str| DurableStorageError::Integrity(reason.to_owned());
        if self
            .last_lifecycle
            .as_ref()
            .is_some_and(raep_types::ExecutionLifecycle::is_settled)
        {
            return Err(invalid("observation after settlement"));
        }
        if event.execution() != Some(&self.execution_id) {
            return Err(invalid("observation changed execution"));
        }
        if self.cursor.as_ref() == Some(cursor) || self.output_cursor.as_ref() == Some(cursor) {
            return Err(invalid("repeated host checkpoint"));
        }
        if self.output_cursor.is_some() && (self.contract.is_none() || self.cursor.is_none()) {
            return Err(invalid("unbound output checkpoint"));
        }
        if let Event::OperationResult(result) = event {
            if self.contract.as_ref() != Some(&result.value.contract)
                || self.output_cursor.is_some()
            {
                return Err(invalid("unexpected operation result"));
            }
            self.output_cursor = Some(cursor.clone());
        } else if let Event::Execution(phase) = event {
            if let ExecutionObservation::Lifecycle(lifecycle) = &phase.observation {
                if self
                    .last_lifecycle
                    .as_ref()
                    .is_some_and(|previous| !previous.can_transition_to(lifecycle))
                {
                    return Err(invalid("invalid execution lifecycle transition"));
                }
                if matches!(
                    lifecycle.outcome(),
                    Some(ExecutionOutcome::Completed { .. })
                ) && self.contract.is_some()
                    && self.output_cursor.is_none()
                {
                    return Err(invalid("operation completed without its result"));
                }
                self.last_lifecycle = Some(lifecycle.clone());
            }
        }
        self.cursor = Some(cursor.clone());
        Ok(())
    }
}

/// A prepared input whose runtime result needs reconciliation.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PendingSubmission {
    /// Stable identity of the admitted operation.
    pub key: OperationKey,
    /// Canonical fingerprint bound to the identity.
    pub fingerprint: Fingerprint,
    /// Original negotiated mechanisms, not the recovering peer's offer.
    /// This snapshot is never proof of permission.
    pub negotiated: raep_types::CapabilitySet,
    /// Exact input stored before the runtime call.
    pub input: Message,
}

/// One consistent view of outstanding session work.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct PendingWork {
    /// Accepted executions awaiting terminal observations.
    pub executions: Vec<PendingExecution>,
    /// Prepared submissions awaiting stable-key runtime reconciliation.
    pub submissions: Vec<PendingSubmission>,
}

/// Runtime-independent intent atomically admitted before execution.
#[derive(Clone, Debug, PartialEq)]
pub struct OperationReservation {
    /// Authorized owning session; not part of the semantic invocation key.
    pub session: SessionId,
    /// Stable operation identity.
    pub key: OperationKey,
    /// Canonical request fingerprint.
    pub fingerprint: Fingerprint,
    /// Current admission time used to expire old terminal receipts.
    pub now_millis: i64,
    /// Minimum period for replaying terminal outcomes.
    pub retention_millis: i64,
    /// Recovery data for a user input, absent for other operations.
    pub intent: OperationIntent,
    /// Whether an exact retry may reclaim an indeterminate record because the
    /// caller will repeat an external operation under the same stable key.
    ///
    /// Implementations must transition the matching indeterminate record back
    /// to in-flight atomically with the supplied fencing token. The caller
    /// sets this only for runtime ports that promise cross-restart idempotency.
    pub retry_with_stable_key: bool,
}

/// Typed recovery information associated with an admitted operation.
#[derive(Clone, Debug, PartialEq)]
pub enum OperationIntent {
    /// Retain the exact contract for validation of long-running outputs.
    Invocation {
        /// Versioned registered operation identity.
        contract: OperationContractId,
    },
    /// The operation has no runtime input that RAEP must reconcile.
    Command,
    /// A user input that must be retried against the runtime using the same
    /// stable key after an ambiguous process failure.
    Submission {
        /// Original negotiated mechanisms for host planning on retry.
        negotiated: raep_types::CapabilitySet,
        /// Bounded input that the runtime will receive.
        input: Box<Message>,
    },
}

/// A bounded snapshot used to restore one session before serving a client.
#[derive(Clone, Debug, PartialEq)]
pub struct JournalRecovery {
    /// Allocated once under the fence, preserved through retention and restart.
    pub stream: StreamId,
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
        outcome: Response,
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

/// The durable storage contract used by RAEP protocol servers.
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

    /// Reads one consistent bounded snapshot of outstanding work after initial
    /// journal recovery. Implementations reject the snapshot if either list
    /// exceeds `max_operations` rather than truncating reconciliation data.
    fn pending_work<'a>(
        &'a self,
        session: &'a str,
        max_operations: usize,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<PendingWork, DurableStorageError>>;

    /// Appends one contiguous event durably and updates execution recovery
    /// indexes in the same atomic mutation.
    fn append<'a>(
        &'a self,
        entry: JournalEntry,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>>;

    /// Atomically appends an operation-correlated event and settles its
    /// retained outcome when both are actually available together. Pending
    /// work and the observation cursor are updated in the same transaction.
    fn append_and_settle_operation<'a>(
        &'a self,
        entry: JournalEntry,
        key: &'a OperationKey,
        fingerprint: &'a Fingerprint,
        outcome: &'a Response,
        recorded_at_millis: i64,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>>;

    /// Reserves or classifies an operation identity, expiring only terminal
    /// outcomes older than the supplied retention interval whose execution
    /// is no longer pending. Live work must retain its admission key. A submission
    /// intent also stores its bounded input before any runtime side effect.
    fn reserve_operation<'a>(
        &'a self,
        reservation: &'a OperationReservation,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<DurableAdmission, DurableStorageError>>;

    /// Persists a successful or rejected operation outcome. An Accepted
    /// response moves the prepared input to pending execution in this same
    /// transaction, without manufacturing a host observation. A later append
    /// advances the opaque host cursor or removes the pending execution.
    /// Never overwrite a terminal receipt or change its owning session.
    fn settle_operation<'a>(
        &'a self,
        session: &'a SessionId,
        key: &'a OperationKey,
        fingerprint: &'a Fingerprint,
        outcome: &'a Response,
        recorded_at_millis: i64,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<(), DurableStorageError>>;

    /// Marks an admitted operation indeterminate without making it retryable.
    fn mark_operation_indeterminate<'a>(
        &'a self,
        session: &'a SessionId,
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
