use super::{DurableStorageError, JournalEntry};
use crate::ObservationCursor;
use raep_core::{Fingerprint, OperationKey};
use raep_types::{Event, ExecutionId, Message, OperationContractId, SessionId, StreamId};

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
    /// Available execution capacity, never permission. A false value forbids
    /// new reservations and stable-key retries, but must not hide an existing
    /// receipt, in-flight operation, conflict or non-retryable uncertainty.
    pub allow_effect: bool,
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
    /// caller guarantees stable identity. Reclaiming a submission only permits
    /// receipt lookup, never a new host effect.
    ///
    /// Implementations must transition the matching indeterminate record back
    /// to in-flight atomically with the supplied fencing token. The caller
    /// sets this only for runtime ports that promise cross-restart idempotency.
    pub retry_with_stable_key: bool,
}

/// Typed recovery information associated with an admitted operation.
#[derive(Clone, Debug, PartialEq)]
pub enum OperationIntent {
    /// Claim an open challenge with this reservation's stable key, atomically.
    RespondInteraction {
        /// Session-local challenge, independent of replay retention.
        interaction: raep_types::InteractionId,
        /// Validate before admission; never re-execute after uncertainty.
        answer: Box<raep_types::InteractionAnswer>,
    },
    /// Retain the exact contract for validation of long-running outputs.
    Invocation {
        /// Versioned registered operation identity.
        contract: OperationContractId,
    },
    /// The operation has no runtime input that RAEP must reconcile.
    Command,
    /// Session closure, never recovered by reissuing the effect.
    Close,
    /// A user input reconciled by stable key after an ambiguous process failure.
    /// A reclaimed input must not be resubmitted to a runtime.
    Submission {
        /// Original negotiated mechanisms for host planning on retry.
        negotiated: raep_types::CapabilitySet,
        /// Bounded input retained with the original reservation.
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
