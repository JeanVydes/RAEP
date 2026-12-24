//! Reserved operation intent and durable recovery snapshot.
use super::*;

/// Runtime-independent intent atomically admitted before execution.
#[derive(PartialEq)]
pub struct OperationReservation<D: Domain> {
    /// Available execution capacity, never permission. A false value forbids
    /// new reservations and stable-key retries, but must not hide an existing
    /// receipt, in-flight operation, conflict or non-retryable uncertainty.
    pub allow_effect: bool,
    /// Authorized owning session; not part of the semantic invocation key.
    pub session: SessionId,
    /// Stable operation identity.
    pub key: OperationKey<D::Resource>,
    /// Canonical request fingerprint.
    pub fingerprint: Fingerprint,
    /// Current admission time used to expire old terminal receipts.
    pub now_millis: i64,
    /// Minimum period for replaying terminal outcomes.
    pub retention_millis: i64,
    /// Recovery data for a user input, absent for other operations.
    pub intent: OperationIntent<D>,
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
#[derive(PartialEq)]
pub enum OperationIntent<D: Domain> {
    /// Claim an open challenge with this reservation's stable key, atomically.
    RespondInteraction {
        /// Session-local challenge, independent of replay retention.
        interaction: raep_types::InteractionId,
        /// Validate before admission; never re-execute after uncertainty.
        answer: Box<D::InteractionAnswer>,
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
        input: Box<D::Message>,
    },
}

/// A bounded snapshot used to restore one session before serving a client.
#[derive(PartialEq)]
pub struct JournalRecovery<D: Domain> {
    /// Allocated once under the fence, preserved through retention and restart.
    pub stream: StreamId,
    /// Durable sequence high-water mark, including evicted events.
    pub high_water: u64,
    /// Retained events, oldest first, within the caller's item and byte bounds.
    pub entries: Vec<JournalEntry<D>>,
    /// Accepted executions without terminal observations.
    pub pending_executions: Vec<PendingExecution<D>>,
    /// Prepared inputs whose result has not been settled.
    pub pending_submissions: Vec<PendingSubmission<D>>,
}

impl<D: Domain> Clone for OperationReservation<D> {
    fn clone(&self) -> Self {
        Self {
            allow_effect: self.allow_effect,
            session: self.session.clone(),
            key: self.key.clone(),
            fingerprint: self.fingerprint.clone(),
            now_millis: self.now_millis,
            retention_millis: self.retention_millis,
            intent: self.intent.clone(),
            retry_with_stable_key: self.retry_with_stable_key,
        }
    }
}

impl<D: Domain> Clone for OperationIntent<D> {
    fn clone(&self) -> Self {
        match self {
            Self::RespondInteraction {
                interaction,
                answer,
            } => Self::RespondInteraction {
                interaction: interaction.clone(),
                answer: answer.clone(),
            },
            Self::Invocation { contract } => Self::Invocation {
                contract: contract.clone(),
            },
            Self::Command => Self::Command,
            Self::Close => Self::Close,
            Self::Submission { negotiated, input } => Self::Submission {
                negotiated: negotiated.clone(),
                input: input.clone(),
            },
        }
    }
}

impl<D: Domain> Clone for JournalRecovery<D> {
    fn clone(&self) -> Self {
        Self {
            stream: self.stream.clone(),
            high_water: self.high_water,
            entries: self.entries.clone(),
            pending_executions: self.pending_executions.clone(),
            pending_submissions: self.pending_submissions.clone(),
        }
    }
}

impl<D: Domain> std::fmt::Debug for OperationReservation<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("OperationReservation")
            .field("allow_effect", &self.allow_effect)
            .field("session", &self.session)
            .field("key", &self.key)
            .field("fingerprint", &self.fingerprint)
            .field("now_millis", &self.now_millis)
            .field("retention_millis", &self.retention_millis)
            .field("intent", &self.intent)
            .field("retry_with_stable_key", &self.retry_with_stable_key)
            .finish()
    }
}

impl<D: Domain> std::fmt::Debug for OperationIntent<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::RespondInteraction { interaction, .. } => formatter
                .debug_struct("OperationIntent::RespondInteraction")
                .field("interaction", interaction)
                .field("answer", &"<domain answer>")
                .finish(),
            Self::Invocation { contract } => formatter
                .debug_struct("OperationIntent::Invocation")
                .field("contract", contract)
                .finish(),
            Self::Command => formatter.write_str("OperationIntent::Command"),
            Self::Close => formatter.write_str("OperationIntent::Close"),
            Self::Submission { negotiated, .. } => formatter
                .debug_struct("OperationIntent::Submission")
                .field("negotiated", negotiated)
                .field("input", &"<domain message>")
                .finish(),
        }
    }
}

impl<D: Domain> std::fmt::Debug for JournalRecovery<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("JournalRecovery")
            .field("stream", &self.stream)
            .field("high_water", &self.high_water)
            .field("entries", &self.entries.len())
            .field("pending_executions", &self.pending_executions.len())
            .field("pending_submissions", &self.pending_submissions.len())
            .finish()
    }
}
