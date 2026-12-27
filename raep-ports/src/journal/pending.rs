use super::{DurableStorageError, JournalEntry};
use crate::ObservationCursor;
use raep_core::{Fingerprint, OperationKey};
use raep_types::{
    Domain, DomainIdentity, Event, ExecutionId, OperationContractId, SessionId, StreamId,
};

mod reservation;
pub use reservation::*;

/// One accepted execution without a terminal observation.
#[derive(PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(bound(serialize = "", deserialize = ""))]
#[serde(deny_unknown_fields)]
pub struct PendingExecution<D: Domain> {
    /// Exact domain vocabulary that created this pending work.
    pub domain: DomainIdentity,
    /// Exact contract for a started operation; absent for a regular submission.
    pub contract: Option<OperationContractId>,
    /// Runtime-issued execution identity.
    pub execution_id: ExecutionId,
    /// Submission authority and stable invocation.
    pub key: OperationKey<D::Resource>,
    /// Exact host position to resume after; absent before the first observation.
    pub cursor: Option<ObservationCursor>,
    /// Most recent authoritative lifecycle, even if its event has been evicted.
    /// Activities and opaque runtime observations never update it.
    pub last_lifecycle: Option<raep_types::ExecutionLifecycle>,
    /// Checkpoint of the one validated operation output. Kept even after
    /// later observations advance the cursor or evict the result from replay.
    pub output_cursor: Option<ObservationCursor>,
}
impl<D: Domain> PendingExecution<D> {
    /// Verifies the persisted domain identity before recovery or advance.
    ///
    /// # Errors
    /// Returns an integrity error when this pending work belongs to another domain.
    pub fn validate_domain(&self) -> Result<(), DurableStorageError> {
        let local = D::identity()
            .map_err(|_| DurableStorageError::Integrity("invalid local domain identity".into()))?;
        if self.domain != local {
            return Err(DurableStorageError::Integrity(
                "pending execution belongs to another domain".into(),
            ));
        }
        Ok(())
    }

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
        event: &Event<D>,
        cursor: &ObservationCursor,
    ) -> Result<(), DurableStorageError> {
        use raep_types::{ExecutionObservation, ExecutionOutcome};
        self.validate_domain()?;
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
#[derive(PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(bound(serialize = "", deserialize = ""))]
#[serde(deny_unknown_fields)]
pub struct PendingSubmission<D: Domain> {
    /// Exact domain vocabulary that created this pending submission.
    pub domain: DomainIdentity,
    /// Stable identity of the admitted operation.
    pub key: OperationKey<D::Resource>,
    /// Canonical fingerprint bound to the identity.
    pub fingerprint: Fingerprint,
    /// Original negotiated mechanisms, not the recovering peer's offer.
    /// This snapshot is never proof of permission.
    pub negotiated: raep_types::CapabilitySet,
    /// Exact input stored before the runtime call.
    pub input: D::Message,
}

impl<D: Domain> PendingSubmission<D> {
    /// Verifies the persisted domain identity before recovery.
    ///
    /// # Errors
    /// Returns an integrity error when this submission belongs to another domain.
    pub fn validate_domain(&self) -> Result<(), DurableStorageError> {
        let local = D::identity()
            .map_err(|_| DurableStorageError::Integrity("invalid local domain identity".into()))?;
        if self.domain != local {
            return Err(DurableStorageError::Integrity(
                "pending submission belongs to another domain".into(),
            ));
        }
        Ok(())
    }
}

/// Durable obligation to deliver a terminal observation acknowledgment to the host.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PendingObservationAck {
    /// Runtime-issued execution identity whose terminal event was persisted.
    pub execution_id: ExecutionId,
    /// Exact host checkpoint associated with the terminal observation.
    pub cursor: ObservationCursor,
}

/// One consistent view of outstanding session work.
#[derive(PartialEq)]
pub struct PendingWork<D: Domain> {
    /// Accepted executions awaiting terminal observations.
    pub executions: Vec<PendingExecution<D>>,
    /// Prepared submissions awaiting stable-key runtime reconciliation.
    pub submissions: Vec<PendingSubmission<D>>,
}

impl<D: Domain> Clone for PendingExecution<D> {
    fn clone(&self) -> Self {
        Self {
            domain: self.domain.clone(),
            contract: self.contract.clone(),
            execution_id: self.execution_id.clone(),
            key: self.key.clone(),
            cursor: self.cursor.clone(),
            last_lifecycle: self.last_lifecycle.clone(),
            output_cursor: self.output_cursor.clone(),
        }
    }
}

impl<D: Domain> Clone for PendingSubmission<D> {
    fn clone(&self) -> Self {
        Self {
            domain: self.domain.clone(),
            key: self.key.clone(),
            fingerprint: self.fingerprint.clone(),
            negotiated: self.negotiated.clone(),
            input: self.input.clone(),
        }
    }
}

impl<D: Domain> Default for PendingWork<D> {
    fn default() -> Self {
        Self {
            executions: Vec::new(),
            submissions: Vec::new(),
        }
    }
}

impl<D: Domain> Clone for PendingWork<D> {
    fn clone(&self) -> Self {
        Self {
            executions: self.executions.clone(),
            submissions: self.submissions.clone(),
        }
    }
}

impl<D: Domain> std::fmt::Debug for PendingExecution<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PendingExecution")
            .field("domain", &self.domain)
            .field("contract", &self.contract)
            .field("execution_id", &self.execution_id)
            .field("cursor", &self.cursor.is_some())
            .field("last_lifecycle", &self.last_lifecycle)
            .field("output_cursor", &self.output_cursor.is_some())
            .finish()
    }
}

impl<D: Domain> std::fmt::Debug for PendingSubmission<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PendingSubmission")
            .field("domain", &self.domain)
            .field("key", &self.key)
            .field("fingerprint", &self.fingerprint)
            .field("negotiated", &self.negotiated)
            .field("input", &"<domain message>")
            .finish()
    }
}

impl<D: Domain> std::fmt::Debug for PendingWork<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PendingWork")
            .field("executions", &self.executions.len())
            .field("submissions", &self.submissions.len())
            .finish()
    }
}
