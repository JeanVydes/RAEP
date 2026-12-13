//! Self-contained integrity checks for durable event records.
use super::DurableStorageError;
use crate::ObservationCursor;
use raep_core::OperationKey;
use raep_types::{Envelope, Event, InvocationOutcome, Response, SessionId, StreamId};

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
        if matches!(&self.envelope.message, raep_types::Event::Withheld(_)) {
            return Err(DurableStorageError::Integrity(
                "delivery projection cannot be journaled".into(),
            ));
        }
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
