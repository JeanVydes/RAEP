//! Self-contained integrity checks for durable event records.
use super::DurableStorageError;
use crate::ObservationCursor;
use raep_core::OperationKey;
use raep_types::{
    Domain, DomainIdentity, Envelope, Event, InvocationOutcome, Response, SessionId, StreamId,
    WireMessage,
};

/// One retained event. Index the position from the envelope, never from an independent counter.
#[derive(PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(bound(serialize = "", deserialize = ""))]
#[serde(deny_unknown_fields)]
pub struct JournalEntry<D: Domain> {
    /// Exact domain vocabulary that created this entry.
    pub domain: DomainIdentity,
    /// Complete event returned verbatim on replay.
    pub envelope: Envelope<Event<D>>,
    /// Stable invocation, not a retransmission identity.
    pub operation: Option<OperationKey<D::Resource>>,
    /// Exact host position consumed atomically with this event. Never sent as sequence.
    pub cursor: Option<ObservationCursor>,
}

impl<D: Domain> JournalEntry<D> {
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
        let local = D::identity()
            .map_err(|_| DurableStorageError::Integrity("invalid local domain identity".into()))?;
        if self.domain != local {
            return Err(DurableStorageError::Integrity(
                "journal entry belongs to another domain".into(),
            ));
        }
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
    pub fn validate_operation(
        &self,
        key: &OperationKey<D::Resource>,
    ) -> Result<(), DurableStorageError> {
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
        key: &OperationKey<D::Resource>,
        outcome: &Response<D>,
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

impl<D: Domain> Clone for JournalEntry<D> {
    fn clone(&self) -> Self {
        Self {
            domain: self.domain.clone(),
            envelope: self.envelope.clone(),
            operation: self.operation.clone(),
            cursor: self.cursor.clone(),
        }
    }
}

impl<D: Domain> std::fmt::Debug for JournalEntry<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("JournalEntry")
            .field("domain", &self.domain)
            .field("event", &self.envelope.message.frame_kind().as_str())
            .field("session", &self.envelope.header.metadata.session)
            .field("sequence", &self.envelope.header.metadata.position.sequence)
            .field("operation", &self.operation.is_some())
            .field("cursor", &self.cursor.is_some())
            .finish()
    }
}
