//! Single-session admission projection. Not authorization and not runtime state.
use super::DurableStorageError;
use raep_core::OperationKey;
use raep_types::{
    Domain, Event, ExecutionId, InteractionChallenge, InteractionEvent, InteractionId, Response,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// A negative protocol decision, not a storage failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InteractionDenial {
    /// No open challenge with this identifier in the session.
    NotFound,
    /// Incompatible reply or outside the exclusive deadline.
    InvalidPrecondition,
    /// Another request already claimed or consumed this challenge.
    Conflict,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum Phase<R> {
    Open,
    Claimed(OperationKey<R>),
    Consumed,
}

#[derive(PartialEq, Serialize, Deserialize)]
#[serde(bound(serialize = "", deserialize = ""))]
#[serde(deny_unknown_fields)]
struct Challenge<D: Domain> {
    execution: ExecutionId,
    expires_at_ms: i64,
    request: D::InteractionRequest,
    phase: Phase<D::Resource>,
}

/// Persist one per session independently of retained replay. Apply each
/// operation in the same transaction as the corresponding journal change.
/// Never replay historical opens into an existing ledger.
#[derive(PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
#[serde(bound(serialize = "", deserialize = ""))]
pub struct InteractionLedger<D: Domain>(BTreeMap<InteractionId, Challenge<D>>);

impl<D: Domain> InteractionLedger<D> {
    /// Number of unresolved challenges, including consumed replies awaiting host closure.
    pub fn unresolved_count(&self) -> usize {
        self.0.len()
    }

    /// Observe a validated host event atomically with append. A terminal
    /// observation retires all challenges belonging to that execution.
    pub fn observe(&mut self, event: &Event<D>, limit: usize) -> Result<(), DurableStorageError> {
        if let Event::Interaction(observed) = event {
            match &observed.value {
                InteractionEvent::Opened(opened) => {
                    if self.0.contains_key(&opened.id) {
                        return Err(DurableStorageError::Integrity(
                            "duplicate open interaction".into(),
                        ));
                    }
                    if self.0.len() >= limit {
                        return Err(DurableStorageError::Capacity { max: limit });
                    }
                    self.0.insert(
                        opened.id.clone(),
                        Challenge {
                            execution: observed.execution.clone(),
                            expires_at_ms: opened.expires_at_ms,
                            request: opened.request.clone(),
                            phase: Phase::Open,
                        },
                    );
                }
                InteractionEvent::Resolved(id)
                | InteractionEvent::Expired(id)
                | InteractionEvent::Cancelled(id) => {
                    if self
                        .0
                        .get(id)
                        .is_none_or(|c| c.execution != observed.execution)
                    {
                        return Err(DurableStorageError::Integrity(
                            "unmatched interaction completion".into(),
                        ));
                    }
                    self.0.remove(id);
                }
            }
        }
        if event.is_terminal() {
            if let Some(execution) = event.execution() {
                self.0.retain(|_, c| &c.execution != execution);
            }
        }
        Ok(())
    }

    /// After checking replay, reserve exactly one eligible answer. Leave a
    /// claim in place on uncertainty, even if replay events are evicted.
    pub fn claim(
        &mut self,
        key: &OperationKey<D::Resource>,
        id: &InteractionId,
        answer: &D::InteractionAnswer,
        now_millis: i64,
    ) -> Result<(), InteractionDenial> {
        let c = self.0.get_mut(id).ok_or(InteractionDenial::NotFound)?;
        if !matches!(c.phase, Phase::Open) {
            return Err(InteractionDenial::Conflict);
        }
        if now_millis >= c.expires_at_ms
            || D::interaction_answer_route(answer) != c.request.route()
            || !c.request.accepts(answer)
        {
            return Err(InteractionDenial::InvalidPrecondition);
        }
        c.phase = Phase::Claimed(key.clone());
        Ok(())
    }

    /// Consume an acknowledged claim or undo a definite refusal only for
    /// the original key. A closing observation can win this race; settlement
    /// of its matching operation record must never recreate an open challenge.
    pub fn settle(
        &mut self,
        key: &OperationKey<D::Resource>,
        id: &InteractionId,
        outcome: &Response<D>,
    ) -> Result<(), DurableStorageError> {
        let next = match outcome {
            Response::InteractionReceived(receipt) if receipt == id => Phase::Consumed,
            Response::Rejected(_) => Phase::Open,
            _ => {
                return Err(DurableStorageError::Integrity(
                    "mismatched interaction receipt".into(),
                ))
            }
        };
        if let Some(c) = self.0.get_mut(id) {
            if !matches!(&c.phase,Phase::Claimed(owner) if owner==key) {
                return Err(DurableStorageError::Integrity(
                    "interaction claim changed".into(),
                ));
            }
            c.phase = next;
        }
        Ok(())
    }
}

impl<D: Domain> Clone for Challenge<D> {
    fn clone(&self) -> Self {
        Self {
            execution: self.execution.clone(),
            expires_at_ms: self.expires_at_ms,
            request: self.request.clone(),
            phase: self.phase.clone(),
        }
    }
}

impl<D: Domain> Default for InteractionLedger<D> {
    fn default() -> Self {
        Self(BTreeMap::new())
    }
}

impl<D: Domain> Clone for InteractionLedger<D> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<D: Domain> std::fmt::Debug for Challenge<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let phase = match &self.phase {
            Phase::Open => "open",
            Phase::Claimed(_) => "claimed",
            Phase::Consumed => "consumed",
        };
        formatter
            .debug_struct("Challenge")
            .field("execution", &self.execution)
            .field("expires_at_ms", &self.expires_at_ms)
            .field("request", &"<domain request>")
            .field("phase", &phase)
            .finish()
    }
}

impl<D: Domain> std::fmt::Debug for InteractionLedger<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("InteractionLedger")
            .field("unresolved", &self.0.len())
            .finish()
    }
}
