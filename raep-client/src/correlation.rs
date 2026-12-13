#![warn(missing_docs)]

//! Request correlation.
//!
//! Every request the client sends has an envelope id; a server answer refers
//! to it with `ref`. Correlation is bounded: when every slot is occupied, a
//! new request is refused with [`ClientError::CorrelationFull`] instead of
//! silently forgetting an outstanding one. A caller that abandons a request
//! (cancellation, timeout, failed send) releases its slot with
//! [`Correlation::forget`].

use crate::ClientError;
use raep_types::FrameId;
use std::collections::BTreeSet;

/// The outcome of matching one inbound frame.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Correlated {
    /// The frame answers a pending request.
    Answer {
        /// The request it answers.
        request: FrameId,
        /// The answer frame id.
        answer: FrameId,
    },
    /// The event is related to a pending request but does not finish it.
    ///
    /// For example, `USER_INPUT_ACCEPTED` can refer to the submitted frame;
    /// the request remains pending until its `OPERATION_RESULT` arrives.
    RelatedEvent {
        /// The request this event relates to.
        request: FrameId,
        /// The related event frame id.
        event: FrameId,
    },
    /// The frame is an unsolicited event.
    Event,
    /// The frame answers an id the client never sent or already forgot.
    UnknownReference {
        /// The dangling reference.
        reference: FrameId,
    },
}

/// Bounded pending-request bookkeeping.
#[derive(Clone, Debug)]
pub struct Correlation {
    capacity: usize,
    pending: BTreeSet<FrameId>,
}

impl Correlation {
    /// Creates correlation state with a positive bound.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::InvalidCapacity`] for zero capacity.
    pub fn new(capacity: usize) -> Result<Self, ClientError> {
        if capacity == 0 {
            return Err(ClientError::InvalidCapacity);
        }
        Ok(Self {
            capacity,
            pending: BTreeSet::new(),
        })
    }

    /// Records a request the client just sent.
    ///
    /// Tracking an already pending id is a no-op: one request occupies one
    /// slot.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::CorrelationFull`] when every slot is occupied.
    /// The caller must first resolve or [`Correlation::forget`] a request; no
    /// pending request is evicted to make room.
    pub fn track(&mut self, id: FrameId) -> Result<(), ClientError> {
        if self.pending.contains(&id) {
            return Ok(());
        }
        if self.pending.len() >= self.capacity {
            return Err(ClientError::CorrelationFull {
                capacity: self.capacity,
            });
        }
        self.pending.insert(id);
        Ok(())
    }

    /// Releases one pending request without an answer.
    ///
    /// Returns whether it was pending. Used when a request is abandoned, or
    /// when the carrier refused the frame after it was tracked.
    pub fn forget(&mut self, id: &FrameId) -> bool {
        self.pending.remove(id)
    }

    /// Matches an inbound frame against the pending requests, resolving the
    /// request it answers.
    pub fn observe<F: FnOnce() -> FrameId>(
        &mut self,
        reference: Option<&FrameId>,
        own_id: F,
    ) -> Correlated {
        match reference {
            None => Correlated::Event,
            Some(reference) => {
                if self.pending.remove(reference) {
                    Correlated::Answer {
                        request: reference.clone(),
                        answer: own_id(),
                    }
                } else {
                    Correlated::UnknownReference {
                        reference: reference.clone(),
                    }
                }
            }
        }
    }

    /// Observes an event reference without completing the request.
    pub fn observe_event<F: FnOnce() -> FrameId>(
        &self,
        reference: Option<&FrameId>,
        own_id: F,
    ) -> Correlated {
        match reference {
            None => Correlated::Event,
            Some(reference) if self.pending.contains(reference) => Correlated::RelatedEvent {
                request: reference.clone(),
                event: own_id(),
            },
            Some(reference) => Correlated::UnknownReference {
                reference: reference.clone(),
            },
        }
    }

    /// Returns the number of pending requests.
    pub fn len(&self) -> usize {
        self.pending.len()
    }

    /// Returns whether nothing is pending.
    pub fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    /// Removes and returns every unanswered request when a carrier is
    /// replaced. Their outcomes are unknown and must be reconciled explicitly.
    pub fn drain(&mut self) -> Vec<FrameId> {
        std::mem::take(&mut self.pending).into_iter().collect()
    }
}
