#![warn(missing_docs)]

//! Request correlation.
//!
//! Every request the client sends has an envelope id; a server answer refers
//! to it with `ref`. Correlation is bounded: a client that never receives an
//! answer forgets the oldest pending request instead of growing forever.

use raep_types::FrameId;
use std::collections::{BTreeMap, VecDeque};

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
    pending: BTreeMap<FrameId, ()>,
    order: VecDeque<FrameId>,
}

impl Correlation {
    /// Creates correlation state with a positive bound.
    ///
    /// # Errors
    ///
    /// Returns an error for zero capacity.
    pub fn new(capacity: usize) -> Result<Self, crate::ClientError> {
        if capacity == 0 {
            return Err(crate::ClientError::InvalidCapacity);
        }
        Ok(Self {
            capacity,
            pending: BTreeMap::new(),
            order: VecDeque::new(),
        })
    }

    /// Records a request the client just sent.
    ///
    /// When full, the oldest pending request is forgotten.
    pub fn track(&mut self, id: FrameId) {
        if self.pending.insert(id.clone(), ()).is_none() {
            self.order.push_back(id);
        }
        while self.pending.len() > self.capacity {
            if let Some(oldest) = self.order.pop_front() {
                self.pending.remove(&oldest);
            }
        }
    }

    /// Matches an inbound frame against the pending requests.
    pub fn observe<F: FnOnce() -> FrameId>(
        &mut self,
        reference: Option<&FrameId>,
        own_id: F,
    ) -> Correlated {
        match reference {
            None => Correlated::Event,
            Some(reference) => {
                if self.pending.remove(reference).is_some() {
                    self.order.retain(|id| id != reference);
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

    /// Returns the number of pending requests.
    pub fn len(&self) -> usize {
        self.pending.len()
    }

    /// Returns whether nothing is pending.
    pub fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }
}
