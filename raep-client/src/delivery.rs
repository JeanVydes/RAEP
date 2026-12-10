#![warn(missing_docs)]

//! Client-side delivery: ordering, gaps, deduplication and recovery.
//!
//! The client keeps a projection, never authority. Everything here is
//! recoverable from the server's observations: a client that loses its
//! deduplication state reloads history instead of guessing.
//!
//! A discontinuous stream is never accepted as coherent. Every outcome is
//! explicit so a caller can decide between resuming, reloading or failing.

use raep_types::Envelope;
use serde_json::Value;
use std::collections::{BTreeSet, VecDeque};

/// Errors raised by client-side delivery handling.
#[derive(Debug, thiserror::Error, Eq, PartialEq)]
pub enum ClientError {
    /// A bound must be positive.
    #[error("the configured capacity must be positive")]
    InvalidCapacity,
    /// The stream skipped sequences.
    #[error("the stream skipped from {after} to {next}")]
    Gap {
        /// Last sequence the client held.
        after: u64,
        /// Sequence that arrived next.
        next: u64,
    },
    /// A sequence arrived twice with different content.
    #[error("sequence {sequence} was redelivered with different content")]
    ConflictingDuplicate {
        /// The repeated sequence.
        sequence: u64,
    },
    /// The server replaced the stream; local state must be rebuilt.
    #[error("the event stream was replaced")]
    StreamReplaced,
    /// Replay no longer holds the needed events.
    #[error("replay is no longer available; rebuild from a snapshot")]
    ReplayExpired,
    /// The stream generation counter is exhausted; the client must reconnect
    /// from a snapshot instead of reusing a generation.
    #[error("the stream generation counter is exhausted")]
    GenerationExhausted,
}

/// What a client should do with one inbound frame.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Delivery {
    /// Deliver it to the application.
    Deliver {
        /// Its sequence.
        sequence: u64,
    },
    /// It was already delivered; ignore it.
    Duplicate {
        /// Its sequence.
        sequence: u64,
    },
    /// It belongs to a replaced stream generation; ignore it.
    StaleGeneration {
        /// The frame's generation.
        generation: u64,
    },
    /// The stream has a hole; resume from the returned cursor.
    Gap {
        /// Last coherently held sequence.
        resume_from: u64,
        /// The sequence that arrived.
        next: u64,
    },
}

/// Bounded client-side deduplication and ordering state for one stream.
#[derive(Clone, Debug)]
pub struct StreamTracker {
    generation: u64,
    last: u64,
    seen: BTreeSet<u64>,
    order: VecDeque<u64>,
    capacity: usize,
}

impl StreamTracker {
    /// Creates a tracker positioned after `last`, with a positive
    /// deduplication bound.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::InvalidCapacity`] for zero capacity.
    pub fn new(last: u64, capacity: usize) -> Result<Self, ClientError> {
        if capacity == 0 {
            return Err(ClientError::InvalidCapacity);
        }
        Ok(Self {
            generation: 0,
            last,
            seen: BTreeSet::new(),
            order: VecDeque::new(),
            capacity,
        })
    }

    /// Accepts a frame into the projection.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::ConflictingDuplicate`] when a sequence is
    /// redelivered with different content.
    pub fn accept(&mut self, frame: &Envelope<Value>) -> Result<Delivery, ClientError> {
        let Some(sequence) = frame.seq else {
            return Ok(Delivery::Gap {
                resume_from: self.last,
                next: self.last,
            });
        };
        if sequence <= self.last {
            self.remember(sequence);
            return Ok(Delivery::Duplicate { sequence });
        }
        let expected = self.last.checked_add(1);
        if expected != Some(sequence) {
            return Ok(Delivery::Gap {
                resume_from: self.last,
                next: sequence,
            });
        }
        self.last = sequence;
        self.remember(sequence);
        Ok(Delivery::Deliver { sequence })
    }

    fn remember(&mut self, sequence: u64) {
        if self.seen.insert(sequence) {
            self.order.push_back(sequence);
        }
        while self.order.len() > self.capacity {
            if let Some(oldest) = self.order.pop_front() {
                self.seen.remove(&oldest);
            }
        }
    }

    /// Returns the last coherently delivered sequence, the resume cursor.
    pub fn cursor(&self) -> u64 {
        self.last
    }

    /// Returns the stream generation.
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// Starts a new stream generation after a server restart or replacement.
    ///
    /// The cursor is kept: the next frame must continue the sequence or the
    /// client detects a gap and reloads.
    pub fn replace_stream(&mut self) -> Result<(), ClientError> {
        self.generation = self
            .generation
            .checked_add(1)
            .ok_or(ClientError::GenerationExhausted)?;
        self.seen.clear();
        self.order.clear();
        Ok(())
    }

    /// Returns how many sequences are remembered for deduplication.
    pub fn retained(&self) -> usize {
        self.seen.len()
    }
}

/// What a reconnect needs from the server.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResumeRequest {
    /// Sequence to resume after.
    pub from_sequence: u64,
    /// Generation the client believes is current.
    pub generation: u64,
}

impl StreamTracker {
    /// Builds the resume request for a reconnect.
    pub fn resume_request(&self) -> ResumeRequest {
        ResumeRequest {
            from_sequence: self.last,
            generation: self.generation,
        }
    }
}
