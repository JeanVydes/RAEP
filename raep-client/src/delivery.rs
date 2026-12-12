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
use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeMap, VecDeque};
use std::hash::{Hash, Hasher};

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
    /// The application attempted to confirm a sequence not yet received.
    #[error("cannot confirm sequence {requested}; received cursor is {received}")]
    ConfirmationAhead {
        /// Sequence requested by the application.
        requested: u64,
        /// Last contiguous sequence received.
        received: u64,
    },
    /// The application attempted to confirm past an unconfirmed sequence.
    #[error("cannot confirm sequence {requested}; next contiguous confirmation is {expected}")]
    ConfirmationGap {
        /// Sequence requested by the application.
        requested: u64,
        /// Next sequence that can be confirmed.
        expected: u64,
    },
    /// The application tried to confirm a frame that was not delivered.
    #[error("the sequence is not pending application confirmation")]
    NotPendingConfirmation,
    /// An ACK omitted its unsigned `last_seq` or stable `consumer_id`.
    #[error("ACK requires an unsigned last_seq and a nonempty consumer_id")]
    InvalidAcknowledgement,
    /// An ACK tried to advance past the application-confirmed cursor.
    #[error("cannot acknowledge sequence {requested}; confirmed cursor is {confirmed}")]
    AcknowledgementAhead {
        /// Sequence requested by the ACK.
        requested: u64,
        /// Last application-confirmed sequence.
        confirmed: u64,
    },
    /// The client must process or confirm pending events before receiving more.
    #[error("the application confirmation window is full")]
    ConfirmationBackpressure,
    /// A snapshot attempted to move the sequence cursor backwards.
    #[error("snapshot cursor {requested} is older than confirmed cursor {confirmed}")]
    CursorRegression {
        /// Sequence represented by the supplied snapshot.
        requested: u64,
        /// Current application-confirmed sequence.
        confirmed: u64,
    },
    /// A connection is shut down or not ready for I/O.
    #[error("the client has no open carrier")]
    NotConnected,
    /// The client was permanently shut down and cannot reconnect.
    #[error("the client has been shut down")]
    Shutdown,
    /// A typed wire payload could not be encoded as JSON.
    #[error("wire payload serialization failed: {0}")]
    Serialization(String),
    /// Every correlation slot is occupied by an unanswered request.
    #[error("all {capacity} pending request slots are in use")]
    CorrelationFull {
        /// The configured bound.
        capacity: usize,
    },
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
    /// Its sequence is older than the deduplication window, so the client
    /// cannot tell whether it was seen. It is not delivered.
    Expired {
        /// Its sequence.
        sequence: u64,
    },
    /// It belongs to a replaced stream generation; ignore it.
    StaleGeneration {
        /// The frame's generation.
        generation: u64,
    },
    /// It carries no sequence (connection-level frames such as `HELLO` or
    /// `ERROR`). It is not part of the ordered stream and is never a gap.
    Unsequenced,
    /// The stream has a hole; resume from the returned cursor.
    Gap {
        /// Last application-confirmed sequence.
        resume_from: u64,
        /// The sequence that arrived.
        next: u64,
    },
    /// The server reported that the requested replay range has expired.
    /// The application must rebuild from an authoritative snapshot.
    ReplayExpired {
        /// Last application-confirmed sequence to use for recovery.
        resume_from: u64,
    },
}

/// Bounded client-side receive, application-confirmation and deduplication
/// state for one stream.
#[derive(Clone, Debug)]
pub struct StreamTracker {
    generation: u64,
    received: u64,
    confirmed: u64,
    seen: BTreeMap<u64, u64>,
    order: VecDeque<u64>,
    pending: VecDeque<u64>,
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
            received: last,
            confirmed: last,
            seen: BTreeMap::new(),
            order: VecDeque::new(),
            pending: VecDeque::new(),
            capacity,
        })
    }

    /// Accepts a frame that belongs to `generation` into the projection.
    ///
    /// A frame from a superseded generation is rejected as
    /// [`Delivery::StaleGeneration`] and never advances the cursor or the
    /// deduplication state. A frame without a sequence is
    /// [`Delivery::Unsequenced`].
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::ConflictingDuplicate`] when a sequence inside
    /// the deduplication window is redelivered with different content.
    pub fn accept(
        &mut self,
        frame: &Envelope<Value>,
        generation: u64,
    ) -> Result<Delivery, ClientError> {
        if generation != self.generation {
            return Ok(Delivery::StaleGeneration { generation });
        }
        let Some(sequence) = frame.seq else {
            return Ok(Delivery::Unsequenced);
        };
        let digest = content_digest(frame);
        if sequence <= self.received {
            return match self.seen.get(&sequence) {
                Some(seen) if *seen == digest => Ok(Delivery::Duplicate { sequence }),
                Some(_) => Err(ClientError::ConflictingDuplicate { sequence }),
                None => Ok(Delivery::Expired { sequence }),
            };
        }
        let expected = self.received.checked_add(1);
        if expected != Some(sequence) {
            return Ok(Delivery::Gap {
                resume_from: self.confirmed,
                next: sequence,
            });
        }
        if self.pending.len() >= self.capacity {
            return Err(ClientError::ConfirmationBackpressure);
        }
        self.received = sequence;
        self.pending.push_back(sequence);
        self.remember(sequence, digest);
        Ok(Delivery::Deliver { sequence })
    }

    fn remember(&mut self, sequence: u64, digest: u64) {
        if self.seen.insert(sequence, digest).is_none() {
            self.order.push_back(sequence);
        }
        while self.order.len() > self.capacity {
            if let Some(oldest) = self.order.pop_front() {
                self.seen.remove(&oldest);
            }
        }
    }

    /// Confirms that the application has applied `sequence`.
    ///
    /// Only the next contiguous received sequence may be confirmed. Repeating
    /// an already confirmed value is idempotent. This cursor is the one safe
    /// to acknowledge to a server or include in a reconnect request.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::ConfirmationAhead`] for a sequence not received,
    /// [`ClientError::ConfirmationGap`] when an earlier delivery remains
    /// unconfirmed, or [`ClientError::NotPendingConfirmation`] for a sequence
    /// that was not offered to the application.
    pub fn confirm(&mut self, sequence: u64) -> Result<(), ClientError> {
        if sequence <= self.confirmed {
            return Ok(());
        }
        if sequence > self.received {
            return Err(ClientError::ConfirmationAhead {
                requested: sequence,
                received: self.received,
            });
        }
        let expected = self
            .confirmed
            .checked_add(1)
            .ok_or(ClientError::ConfirmationAhead {
                requested: sequence,
                received: self.received,
            })?;
        if sequence != expected {
            return Err(ClientError::ConfirmationGap {
                requested: sequence,
                expected,
            });
        }
        if self.pending.front().copied() != Some(sequence) {
            return Err(ClientError::NotPendingConfirmation);
        }
        self.pending.pop_front();
        self.confirmed = sequence;
        Ok(())
    }

    /// Returns the last contiguous sequence received from the carrier.
    pub fn received_cursor(&self) -> u64 {
        self.received
    }

    /// Returns the last contiguous sequence applied and confirmed by the
    /// application. Use this for ACK and reconnect.
    pub fn cursor(&self) -> u64 {
        self.confirmed
    }

    /// Returns the last application-confirmed sequence.
    pub fn confirmed_cursor(&self) -> u64 {
        self.confirmed
    }

    /// Returns the stream generation.
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// Starts a new stream generation after a server restart or replacement.
    ///
    /// Unconfirmed deliveries are discarded and the cursor returns to the
    /// application-confirmed sequence. The next frame must continue after it
    /// or the client detects a gap and reloads.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::GenerationExhausted`] when the counter overflows.
    pub fn replace_stream(&mut self) -> Result<(), ClientError> {
        self.generation = self
            .generation
            .checked_add(1)
            .ok_or(ClientError::GenerationExhausted)?;
        self.seen.clear();
        self.order.clear();
        self.pending.clear();
        self.received = self.confirmed;
        Ok(())
    }

    /// Drops unconfirmed deliveries after an explicit replay discontinuity.
    /// The application-confirmed cursor remains authoritative.
    pub fn mark_discontinuity(&mut self) {
        self.received = self.confirmed;
        self.pending.clear();
    }

    /// Rebuilds the client projection from an application-applied snapshot.
    /// The snapshot sequence becomes both the received and confirmed cursor.
    pub fn rebuild_at(&mut self, sequence: u64) -> Result<(), ClientError> {
        if sequence < self.confirmed {
            return Err(ClientError::CursorRegression {
                confirmed: self.confirmed,
                requested: sequence,
            });
        }
        self.received = sequence;
        self.confirmed = sequence;
        self.pending.clear();
        self.seen.clear();
        self.order.clear();
        Ok(())
    }

    /// Returns how many received sequences await application confirmation.
    pub fn pending_confirmations(&self) -> usize {
        self.pending.len()
    }

    /// Returns how many sequences are remembered for deduplication.
    pub fn retained(&self) -> usize {
        self.seen.len()
    }
}

/// Stable content digest of one envelope.
///
/// The digest covers the serialized envelope, sequence and payload included,
/// so two frames with the same sequence but different content never collapse
/// into an ordinary duplicate, while an exact redelivery always does. It is
/// compared only inside one client's deduplication window, never persisted or
/// shared across builds.
fn content_digest(frame: &Envelope<Value>) -> u64 {
    let mut hasher = DefaultHasher::new();
    match serde_json::to_string(frame) {
        Ok(serialized) => serialized.hash(&mut hasher),
        // An unrepresentable envelope still gets a stable digest from its
        // identifying fields, so it can never be mistaken for another frame.
        Err(_) => {
            frame.id.as_str().hash(&mut hasher);
            frame.seq.hash(&mut hasher);
        }
    }
    hasher.finish()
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
            from_sequence: self.confirmed,
            generation: self.generation,
        }
    }
}
