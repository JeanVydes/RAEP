//! Bounded projection for one retained stream.
use crate::ClientError;
use raep_types::{Envelope, Event, Sequence, SessionId, StreamId, StreamPosition};
use std::collections::{BTreeMap, VecDeque};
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
    /// Reader stopped without an explicit replay gap. Inspect the control
    /// error and reattach; this is not an execution outcome.
    Interrupted,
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
    seen: BTreeMap<u64, Envelope<Event>>,
    stream: Option<StreamId>,
    session: Option<SessionId>,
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
    pub fn new(last: Option<StreamPosition>, capacity: usize) -> Result<Self, ClientError> {
        if capacity == 0 {
            return Err(ClientError::InvalidCapacity);
        }
        let sequence = last.as_ref().map_or(0, |p| p.sequence.get());
        Ok(Self {
            session: None,
            stream: last.map(|p| p.stream),
            generation: 0,
            received: sequence,
            confirmed: sequence,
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
    /// deduplication state.
    ///
    /// # Errors
    ///
    /// Returns [`ClientError::ConflictingDuplicate`] when a sequence inside
    /// the deduplication window is redelivered with different content.
    pub fn accept(
        &mut self,
        frame: &Envelope<Event>,
        generation: u64,
    ) -> Result<Delivery, ClientError> {
        if generation != self.generation {
            return Ok(Delivery::StaleGeneration { generation });
        }
        let metadata = &frame.header.metadata;
        let position = &metadata.position;
        if self.stream.as_ref().is_some_and(|s| s != &position.stream)
            || self
                .session
                .as_ref()
                .is_some_and(|s| s != &metadata.session)
        {
            return Err(ClientError::StreamReplaced);
        }
        let sequence = position.sequence.get();
        if sequence <= self.received {
            return match self.seen.get(&sequence) {
                Some(seen) if seen == frame => Ok(Delivery::Duplicate { sequence }),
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
        self.stream.get_or_insert_with(|| position.stream.clone());
        self.session.get_or_insert_with(|| metadata.session.clone());
        self.remember(sequence, frame.clone());
        Ok(Delivery::Deliver { sequence })
    }

    fn remember(&mut self, sequence: u64, digest: Envelope<Event>) {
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

    /// Last application-confirmed position for ACK and reconnect.
    pub fn cursor(&self) -> Option<StreamPosition> {
        Some(StreamPosition {
            stream: self.stream.clone()?,
            sequence: Sequence::new(self.confirmed)?,
        })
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
    pub fn mark_discontinuity(&mut self) -> Result<(), ClientError> {
        self.replace_stream()
    }
    pub(crate) fn check_pending(&self, event: &Envelope<Event>) -> Result<(), ClientError> {
        if self
            .seen
            .get(&event.header.metadata.position.sequence.get())
            != Some(event)
        {
            return Err(ClientError::NotPendingConfirmation);
        }
        Ok(())
    }
    pub(crate) fn bind(
        &mut self,
        binding: &raep_types::Attachment,
        after: Option<&StreamPosition>,
    ) -> Result<(), ClientError> {
        let sequence = after.map_or(0, |p| p.sequence.get());
        if after.is_some_and(|p| p.stream != binding.stream)
            || sequence > binding.high_water.map_or(0, Sequence::get)
        {
            return Err(ClientError::StreamReplaced);
        }
        self.replace_stream()?;
        self.session = Some(binding.session.clone());
        self.stream = Some(binding.stream.clone());
        self.confirmed = sequence;
        self.received = sequence;
        Ok(())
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
        self.replace_stream()?;
        self.received = sequence;
        self.confirmed = sequence;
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
