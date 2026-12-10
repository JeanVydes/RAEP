#![warn(missing_docs)]

//! Ordered publication for one session's event stream.
//!
//! A session has exactly one sequencing owner at a time. Publication is the
//! ordered pipeline: allocate a sequence, write it to the retained log, then
//! make the event visible. The sequence is never reused, even when the write
//! fails: a burned value is a declared gap, not silent duplication.

use raep_core::{DeliveryError, ReplayWindow, SequenceExhausted, Sequencer};
use raep_types::{Envelope, FrameType, StandardFrameType};
use serde_json::Value;

/// The delivery state of one session: sequence, retention and authority.
#[derive(Clone, Debug)]
pub struct SessionDelivery {
    sequencer: Sequencer,
    replay: ReplayWindow<Envelope<Value>>,
}

impl SessionDelivery {
    /// Creates delivery state that continues after a durable high-water mark.
    ///
    /// # Errors
    ///
    /// Returns [`DeliveryError::InvalidCapacity`] for a zero replay capacity.
    pub fn new(
        replay_capacity: usize,
        max_consumers: usize,
        high_water: u64,
    ) -> Result<Self, DeliveryError> {
        Ok(Self {
            sequencer: Sequencer::from_high_water(high_water),
            replay: ReplayWindow::with_consumer_limit(replay_capacity, max_consumers)?,
        })
    }

    /// Allocates the next sequence without publishing it.
    ///
    /// # Errors
    ///
    /// Returns [`DeliveryError`] when the sequence space is exhausted.
    pub fn reserve(&mut self) -> Result<u64, DeliveryError> {
        self.sequencer
            .allocate()
            .map_err(|SequenceExhausted| DeliveryError::NonMonotonic {
                sequence: u64::MAX,
                last: u64::MAX,
            })
    }

    /// Publishes one already-numbered event into the retained log.
    ///
    /// # Errors
    ///
    /// Returns [`DeliveryError`] when the sequence is not the next one.
    pub fn publish(&mut self, event: Envelope<Value>) -> Result<Envelope<Value>, DeliveryError> {
        let sequence = event.seq.ok_or(DeliveryError::NonContiguous {
            sequence: 0,
            expected: self.replay.high_water().saturating_add(1),
        })?;
        self.replay.append(sequence, event.clone())?;
        Ok(event)
    }

    /// Numbers and publishes one standard event.
    ///
    /// # Errors
    ///
    /// Returns [`DeliveryError`] when the sequence is exhausted or the log
    /// rejects the event. On failure the allocated sequence is burned.
    pub fn emit(
        &mut self,
        session_id: &str,
        kind: StandardFrameType,
        payload: Value,
        timestamp: i64,
    ) -> Result<Envelope<Value>, DeliveryError> {
        let sequence = self.reserve()?;
        let mut event = Envelope::new(FrameType::Standard(kind), payload, timestamp);
        event.session_id = session_id.to_owned();
        event.seq = Some(sequence);
        self.publish(event)
    }

    /// Reads retained events after a cursor.
    ///
    /// # Errors
    ///
    /// Returns truncation or future-cursor outcomes explicitly.
    pub fn replay_after(&self, last_seen: u64) -> Result<Vec<Envelope<Value>>, DeliveryError> {
        self.replay
            .replay_after(last_seen)
            .map(|items| items.into_iter().map(|(_, event)| event).collect())
    }

    /// Registers a consumer that receives replay.
    ///
    /// # Errors
    ///
    /// Returns [`DeliveryError::ConsumerLimit`] when the bound is reached.
    pub fn register_consumer(&mut self, consumer: &str) -> Result<(), DeliveryError> {
        self.replay.register_consumer(consumer)
    }

    /// Records one consumer's progress.
    ///
    /// # Errors
    ///
    /// Returns an error for a future value or an unknown consumer.
    pub fn acknowledge(&mut self, consumer: &str, sequence: u64) -> Result<(), DeliveryError> {
        self.replay.acknowledge(consumer, sequence)
    }

    /// Removes a disconnected consumer.
    pub fn unregister_consumer(&mut self, consumer: &str) {
        self.replay.unregister_consumer(consumer);
    }

    /// Returns the newest published sequence.
    pub fn high_water(&self) -> u64 {
        self.replay.high_water()
    }

    /// Returns the first retained sequence, if any.
    pub fn oldest_retained(&self) -> Option<u64> {
        self.replay.first_sequence()
    }

    /// Returns whether the sequence space is exhausted.
    pub fn is_exhausted(&self) -> bool {
        self.sequencer.is_exhausted()
    }
}
