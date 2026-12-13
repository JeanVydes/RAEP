#![warn(missing_docs)]

use crate::DeliveryError;
use std::collections::{BTreeMap, VecDeque};
mod batch;
mod consumer;
pub use batch::ReplayBatch;

/// Default bound on tracked consumers when a caller does not state one.
const DEFAULT_MAX_CONSUMERS: usize = 64;

/// A bounded, ordered window of sequenced items with per-consumer retention.
///
/// The window owns three separate facts and never conflates them:
///
/// - what it has **retained** (the journal side),
/// - what each **consumer** has acknowledged (delivery progress),
/// - what it can still **replay** to a consumer (the intersection).
///
/// Acknowledging or unregistering a consumer allows eviction up to the
/// lowest cursor of the remaining registered consumers. With no consumers,
/// the window keeps the retained suffix. Item and byte limits can evict
/// unacknowledged items independently of this floor.
///
/// ```
/// use raep_core::{DeliveryError, ReplayWindow};
///
/// let mut window = ReplayWindow::new(8).unwrap();
/// window.register_consumer("c1").unwrap();
/// window.register_consumer("c2").unwrap();
/// window.append(1, "hello").unwrap();
/// window.acknowledge("c1", 1).unwrap();
/// assert_eq!(window.replay_for("c2", 0).unwrap(), vec![(1, "hello")]);
/// assert_eq!(window.consumer_position("c2"), Some(0)); // read only
/// window.acknowledge("c2", 1).unwrap();
/// assert!(matches!(window.replay_after(0), Err(DeliveryError::ReplayTruncated { .. })));
/// assert!(window.replay_after(1).unwrap().is_empty());
/// ```
#[derive(Clone, Debug)]
pub struct ReplayWindow<T> {
    capacity: usize,
    max_consumers: usize,
    items: VecDeque<(u64, T)>,
    retained_bytes: usize,
    max_bytes: usize,
    encoded_size: fn(&T) -> usize,
    newest: u64,
    consumers: BTreeMap<String, u64>,
}

impl<T> ReplayWindow<T> {
    /// Creates a window with a positive capacity and a default consumer bound.
    ///
    /// # Errors
    ///
    /// Returns [`DeliveryError::InvalidCapacity`] for a zero capacity.
    pub fn new(capacity: usize) -> Result<Self, DeliveryError> {
        Self::with_consumer_limit(capacity, DEFAULT_MAX_CONSUMERS)
    }

    /// Creates a window with an explicit bound on tracked consumers.
    ///
    /// A bound of zero is raised to one: a window that can track no consumer
    /// would make every registration fail.
    ///
    /// # Errors
    ///
    /// Returns [`DeliveryError::InvalidCapacity`] for a zero capacity.
    pub fn with_consumer_limit(
        capacity: usize,
        max_consumers: usize,
    ) -> Result<Self, DeliveryError> {
        if capacity == 0 {
            return Err(DeliveryError::InvalidCapacity);
        }
        Ok(Self {
            capacity,
            max_consumers: max_consumers.max(1),
            items: VecDeque::with_capacity(capacity.min(1024)),
            newest: 0,
            retained_bytes: 0,
            max_bytes: usize::MAX,
            encoded_size: |_| 0,
            consumers: BTreeMap::new(),
        })
    }

    /// Creates a window for a stream that already reached a high-water mark.
    ///
    /// The first appended item must be `high_water + 1`, so a restarted
    /// process neither reissues nor skips sequences. The consumer bound is
    /// the default of [`Self::new`].
    ///
    /// # Errors
    ///
    /// Returns [`DeliveryError::InvalidCapacity`] for a zero capacity.
    pub fn resume_at(capacity: usize, high_water: u64) -> Result<Self, DeliveryError> {
        Self::resume_at_with_consumer_limit(capacity, DEFAULT_MAX_CONSUMERS, high_water)
    }

    /// Creates a window for a stream that already reached a high-water mark,
    /// with an explicit bound on tracked consumers.
    ///
    /// Use this when a restarted process must keep the consumer bound it was
    /// configured with instead of the default.
    ///
    /// # Errors
    ///
    /// Returns [`DeliveryError::InvalidCapacity`] for a zero capacity.
    pub fn resume_at_with_consumer_limit(
        capacity: usize,
        max_consumers: usize,
        high_water: u64,
    ) -> Result<Self, DeliveryError> {
        let mut window = Self::with_consumer_limit(capacity, max_consumers)?;
        window.newest = high_water;
        Ok(window)
    }

    /// Enables byte retention before any item is installed. Size must be
    /// deterministic and stable for a retained item.
    pub fn with_retention_bytes(
        mut self,
        max: usize,
        size: fn(&T) -> usize,
    ) -> Result<Self, DeliveryError> {
        if max == 0 || !self.items.is_empty() {
            return Err(DeliveryError::InvalidCapacity);
        }
        self.max_bytes = max;
        self.encoded_size = size;
        Ok(self)
    }

    fn evict_front(&mut self) {
        if let Some((_, item)) = self.items.pop_front() {
            self.retained_bytes = self
                .retained_bytes
                .saturating_sub((self.encoded_size)(&item));
        }
    }

    fn store(&mut self, sequence: u64, item: T) -> Result<(), DeliveryError> {
        let bytes = (self.encoded_size)(&item);
        let limit = self.max_bytes;
        let room = limit
            .checked_sub(bytes)
            .ok_or(DeliveryError::ItemTooLarge {
                sequence,
                bytes,
                limit,
            })?;
        while !self.items.is_empty()
            && (self.items.len() >= self.capacity || self.retained_bytes > room)
        {
            self.evict_front();
        }
        self.retained_bytes = self
            .retained_bytes
            .checked_add(bytes)
            .ok_or(DeliveryError::InvalidCapacity)?;
        self.items.push_back((sequence, item));
        Ok(())
    }

    /// Appends the next item of the stream.
    ///
    /// Start at 1 in a new window or at the high-water mark plus one after
    /// [resuming](Self::resume_at). Each append advances by exactly one.
    ///
    /// # Errors
    ///
    /// Returns [`DeliveryError::SequenceExhausted`] when the stream already
    /// reached [`u64::MAX`] and no sequence is left, and
    /// [`DeliveryError::NonContiguous`] for a skipped or repeated sequence.
    /// [`DeliveryError::ItemTooLarge`] means the item exceeds the byte bound.
    pub fn append(&mut self, sequence: u64, item: T) -> Result<(), DeliveryError> {
        let expected = self
            .newest
            .checked_add(1)
            .ok_or(DeliveryError::SequenceExhausted)?;
        if sequence != expected {
            return Err(DeliveryError::NonContiguous { sequence, expected });
        }
        self.store(sequence, item)?;
        self.newest = sequence;
        Ok(())
    }

    /// Restores one retained item at or before a durable high-water mark.
    ///
    /// Restoration is permitted only in sequence order and never changes the
    /// newest cursor, which already comes from durable storage.
    ///
    /// # Errors
    ///
    /// Returns [`DeliveryError::CursorInFuture`] when the item exceeds the
    /// durable cursor and [`DeliveryError::NonContiguous`] for a gap in the
    /// restored window.
    pub fn restore(&mut self, sequence: u64, item: T) -> Result<(), DeliveryError> {
        if sequence == 0 {
            return Err(DeliveryError::NonContiguous {
                sequence,
                expected: 1,
            });
        }
        if sequence > self.newest {
            return Err(DeliveryError::CursorInFuture {
                requested: sequence,
                newest: self.newest,
            });
        }
        let expected = match self.items.back() {
            Some((last, _)) => last
                .checked_add(1)
                .ok_or(DeliveryError::SequenceExhausted)?,
            None => sequence,
        };
        if sequence != expected {
            return Err(DeliveryError::NonContiguous { sequence, expected });
        }
        self.store(sequence, item)?;
        Ok(())
    }

    /// Returns the first retained sequence.
    pub fn first_sequence(&self) -> Option<u64> {
        self.items.front().map(|(sequence, _)| *sequence)
    }

    /// Returns the latest retained sequence.
    pub fn last_sequence(&self) -> Option<u64> {
        self.items.back().map(|(sequence, _)| *sequence)
    }

    /// Returns the newest sequence the stream ever appended.
    pub fn high_water(&self) -> u64 {
        self.newest
    }

    /// Returns the number of retained items.
    pub fn len(&self) -> usize {
        self.items.len()
    }

    /// Returns whether the window retains nothing.
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }
}
