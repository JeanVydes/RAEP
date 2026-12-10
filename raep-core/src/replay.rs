#![warn(missing_docs)]

use crate::DeliveryError;
use std::collections::{BTreeMap, VecDeque};

/// A bounded, ordered window of sequenced items with per-consumer retention.
///
/// The window owns three separate facts and never conflates them:
///
/// - what it has **retained** (the journal side),
/// - what each **consumer** has acknowledged (delivery progress),
/// - what it can still **replay** to a consumer (the intersection).
///
/// An acknowledgement from one consumer therefore never destroys data another
/// consumer still needs: an item is evicted only when the window is full (the
/// retention bound) or when every registered consumer has acknowledged it.
///
/// ```
/// use raep_core::ReplayWindow;
///
/// let mut window = ReplayWindow::new(8).unwrap();
/// window.register_consumer("c1").unwrap();
/// window.append(1, "hello").unwrap();
/// assert_eq!(window.replay_for("c1", 0).unwrap(), vec![(1, "hello")]);
/// window.acknowledge("c1", 1).unwrap();
/// ```
#[derive(Clone, Debug)]
pub struct ReplayWindow<T> {
    capacity: usize,
    max_consumers: usize,
    items: VecDeque<(u64, T)>,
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
        Self::with_consumer_limit(capacity, 64)
    }

    /// Creates a window with an explicit bound on tracked consumers.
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
            consumers: BTreeMap::new(),
        })
    }

    /// Creates a window for a stream that already reached a high-water mark.
    ///
    /// The first appended item must be `high_water + 1`, so a restarted
    /// process neither reissues nor skips sequences.
    ///
    /// # Errors
    ///
    /// Returns [`DeliveryError::InvalidCapacity`] for a zero capacity.
    pub fn resume_at(capacity: usize, high_water: u64) -> Result<Self, DeliveryError> {
        let mut window = Self::new(capacity)?;
        window.newest = high_water;
        Ok(window)
    }

    /// Registers a consumer that starts behind the first retained item.
    ///
    /// Re-registering an existing consumer keeps its acknowledged position.
    ///
    /// # Errors
    ///
    /// Returns [`DeliveryError::ConsumerLimit`] once the bound is reached.
    pub fn register_consumer(&mut self, consumer: &str) -> Result<(), DeliveryError> {
        if self.consumers.contains_key(consumer) {
            return Ok(());
        }
        if self.consumers.len() >= self.max_consumers {
            return Err(DeliveryError::ConsumerLimit {
                max: self.max_consumers,
            });
        }
        self.consumers.insert(consumer.to_owned(), 0);
        Ok(())
    }

    /// Removes a consumer that disconnected.
    ///
    /// Its acknowledgement is dropped and items it alone held are evicted once
    /// the remaining consumers have acknowledged them.
    pub fn unregister_consumer(&mut self, consumer: &str) {
        self.consumers.remove(consumer);
        self.evict_acknowledged();
    }

    /// Appends the next item of the stream.
    ///
    /// The sequence must continue the stream: the first item may start
    /// anywhere, every later item must be exactly the previous one plus one.
    ///
    /// # Errors
    ///
    /// Returns [`DeliveryError::NonContiguous`] for a skipped or repeated
    /// sequence.
    pub fn append(&mut self, sequence: u64, item: T) -> Result<(), DeliveryError> {
        let expected = self
            .newest
            .checked_add(1)
            .ok_or(DeliveryError::NonContiguous {
                sequence,
                expected: self.newest,
            })?;
        if sequence != expected {
            return Err(DeliveryError::NonContiguous { sequence, expected });
        }
        if self.items.len() == self.capacity {
            self.items.pop_front();
        }
        self.items.push_back((sequence, item));
        self.newest = sequence;
        Ok(())
    }

    /// Returns items after a consumer's cursor, in order.
    ///
    /// # Errors
    ///
    /// - [`DeliveryError::ReplayTruncated`] when the cursor is older than the
    ///   retained window: the caller must resynchronize from a snapshot.
    /// - [`DeliveryError::CursorInFuture`] when the cursor is ahead of the
    ///   newest retained item.
    pub fn replay_after(&self, last_seen: u64) -> Result<Vec<(u64, T)>, DeliveryError>
    where
        T: Clone,
    {
        if last_seen > self.newest {
            return Err(DeliveryError::CursorInFuture {
                requested: last_seen,
                newest: self.newest,
            });
        }
        match self.items.front() {
            // The window retains nothing: only the newest cursor is resumable.
            None if last_seen < self.newest => Err(DeliveryError::ReplayTruncated {
                requested: last_seen.checked_add(1).unwrap_or(last_seen),
                first: self.newest,
            }),
            None => Ok(Vec::new()),
            Some((first, _)) => {
                let requested = last_seen
                    .checked_add(1)
                    .ok_or(DeliveryError::CursorInFuture {
                        requested: last_seen,
                        newest: self.newest,
                    })?;
                if requested < *first {
                    return Err(DeliveryError::ReplayTruncated {
                        requested,
                        first: *first,
                    });
                }
                Ok(self
                    .items
                    .iter()
                    .filter(|(sequence, _)| *sequence > last_seen)
                    .cloned()
                    .collect())
            }
        }
    }

    /// Returns items after a registered consumer's acknowledged position.
    ///
    /// # Errors
    ///
    /// Returns the same outcomes as [`Self::replay_after`], and
    /// [`DeliveryError::NonContiguous`] when the consumer is unknown.
    pub fn replay_for(&self, consumer: &str, last_seen: u64) -> Result<Vec<(u64, T)>, DeliveryError>
    where
        T: Clone,
    {
        if !self.consumers.contains_key(consumer) {
            return Err(DeliveryError::NonContiguous {
                sequence: last_seen,
                expected: last_seen,
            });
        }
        self.replay_after(last_seen)
    }

    /// Records a consumer's delivery progress.
    ///
    /// The acknowledgement is monotonic: an older value is ignored, and a
    /// value beyond the newest retained item is rejected.
    ///
    /// # Errors
    ///
    /// Returns [`DeliveryError::CursorInFuture`] for an unretained sequence
    /// and [`DeliveryError::NonContiguous`] for an unknown consumer.
    pub fn acknowledge(&mut self, consumer: &str, sequence: u64) -> Result<(), DeliveryError> {
        let newest = self.newest;
        if sequence > newest {
            return Err(DeliveryError::CursorInFuture {
                requested: sequence,
                newest,
            });
        }
        let current = self
            .consumers
            .get_mut(consumer)
            .ok_or(DeliveryError::NonContiguous {
                sequence,
                expected: sequence,
            })?;
        if sequence > *current {
            *current = sequence;
        }
        self.evict_acknowledged();
        Ok(())
    }

    /// Evicts items every registered consumer has acknowledged.
    fn evict_acknowledged(&mut self) {
        if self.consumers.is_empty() {
            return;
        }
        let floor = self.consumers.values().copied().min().unwrap_or(0);
        while self
            .items
            .front()
            .is_some_and(|(sequence, _)| *sequence <= floor)
        {
            self.items.pop_front();
        }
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

    /// Returns the acknowledged position of a consumer.
    pub fn consumer_position(&self, consumer: &str) -> Option<u64> {
        self.consumers.get(consumer).copied()
    }
}
