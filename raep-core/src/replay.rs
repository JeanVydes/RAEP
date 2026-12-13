#![warn(missing_docs)]

use crate::DeliveryError;
use std::collections::{BTreeMap, VecDeque};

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
                .checked_sub((self.encoded_size)(&item))
                .unwrap_or_default();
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

    /// Registers a consumer that starts behind the first retained item.
    ///
    /// Re-registering an existing consumer keeps its acknowledged position.
    ///
    /// # Errors
    ///
    /// Returns [`DeliveryError::ConsumerLimit`] once the bound is reached.
    pub fn register_consumer(&mut self, consumer: &str) -> Result<(), DeliveryError> {
        self.register_consumer_at(consumer, 0)
    }

    /// Registers a consumer at an already-established contiguous cursor.
    ///
    /// The cursor is checked against the stream high-water mark before the
    /// consumer is created, so a future acknowledgement cannot be smuggled in
    /// through registration.
    ///
    /// # Errors
    ///
    /// Returns [`DeliveryError::CursorInFuture`] for a cursor beyond the
    /// stream or [`DeliveryError::ConsumerLimit`] when the bound is reached.
    pub fn register_consumer_at(
        &mut self,
        consumer: &str,
        cursor: u64,
    ) -> Result<(), DeliveryError> {
        let existing = self.consumers.contains_key(consumer);
        let commit = self.prepare_consumer_at(consumer, cursor)?;
        if !existing {
            commit();
        }
        Ok(())
    }

    /// Validates a new generation's resume cursor and reserves exclusive access
    /// to its retention slot. Calling the returned closure installs the cursor;
    /// dropping it preserves the previous generation's position. Neither path
    /// evicts events. A reconnect may resume earlier if still retained.
    pub fn prepare_consumer_at<'a>(
        &'a mut self,
        consumer: &'a str,
        cursor: u64,
    ) -> Result<impl FnOnce() + 'a, DeliveryError> {
        self.validate_cursor(cursor)?;
        if self.consumers.len() >= self.max_consumers && !self.consumers.contains_key(consumer) {
            return Err(DeliveryError::ConsumerLimit {
                max: self.max_consumers,
            });
        }
        Ok(move || {
            self.consumers.insert(consumer.to_owned(), cursor);
        })
    }

    /// Removes a consumer that disconnected.
    ///
    /// Its acknowledgement is dropped and items it alone held are evicted once
    /// the remaining consumers have acknowledged them. When it was the last
    /// consumer, nothing is evicted: no consumer is left to need the items, but
    /// a later consumer may still replay them until the retention bound.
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
    /// Returns [`DeliveryError::SequenceExhausted`] when the stream already
    /// reached [`u64::MAX`] and no sequence is left, and
    /// [`DeliveryError::NonContiguous`] for a skipped or repeated sequence.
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

    /// Returns items after a consumer's cursor, in order.
    ///
    /// A cursor equal to the newest sequence returns an empty vector: the
    /// client is fully caught up, including at [`u64::MAX`].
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
        self.validate_cursor(last_seen)?;
        Ok(self
            .items
            .iter()
            .filter(|(sequence, _)| *sequence > last_seen)
            .cloned()
            .collect())
    }

    /// Returns at most a bounded batch of items after a cursor.
    ///
    /// The batch stops at the first bound it would exceed: `max_items` items,
    /// or `max_bytes` total bytes as measured by `size`. Bounds are enforced
    /// while iterating, so no unbounded collection of the window is built. A
    /// single item larger than `max_bytes` is reported as
    /// [`DeliveryError::ItemTooLarge`] instead of being silently skipped.
    ///
    /// The returned cursor is the last sequence of the batch, or `last_seen`
    /// when the batch is empty; [`ReplayBatch::has_more`] tells whether the
    /// window holds more after it.
    ///
    /// # Errors
    ///
    /// Returns the same outcomes as [`Self::replay_after`], plus
    /// [`DeliveryError::InvalidLimit`] for a zero bound and
    /// [`DeliveryError::ItemTooLarge`] for an item beyond the byte budget.
    pub fn replay_batch_after<S>(
        &self,
        last_seen: u64,
        max_items: usize,
        max_bytes: usize,
        size: S,
    ) -> Result<ReplayBatch<T>, DeliveryError>
    where
        T: Clone,
        S: Fn(&T) -> usize,
    {
        self.validate_cursor(last_seen)?;
        self.collect_batch(last_seen, max_items, max_bytes, &size)
    }

    /// Returns at most a bounded batch of items after a registered consumer's
    /// acknowledged position.
    ///
    /// # Errors
    ///
    /// Returns the same outcomes as [`Self::replay_batch_after`], and
    /// [`DeliveryError::NonContiguous`] when the consumer is unknown.
    pub fn replay_batch_for<S>(
        &self,
        consumer: &str,
        last_seen: u64,
        max_items: usize,
        max_bytes: usize,
        size: S,
    ) -> Result<ReplayBatch<T>, DeliveryError>
    where
        T: Clone,
        S: Fn(&T) -> usize,
    {
        self.require_consumer(consumer, last_seen)?;
        self.replay_batch_after(last_seen, max_items, max_bytes, size)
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
        self.require_consumer(consumer, last_seen)?;
        self.replay_after(last_seen)
    }

    /// Validates a replay cursor against the retained window and the stream.
    pub fn validate_cursor(&self, last_seen: u64) -> Result<(), DeliveryError> {
        if last_seen > self.newest {
            return Err(DeliveryError::CursorInFuture {
                requested: last_seen,
                newest: self.newest,
            });
        }
        // A client already at the newest event has nothing to resume, whether
        // or not the window still retains anything.
        if last_seen == self.newest {
            return Ok(());
        }
        match self.items.front() {
            // The window retains nothing: only the newest cursor is resumable.
            None => Err(DeliveryError::ReplayTruncated {
                requested: last_seen.checked_add(1).unwrap_or(last_seen),
                first: self.newest,
            }),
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
                Ok(())
            }
        }
    }

    /// Builds one bounded batch without collecting the rest of the window.
    fn collect_batch<S>(
        &self,
        last_seen: u64,
        max_items: usize,
        max_bytes: usize,
        size: &S,
    ) -> Result<ReplayBatch<T>, DeliveryError>
    where
        T: Clone,
        S: Fn(&T) -> usize,
    {
        if max_items == 0 || max_bytes == 0 {
            return Err(DeliveryError::InvalidLimit);
        }
        let mut items = Vec::new();
        let mut bytes = 0usize;
        let mut cursor = last_seen;
        let mut has_more = false;
        for (sequence, item) in self
            .items
            .iter()
            .filter(|(sequence, _)| *sequence > last_seen)
        {
            if items.len() >= max_items {
                has_more = true;
                break;
            }
            let item_bytes = size(item);
            if item_bytes > max_bytes {
                return Err(DeliveryError::ItemTooLarge {
                    sequence: *sequence,
                    bytes: item_bytes,
                    limit: max_bytes,
                });
            }
            // A sum that overflows `usize` necessarily exceeds `max_bytes`, so
            // an overflow ends the batch exactly like exceeding the budget.
            let Some(total) = bytes.checked_add(item_bytes) else {
                has_more = true;
                break;
            };
            if total > max_bytes {
                has_more = true;
                break;
            }
            bytes = total;
            cursor = *sequence;
            items.push((*sequence, item.clone()));
        }
        Ok(ReplayBatch {
            items,
            cursor,
            has_more,
        })
    }

    /// Returns the acknowledged position of a consumer, or a typed error.
    fn require_consumer(&self, consumer: &str, sequence: u64) -> Result<(), DeliveryError> {
        if self.consumers.contains_key(consumer) {
            Ok(())
        } else {
            Err(DeliveryError::NonContiguous {
                sequence,
                expected: sequence,
            })
        }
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
            self.evict_front();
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

    /// Returns the bound on tracked consumers.
    pub fn consumer_limit(&self) -> usize {
        self.max_consumers
    }
}

/// One bounded replay batch and where it ended.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReplayBatch<T> {
    items: Vec<(u64, T)>,
    cursor: u64,
    has_more: bool,
}

impl<T> ReplayBatch<T> {
    /// Returns the replayed items, in sequence order.
    pub fn items(&self) -> &[(u64, T)] {
        &self.items
    }

    /// Takes ownership of the replayed items.
    pub fn into_items(self) -> Vec<(u64, T)> {
        self.items
    }

    /// Returns the cursor to resume from: the last replayed sequence, or the
    /// requested cursor when nothing was replayed.
    pub fn cursor(&self) -> u64 {
        self.cursor
    }

    /// Returns whether the window holds items after [`Self::cursor`].
    pub fn has_more(&self) -> bool {
        self.has_more
    }

    /// Returns the number of replayed items.
    pub fn len(&self) -> usize {
        self.items.len()
    }

    /// Returns whether the batch is empty.
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }
}
