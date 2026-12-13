//! Registration, acknowledgements and their retention floor.
use super::{DeliveryError, ReplayWindow};
impl<T> ReplayWindow<T> {
    /// Registers a consumer at cursor zero without skipping evicted items.
    ///
    /// Like [`Self::register_consumer_at`], this validates the cursor even for
    /// an existing consumer and preserves its position on success.
    ///
    /// # Errors
    ///
    /// Returns [`DeliveryError::ReplayTruncated`] if the stream can no longer
    /// be replayed from zero, or [`DeliveryError::ConsumerLimit`] at capacity
    /// for a new consumer.
    pub fn register_consumer(&mut self, consumer: &str) -> Result<(), DeliveryError> {
        self.register_consumer_at(consumer, 0)
    }

    /// Registers a consumer at an already-established contiguous cursor.
    ///
    /// The cursor must be resumable. Re-registering an existing consumer
    /// validates the supplied cursor but does not change its position.
    ///
    /// # Errors
    ///
    /// Returns [`DeliveryError::CursorInFuture`] beyond the stream high-water
    /// mark, [`DeliveryError::ReplayTruncated`] for a gap in retention, or
    /// [`DeliveryError::ConsumerLimit`] at capacity for a new consumer.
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

    /// Checks registration without reading or moving the consumer's cursor.
    pub(super) fn require_consumer(
        &self,
        consumer: &str,
        sequence: u64,
    ) -> Result<(), DeliveryError> {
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
    /// Progress is monotonic: older values are ignored. This window checks
    /// the stream high-water mark, not whether the item is still retained
    /// or emitted to this consumer. The caller enforces the emission bound.
    ///
    /// # Errors
    ///
    /// Returns [`DeliveryError::CursorInFuture`] above the stream high-water mark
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

    /// Returns the acknowledged position of a consumer.
    pub fn consumer_position(&self, consumer: &str) -> Option<u64> {
        self.consumers.get(consumer).copied()
    }

    /// Returns the bound on tracked consumers.
    pub fn consumer_limit(&self) -> usize {
        self.max_consumers
    }
}
