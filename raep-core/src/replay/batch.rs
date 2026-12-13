//! Cursor validation and bounded, read-only replay.
use super::{DeliveryError, ReplayWindow};
impl<T> ReplayWindow<T> {
    /// Returns items after a consumer's cursor, in order.
    ///
    /// A cursor equal to the newest sequence returns an empty vector: the
    /// client is fully caught up, including at [`u64::MAX`].
    ///
    /// # Errors
    ///
    /// - [`DeliveryError::ReplayTruncated`] when the cursor is older than the
    ///   retained window: a contiguous suffix is no longer available.
    /// - [`DeliveryError::CursorInFuture`] when the cursor is ahead of the
    ///   stream high-water mark.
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

    /// Returns a bounded batch after `last_seen` for a registered consumer.
    ///
    /// Registration is required, but the stored acknowledgement neither
    /// selects the starting cursor nor advances when reading a batch.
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

    /// Returns items after `last_seen` for a registered consumer.
    ///
    /// This does not advance the acknowledgement. To resume at the stored
    /// position, pass the cursor from [`Self::consumer_position`].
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
