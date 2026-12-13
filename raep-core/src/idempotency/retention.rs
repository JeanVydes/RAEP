//! Settled receipt retention is separate from effect reservation.
use super::*;
impl<V> IdempotencyRegistry<V> {
    /// Drops settled outcomes older than the retention deadline.
    pub fn expire(&mut self, before: i64) {
        self.expire_unless(before, |_, _| false);
    }

    /// Expires old settled receipts except those still bound to pending work.
    /// In-flight and indeterminate identities do not require a caller-supplied
    /// predicate to remain protected.
    pub fn expire_unless(&mut self, before: i64, protected: impl Fn(&OperationKey, &V) -> bool) {
        self.entries.retain(|key, entry| match &entry.state {
            EntryState::Completed(value) | EntryState::Rejected(value) => {
                entry.recorded_at >= before || protected(key, value)
            }
            EntryState::Reserved | EntryState::Indeterminate => true,
        });
        if let Some(queue) = &mut self.evictable {
            queue.retain(|(key, generation)| {
                self.entries
                    .get(key)
                    .is_some_and(|e| e.generation == *generation)
            });
        }
    }

    /// Returns the number of retained entries.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns whether the registry retains nothing.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}
