//! Registry transitions under exclusive admission ownership.
use super::*;
impl<V> IdempotencyRegistry<V> {
    /// Creates a registry with a positive retention capacity.
    ///
    /// # Errors
    ///
    /// Returns [`DeliveryError::InvalidCapacity`] for zero capacity.
    pub fn new(capacity: usize) -> Result<Self, DeliveryError> {
        if capacity == 0 {
            return Err(DeliveryError::InvalidCapacity);
        }
        Ok(Self {
            capacity,
            entries: HashMap::new(),
            evictable: Some(VecDeque::new()),
            generation: 0,
        })
    }

    /// Creates a bounded registry where the retention owner alone can
    /// expire settled receipts. At capacity it refuses new work; existing
    /// duplicates, incomplete and uncertain effects retain their identity.
    pub fn retaining(capacity: usize) -> Result<Self, DeliveryError> {
        let mut registry = Self::new(capacity)?;
        registry.evictable = None;
        Ok(registry)
    }

    /// Attempts to admit an operation.
    ///
    /// # Errors
    ///
    /// Returns [`DeliveryError::AdmissionSaturated`] when the registry is at
    /// capacity and every retained operation is still unsettled, and
    /// [`DeliveryError::GenerationExhausted`] when the admission generation
    /// counter is exhausted. Neither case inserts an entry.
    pub fn admit(
        &mut self,
        key: &OperationKey,
        fingerprint: &Fingerprint,
    ) -> Result<Admission<'_, V>, DeliveryError> {
        if self.entries.contains_key(key) {
            return self.lookup(key, fingerprint);
        }
        let generation = self
            .generation
            .checked_add(1)
            .ok_or(DeliveryError::GenerationExhausted)?;
        self.reserve_slot()?;
        self.generation = generation;
        let reservation = ReservationState::new();
        self.entries.insert(
            key.clone(),
            Entry {
                fingerprint: fingerprint.clone(),
                generation,
                reservation: Arc::clone(&reservation),
                state: EntryState::Reserved,
                recorded_at: 0,
            },
        );
        Ok(Admission::Reserved(Reservation {
            key: key.clone(),
            fingerprint: fingerprint.clone(),
            generation,
            state: reservation,
        }))
    }

    /// Reopens an indeterminate identity for an exact retry whose external
    /// effect is independently idempotent under the same stable key.
    ///
    /// Callers must use this only after the side-effect owner guarantees that
    /// repeating the request with the same key and fingerprint returns the
    /// original result. Ordinary operations must use [`Self::admit`], which
    /// never retries an indeterminate effect.
    ///
    /// # Errors
    ///
    /// Returns [`DeliveryError::GenerationExhausted`] when no new reservation
    /// generation can be allocated.
    pub fn retry_indeterminate(
        &mut self,
        key: &OperationKey,
        fingerprint: &Fingerprint,
    ) -> Result<Admission<'_, V>, DeliveryError> {
        let Some(entry) = self.entries.get(key) else {
            return self.admit(key, fingerprint);
        };
        if entry.fingerprint != *fingerprint {
            return Ok(Admission::Conflict);
        }
        let retryable = matches!(&entry.state, EntryState::Indeterminate)
            || (matches!(&entry.state, EntryState::Reserved) && entry.reservation.is_abandoned());
        if !retryable {
            return self.lookup(key, fingerprint);
        }

        let generation = self
            .generation
            .checked_add(1)
            .ok_or(DeliveryError::GenerationExhausted)?;
        let reservation_state = ReservationState::new();
        let entry = self
            .entries
            .get_mut(key)
            .ok_or(DeliveryError::NonMonotonic {
                sequence: generation,
                last: self.generation,
            })?;
        entry.generation = generation;
        entry.reservation = Arc::clone(&reservation_state);
        entry.state = EntryState::Reserved;
        entry.recorded_at = 0;
        self.generation = generation;
        Ok(Admission::Reserved(Reservation {
            key: key.clone(),
            fingerprint: fingerprint.clone(),
            generation,
            state: reservation_state,
        }))
    }

    /// Inspect a retained identity without reserving a new effect.
    pub fn inspect(
        &self,
        key: &OperationKey,
        fingerprint: &Fingerprint,
    ) -> Result<Option<Admission<'_, V>>, DeliveryError> {
        self.entries
            .contains_key(key)
            .then(|| self.lookup(key, fingerprint))
            .transpose()
    }

    /// Drop an exact reservation which never crossed the effect boundary.
    /// An abandoned or superseded reservation cannot remove a receipt.
    pub fn discard_unstarted(&mut self, reservation: Reservation) {
        if self.entries.get(&reservation.key).is_some_and(|entry| {
            entry.generation == reservation.generation
                && matches!(entry.state, EntryState::Reserved)
                && !reservation.state.is_abandoned()
        }) {
            self.entries.remove(&reservation.key);
        }
    }

    /// Classifies an admission for an already retained operation.
    fn lookup(
        &self,
        key: &OperationKey,
        fingerprint: &Fingerprint,
    ) -> Result<Admission<'_, V>, DeliveryError> {
        let entry = self.entries.get(key).ok_or(DeliveryError::NonMonotonic {
            sequence: self.generation,
            last: self.generation,
        })?;
        if entry.fingerprint != *fingerprint {
            return Ok(Admission::Conflict);
        }
        Ok(match &entry.state {
            EntryState::Completed(outcome) => Admission::Recorded {
                state: AdmissionState::Completed,
                outcome,
            },
            EntryState::Rejected(outcome) => Admission::Recorded {
                state: AdmissionState::Rejected,
                outcome,
            },
            EntryState::Indeterminate => Admission::Indeterminate,
            EntryState::Reserved => {
                if entry.reservation.is_abandoned() {
                    Admission::Indeterminate
                } else {
                    Admission::InFlight
                }
            }
        })
    }

    /// Makes room for one new entry without ever exceeding the capacity.
    fn reserve_slot(&mut self) -> Result<(), DeliveryError> {
        if self.entries.len() < self.capacity {
            return Ok(());
        }
        let evicted = self
            .next_evictable()
            .ok_or(DeliveryError::AdmissionSaturated {
                capacity: self.capacity,
            })?;
        self.entries.remove(&evicted);
        Ok(())
    }

    /// Only count-based retention may discard a terminal receipt here.
    /// An uncertain external outcome is never a terminal receipt.
    fn next_evictable(&mut self) -> Option<OperationKey> {
        let queue = self.evictable.as_mut()?;
        while let Some((key, generation)) = queue.pop_front() {
            if self.entries.get(&key).is_some_and(|e| {
                e.generation == generation
                    && matches!(e.state, EntryState::Completed(_) | EntryState::Rejected(_))
            }) {
                return Some(key);
            }
        }
        None
    }

    /// Records the settled outcome of a reservation.
    ///
    /// The outcome of an operation is recorded exactly once: a second token
    /// of the same operation, a token of an evicted or superseded entry, and
    /// a token whose operation was abandoned are all rejected.
    ///
    /// # Errors
    ///
    /// Returns [`DeliveryError::NonMonotonic`] when the reservation is stale:
    /// already settled, abandoned, evicted, or superseded by a newer
    /// admission.
    pub fn settle(
        &mut self,
        reservation: &Reservation,
        outcome: V,
        accepted: bool,
        recorded_at: i64,
    ) -> Result<(), DeliveryError> {
        let entry = self
            .entries
            .get_mut(&reservation.key)
            .ok_or(DeliveryError::NonMonotonic {
                sequence: reservation.generation,
                last: self.generation,
            })?;
        if entry.generation != reservation.generation
            || !matches!(entry.state, EntryState::Reserved)
            || reservation.state.is_abandoned()
        {
            return Err(DeliveryError::NonMonotonic {
                sequence: reservation.generation,
                last: entry.generation,
            });
        }
        entry.state = if accepted {
            EntryState::Completed(outcome)
        } else {
            EntryState::Rejected(outcome)
        };
        entry.recorded_at = recorded_at;
        if let Some(queue) = &mut self.evictable {
            queue.push_back((reservation.key.clone(), reservation.generation));
        }
        Ok(())
    }

    /// Marks an unresolved effect indeterminate. Neither age nor pressure can
    /// silently grant permission to execute it again.
    pub fn abandon(&mut self, reservation: Reservation) {
        if !reservation.state.abandon() {
            return;
        }
        if let Some(entry) = self.entries.get_mut(&reservation.key) {
            if entry.generation == reservation.generation
                && matches!(entry.state, EntryState::Reserved)
            {
                entry.state = EntryState::Indeterminate;
            }
        }
    }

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
