#![warn(missing_docs)]

//! Idempotent admission: one authoritative lifecycle per operation identity.
//!
//! The module is deliberately cohesive rather than split by line count: the
//! registry, the admission vocabulary and the reservation lifecycle are one
//! state machine. The registry owns the retained outcomes; a [`Reservation`]
//! is the caller's token into the same lifecycle, and its [`Drop`] is the only
//! transition that runs without a registry reference.

use crate::DeliveryError;
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::hash::Hash;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

/// The identity of one admitted operation.
///
/// It binds the authenticated principal, the resource the operation acts on
/// and the caller-supplied operation identifier. Two principals can never
/// share an entry, and the same identifier on another resource is a different
/// operation.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct OperationKey {
    principal: String,
    resource: String,
    operation: String,
}

impl OperationKey {
    /// Creates a bounded operation identity.
    ///
    /// # Errors
    ///
    /// Returns [`DeliveryError::InvalidCapacity`] when a component is empty
    /// or longer than 128 characters.
    pub fn new(
        principal: impl Into<String>,
        resource: impl Into<String>,
        operation: impl Into<String>,
    ) -> Result<Self, DeliveryError> {
        let bounded = |value: String| (1..=128).contains(&value.chars().count());
        let principal = principal.into();
        let resource = resource.into();
        let operation = operation.into();
        if !bounded(principal.clone()) || !bounded(resource.clone()) || !bounded(operation.clone())
        {
            return Err(DeliveryError::InvalidCapacity);
        }
        Ok(Self {
            principal,
            resource,
            operation,
        })
    }

    /// Returns the authenticated principal.
    pub fn principal(&self) -> &str {
        &self.principal
    }

    /// Returns the target resource.
    pub fn resource(&self) -> &str {
        &self.resource
    }

    /// Returns the caller-supplied operation identifier.
    pub fn operation(&self) -> &str {
        &self.operation
    }
}

impl fmt::Display for OperationKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{}/{}#{}",
            self.principal, self.resource, self.operation
        )
    }
}

/// A bounded canonical fingerprint of a request's semantic content.
///
/// The fingerprint is computed by the layer that owns the request's canonical
/// form. RAEP defines its *scope*: everything that changes the effect of the
/// operation, and nothing that legitimately varies on retry (transport
/// timestamp, envelope id, extension metadata that no operation reads).
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct Fingerprint(String);

impl Fingerprint {
    /// Largest accepted fingerprint, in characters.
    pub const MAX_LEN: usize = 128;

    /// Validates a caller-computed fingerprint.
    ///
    /// # Errors
    ///
    /// Returns [`DeliveryError::InvalidCapacity`] when it is empty, too long,
    /// or contains a character outside `[A-Za-z0-9._:-]`.
    pub fn new(value: impl Into<String>) -> Result<Self, DeliveryError> {
        let value = value.into();
        if value.is_empty()
            || value.chars().count() > Self::MAX_LEN
            || !value
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | ':' | '-'))
        {
            return Err(DeliveryError::InvalidCapacity);
        }
        Ok(Self(value))
    }

    /// Returns the fingerprint text.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// What an admission lookup found.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AdmissionState {
    /// The operation is executing now, under this key.
    InFlight,
    /// The operation settled successfully; the outcome is replayable.
    Completed,
    /// The operation settled with a rejection; the outcome is replayable.
    Rejected,
    /// The operation was admitted but its outcome is indeterminate: its
    /// reservation was abandoned or dropped, so its effects may or may not
    /// have happened. It is never executed again under the same identity.
    Indeterminate,
    /// The operation was admitted but no outcome was recorded, for example an
    /// entry restored from durable storage without one. In-memory
    /// abandonment is [`Self::Indeterminate`].
    Unknown,
}

/// The outcome of an admission attempt.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Admission<'a, V> {
    /// No entry existed: the caller owns execution and must settle the
    /// returned reservation.
    Reserved(Reservation),
    /// The same key is running with the same request: wait, do not execute.
    InFlight,
    /// The same key already settled with the same request.
    Recorded {
        /// Settled state.
        state: AdmissionState,
        /// Replayable outcome.
        outcome: &'a V,
    },
    /// The same key was admitted earlier and its outcome is indeterminate:
    /// the reservation was abandoned or dropped. The caller must not execute
    /// it again, and must not report a settled outcome for it.
    Indeterminate,
    /// The same key was reused with different semantic content.
    Conflict,
}

/// Shared state of the reservation tokens of one admitted operation.
///
/// Every token of an operation holds the same state, and the registry entry
/// holds it too, so a transition made by one token is visible to all of them.
/// `tokens` counts the live reservation tokens: the operation is abandoned
/// only when the last token is dropped without a settlement.
///
/// Settlement exclusivity does not rely on this state alone: a settlement is
/// recorded on the registry entry, which is only reachable through `&mut`
/// access to the registry, so the entry's terminal state rejects a second
/// settlement from any token.
#[derive(Debug)]
struct ReservationState {
    abandoned: AtomicBool,
    tokens: AtomicUsize,
}

impl ReservationState {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            abandoned: AtomicBool::new(false),
            tokens: AtomicUsize::new(1),
        })
    }

    /// Marks the operation abandoned unless it already was.
    ///
    /// Returns whether this call made the transition.
    fn abandon(&self) -> bool {
        !self.abandoned.swap(true, Ordering::AcqRel)
    }

    /// Returns whether the operation was abandoned.
    fn is_abandoned(&self) -> bool {
        self.abandoned.load(Ordering::Acquire)
    }
}

/// Permission to settle one reserved operation.
///
/// A reservation that is dropped without [`IdempotencyRegistry::settle`]
/// records an indeterminate outcome: a dropped request future does not prove
/// that its effects did not occur, so a retry never executes it again.
///
/// Cloning a reservation clones the token, not the authority: all tokens of
/// one operation share its state, exactly one settlement is recorded, and the
/// operation is abandoned only when the last token is dropped. Equality is
/// identity equality: two tokens of the same operation are equal.
#[derive(Debug)]
pub struct Reservation {
    key: OperationKey,
    fingerprint: Fingerprint,
    generation: u64,
    state: Arc<ReservationState>,
}

impl Reservation {
    /// Returns the operation identity.
    pub fn key(&self) -> &OperationKey {
        &self.key
    }
}

impl Clone for Reservation {
    fn clone(&self) -> Self {
        self.state.tokens.fetch_add(1, Ordering::Relaxed);
        Self {
            key: self.key.clone(),
            fingerprint: self.fingerprint.clone(),
            generation: self.generation,
            state: Arc::clone(&self.state),
        }
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if self.state.tokens.fetch_sub(1, Ordering::AcqRel) == 1 {
            // The last token is gone without a settlement: the outcome is
            // indeterminate, never a fresh execution on retry.
            self.state.abandon();
        }
    }
}

impl PartialEq for Reservation {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key
            && self.fingerprint == other.fingerprint
            && self.generation == other.generation
    }
}

impl Eq for Reservation {}

/// The recorded state of one retained operation.
#[derive(Clone, Debug)]
enum EntryState<V> {
    /// Admitted, not settled.
    Reserved,
    /// Settled successfully.
    Completed(V),
    /// Settled with a rejection.
    Rejected(V),
    /// Abandoned: the outcome is indeterminate.
    Indeterminate,
}

#[derive(Clone, Debug)]
struct Entry<V> {
    fingerprint: Fingerprint,
    generation: u64,
    reservation: Arc<ReservationState>,
    state: EntryState<V>,
    recorded_at: i64,
}

impl<V> Entry<V> {
    /// Returns whether the entry can be evicted without losing a running
    /// operation.
    fn is_terminal(&self) -> bool {
        !matches!(self.state, EntryState::Reserved) || self.reservation.is_abandoned()
    }
}

/// A bounded registry of admitted operations with request identity binding.
///
/// It is the protocol-level mechanism behind idempotent commands: concurrent
/// exact duplicates are admitted once, conflicting reuse is rejected, and a
/// settled outcome is replayable until its retention ends. It is not a cache
/// of arbitrary values and it never replaces an outcome silently.
///
/// The registry never retains more than its capacity: admission of a new
/// operation first evicts the oldest terminal outcome, and when every retained
/// operation is still unsettled it fails with
/// [`DeliveryError::AdmissionSaturated`] instead of exceeding the bound.
///
/// ```
/// use raep_core::{Admission, Fingerprint, IdempotencyRegistry, OperationKey};
///
/// let key = OperationKey::new("user:1", "session:7", "op-1").unwrap();
/// let fingerprint = Fingerprint::new("turn-9").unwrap();
/// let mut registry = IdempotencyRegistry::<u32>::new(8).unwrap();
/// let Admission::Reserved(reservation) = registry.admit(&key, &fingerprint).unwrap() else {
///     panic!("first admission is a reservation");
/// };
/// registry.settle(&reservation, 42, true, 0).unwrap();
/// let Admission::Recorded { outcome, .. } = registry.admit(&key, &fingerprint).unwrap() else {
///     panic!("the settled outcome is replayed");
/// };
/// assert_eq!(*outcome, 42);
/// ```
#[derive(Clone, Debug)]
pub struct IdempotencyRegistry<V> {
    capacity: usize,
    entries: HashMap<OperationKey, Entry<V>>,
    /// Terminal entries in the order their outcome became terminal, tagged
    /// with the admission generation they belong to. Eviction is FIFO over
    /// settled outcomes; the tag makes a stale entry recognizable.
    evictable: VecDeque<(OperationKey, u64)>,
    generation: u64,
}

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
            evictable: VecDeque::new(),
            generation: 0,
        })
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
            .expect("the operation entry was checked above");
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

    /// Returns the oldest terminal entry, if any.
    ///
    /// The queue holds terminal entries in the order their outcome became
    /// terminal, so the common path is amortized constant work. An entry
    /// abandoned by a dropped reservation is terminal without ever being
    /// queued, because [`Drop`] has no registry reference; when the queue is
    /// drained, one linear pass over the retained entries finds the oldest
    /// such entry by admission order. Work per admission is therefore bounded
    /// by the capacity, never quadratic.
    fn next_evictable(&mut self) -> Option<OperationKey> {
        while let Some((key, generation)) = self.evictable.pop_front() {
            let current = self
                .entries
                .get(&key)
                .is_some_and(|entry| entry.generation == generation && entry.is_terminal());
            if current {
                return Some(key);
            }
        }
        self.entries
            .iter()
            .filter(|(_, entry)| entry.is_terminal())
            .min_by_key(|(_, entry)| entry.generation)
            .map(|(key, _)| key.clone())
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
        self.evictable
            .push_back((reservation.key.clone(), reservation.generation));
        Ok(())
    }

    /// Records that a reserved operation's outcome is indeterminate.
    ///
    /// The operation is never executed again under the same identity, and it
    /// becomes evictable like a settled outcome. A stale reservation is
    /// ignored: its entry was already settled, evicted or superseded.
    pub fn abandon(&mut self, reservation: Reservation) {
        if !reservation.state.abandon() {
            return;
        }
        let mut queued = false;
        if let Some(entry) = self.entries.get_mut(&reservation.key) {
            if entry.generation == reservation.generation
                && matches!(entry.state, EntryState::Reserved)
            {
                entry.state = EntryState::Indeterminate;
                queued = true;
            }
        }
        if queued {
            self.evictable
                .push_back((reservation.key.clone(), reservation.generation));
        }
    }

    /// Drops settled outcomes recorded before a timestamp.
    ///
    /// Reserved operations are never dropped, and neither are indeterminate
    /// outcomes: they carry no recorded timestamp and remain until capacity
    /// eviction.
    pub fn expire(&mut self, before: i64) {
        self.entries.retain(|_, entry| match &entry.state {
            EntryState::Completed(_) | EntryState::Rejected(_) => entry.recorded_at >= before,
            EntryState::Reserved | EntryState::Indeterminate => true,
        });
        // Keep the eviction queue bounded by the retained entries: an expired
        // outcome must not leave its queue slot behind forever.
        self.evictable
            .retain(|(key, generation)| match self.entries.get(key) {
                Some(entry) => entry.generation == *generation,
                None => false,
            });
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
