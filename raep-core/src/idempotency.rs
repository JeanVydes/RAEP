#![warn(missing_docs)]

use crate::DeliveryError;
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::hash::Hash;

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
    /// The operation was admitted but its outcome was never recorded.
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
    /// The same key was reused with different semantic content.
    Conflict,
}

/// Permission to settle one reserved operation.
///
/// A reservation that is dropped without [`IdempotencyRegistry::settle`]
/// records an unknown outcome: a dropped request future does not prove that
/// its effects did not occur, so a retry never executes it again.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Reservation {
    key: OperationKey,
    fingerprint: Fingerprint,
    generation: u64,
    settled: bool,
}

impl Reservation {
    /// Returns the operation identity.
    pub fn key(&self) -> &OperationKey {
        &self.key
    }
}

#[derive(Clone, Debug)]
struct Entry<V> {
    fingerprint: Fingerprint,
    generation: u64,
    state: Option<(AdmissionState, V)>,
    recorded_at: i64,
}

/// A bounded registry of admitted operations with request identity binding.
///
/// It is the protocol-level mechanism behind idempotent commands: concurrent
/// exact duplicates are admitted once, conflicting reuse is rejected, and a
/// settled outcome is replayable until its retention ends. It is not a cache
/// of arbitrary values and it never replaces an outcome silently.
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
    order: VecDeque<OperationKey>,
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
            order: VecDeque::new(),
            generation: 0,
        })
    }

    /// Attempts to admit an operation.
    ///
    /// # Errors
    ///
    /// Never fails in this implementation, but the signature is fallible so a
    /// backend can report storage exhaustion without changing the contract.
    pub fn admit(
        &mut self,
        key: &OperationKey,
        fingerprint: &Fingerprint,
    ) -> Result<Admission<'_, V>, DeliveryError> {
        if let Some(entry) = self.entries.get(key) {
            if entry.fingerprint != *fingerprint {
                return Ok(Admission::Conflict);
            }
            // Split the lookup so the shared borrow of the outcome does not
            // have to coexist with the mutable borrow below on every
            // supported compiler (NLL acceptance differs across versions).
            let recorded = entry.state.as_ref().map(|(state, _)| *state);
            return Ok(match recorded {
                None => Admission::InFlight,
                Some(state) => {
                    let outcome = self
                        .entries
                        .get(key)
                        .and_then(|entry| entry.state.as_ref())
                        .map(|(_, outcome)| outcome)
                        .ok_or(DeliveryError::NonMonotonic {
                            sequence: self.generation,
                            last: self.generation,
                        })?;
                    Admission::Recorded { state, outcome }
                }
            });
        }
        self.generation = self
            .generation
            .checked_add(1)
            .ok_or(DeliveryError::GenerationExhausted)?;
        let generation = self.generation;
        self.insert(
            key.clone(),
            Entry {
                fingerprint: fingerprint.clone(),
                generation,
                state: None,
                recorded_at: 0,
            },
        );
        Ok(Admission::Reserved(Reservation {
            key: key.clone(),
            fingerprint: fingerprint.clone(),
            generation,
            settled: false,
        }))
    }

    fn insert(&mut self, key: OperationKey, entry: Entry<V>) {
        if self.entries.len() >= self.capacity && !self.entries.contains_key(&key) {
            self.evict_one();
        }
        self.order.retain(|current| current != &key);
        self.order.push_back(key.clone());
        self.entries.insert(key, entry);
    }

    fn evict_one(&mut self) {
        while let Some(oldest) = self.order.pop_front() {
            let removable = self
                .entries
                .get(&oldest)
                .is_some_and(|entry| entry.state.is_some());
            if removable {
                self.entries.remove(&oldest);
                return;
            }
            // In-flight entries keep their slot; they are re-queued behind.
            self.order.push_back(oldest);
            if self.order.iter().all(|key| {
                self.entries
                    .get(key)
                    .is_none_or(|entry| entry.state.is_none())
            }) {
                return;
            }
        }
    }

    /// Records the settled outcome of a reservation.
    ///
    /// # Errors
    ///
    /// Returns [`DeliveryError::NonMonotonic`] when the reservation is stale:
    /// already settled, evicted, or superseded by a newer admission.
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
        if entry.generation != reservation.generation || entry.state.is_some() {
            return Err(DeliveryError::NonMonotonic {
                sequence: reservation.generation,
                last: entry.generation,
            });
        }
        entry.state = Some((
            if accepted {
                AdmissionState::Completed
            } else {
                AdmissionState::Rejected
            },
            outcome,
        ));
        entry.recorded_at = recorded_at;
        Ok(())
    }

    /// Records that a reserved operation's outcome is unknown.
    pub fn abandon(&mut self, reservation: Reservation) {
        if let Some(entry) = self.entries.get_mut(&reservation.key) {
            if entry.generation == reservation.generation && entry.state.is_none() {
                entry.state = None;
            }
        }
    }

    /// Drops settled outcomes recorded before a timestamp.
    pub fn expire(&mut self, before: i64) {
        self.entries
            .retain(|_, entry| entry.state.is_none() || entry.recorded_at >= before);
        self.order.retain(|key| self.entries.contains_key(key));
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
