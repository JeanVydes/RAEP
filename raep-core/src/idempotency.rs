#![warn(missing_docs)]

//! Idempotent admission: one authoritative lifecycle per operation identity.
//!
//! The registry owns the retained outcomes; a [`Reservation`]
//! is the caller's token into the same lifecycle, and its [`Drop`] is the only
//! transition that runs without a registry reference.

use crate::DeliveryError;
use raep_types::{InvocationId, Principal, ResourceRef};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};
use std::hash::Hash;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

/// The identity of one admitted operation.
///
/// It binds the authenticated principal, the resource the operation acts on
/// and the caller-supplied operation identifier. Two principals can never
/// share an entry, and the same identifier on another resource is a different
/// operation.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OperationKey<R> {
    principal: Principal,
    resource: ResourceRef<R>,
    invocation: InvocationId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    lifetime: Option<AdmissionLifetime>,
}
impl<R> OperationKey<R> {
    /// Binds an invocation to an authenticated principal and authorized resource.
    pub fn new(principal: Principal, resource: ResourceRef<R>, invocation: InvocationId) -> Self {
        Self {
            principal,
            resource,
            invocation,
            lifetime: None,
        }
    }
    /// Qualifies a key by its verified original lifetime. A namespace is not authority.
    #[must_use]
    pub fn in_lifetime(mut self, lifetime: AdmissionLifetime) -> Self {
        self.lifetime = Some(lifetime);
        self
    }

    /// Original admission namespace; absent for ordinary operations.
    pub fn lifetime(&self) -> Option<&AdmissionLifetime> {
        self.lifetime.as_ref()
    }

    /// Structural subject and tenant; never flattened to delimited text.
    pub fn principal(&self) -> &Principal {
        &self.principal
    }
    /// Resource on which the invocation acts.
    pub fn resource(&self) -> &ResourceRef<R> {
        &self.resource
    }
    /// Stable invocation reused across request retries.
    pub fn invocation(&self) -> &InvocationId {
        &self.invocation
    }
}

/// Fixed-width digest of canonical protocol semantics, not a transport identifier.
#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Fingerprint([u8; 32]);
impl Fingerprint {
    /// Preserves a canonical SHA-256 digest without text recoding.
    pub const fn new(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }
    /// Exact digest bytes for durable storage.
    pub const fn as_bytes(&self) -> &[u8; 32] {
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
    /// The reservation was abandoned and effects may have occurred. Ordinary
    /// admission does not reopen it. See [`IdempotencyRegistry::retry_indeterminate`]
    /// for the effect owner's required idempotency guarantee.
    Indeterminate,
    /// The operation was admitted but no outcome was recorded, for example an
    /// entry restored from durable storage without one. In-memory
    /// abandonment is [`Self::Indeterminate`].
    Unknown,
}

/// The outcome of an admission attempt.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Admission<'a, V, R: Clone + Eq> {
    /// A fresh reservation was granted, either on first admission or on
    /// explicit re-admission. The caller owns execution and must settle it.
    Reserved(Reservation<R>),
    /// The same key is running with the same request: wait, do not execute.
    InFlight,
    /// The same key already settled with the same request.
    Recorded {
        /// Settled state.
        state: AdmissionState,
        /// Replayable outcome.
        outcome: &'a V,
    },
    /// The earlier operation may have taken effect. This result authorizes
    /// neither execution nor a claim of settlement. Reconcile with the
    /// effect owner before considering [`IdempotencyRegistry::retry_indeterminate`].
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
/// Dropping the last token of an unsettled reservation leaves its outcome
/// indeterminate. A dropped request future does not prove that effects did
/// not occur, so ordinary [`IdempotencyRegistry::admit`] cannot reopen it.
///
/// Cloning a reservation clones the token, not the authority: all tokens of
/// one operation share its state, exactly one settlement is recorded, and the
/// operation is abandoned only when the last token is dropped. Equality is
/// identity equality: two tokens of the same operation are equal.
#[derive(Debug)]
pub struct Reservation<R> {
    key: OperationKey<R>,
    fingerprint: Fingerprint,
    generation: u64,
    state: Arc<ReservationState>,
}

impl<R> Reservation<R> {
    /// Returns the operation identity.
    pub fn key(&self) -> &OperationKey<R> {
        &self.key
    }
}

impl<R: Clone> Clone for Reservation<R> {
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

impl<R> Drop for Reservation<R> {
    fn drop(&mut self) {
        if self.state.tokens.fetch_sub(1, Ordering::AcqRel) == 1 {
            // If still unsettled, the last token leaves the outcome
            // indeterminate rather than allowing automatic re-execution.
            self.state.abandon();
        }
    }
}

impl<R: Clone + Eq + PartialEq> PartialEq for Reservation<R> {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key
            && self.fingerprint == other.fingerprint
            && self.generation == other.generation
    }
}

impl<R: Clone + Eq> Eq for Reservation<R> {}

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

/// A bounded registry of admitted operations with request identity binding.
///
/// `R` is the domain resource representation of the operation identity.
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
/// use raep_types::{Principal,ResourceRef,SessionId,InvocationId,SubjectId};
/// let principal = Principal {subject: SubjectId::new("alice").unwrap(),tenant:None};
/// let session = ResourceRef::<()>::Session(SessionId::new("s1").unwrap());
/// let key = OperationKey::new(principal,session,InvocationId::new("op-1").unwrap());
/// let fingerprint = Fingerprint::new([9;32]);
/// let mut registry = IdempotencyRegistry::<u32, ()>::new(8).unwrap();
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
pub struct IdempotencyRegistry<V, R> {
    capacity: usize,
    entries: HashMap<OperationKey<R>, Entry<V>>,
    /// Terminal entries in the order their outcome became terminal, tagged
    /// with the admission generation they belong to. Eviction is FIFO over
    /// settled outcomes; the tag makes a stale entry recognizable.
    evictable: Option<VecDeque<(OperationKey<R>, u64)>>,
    generation: u64,
}

mod lifetime;
pub use lifetime::AdmissionLifetime;
mod registry;
mod retention;
