#![warn(missing_docs)]

//! Volatile reference implementation of the complete durable-session port.

use raep_core::{Fingerprint, OperationKey};
use raep_ports::{
    BoxFuture, CloseSettlement, DurableAdmission, DurableSessionJournal, DurableStorageError,
    InteractionLedger, JournalEntry, JournalRecovery, OperationIntent, OperationReservation,
    OwnershipLease, PendingExecution, PendingSubmission,
};
use raep_types::{
    Domain, ExecutionId, InteractionId, InvocationOutcome, OperationContractId, Response,
    SessionId, StreamId,
};
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::Mutex;

/// Whether a reference store survives process restart.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Durability {
    /// State is volatile and lost when its process exits.
    Volatile,
}

#[derive(Clone, Debug)]
struct OperationRecord<D: Domain> {
    session: SessionId,
    contract: Option<OperationContractId>,
    close: Option<(u64, i64)>,
    interaction: Option<InteractionId>,
    fingerprint: Fingerprint,
    state: OperationState<D>,
    recorded_at_millis: Option<i64>,
}

#[derive(Clone, Debug)]
enum OperationState<D: Domain> {
    InFlight,
    Indeterminate,
    Terminal(Box<Response<D>>),
}

#[derive(Debug)]
struct State<D: Domain> {
    interactions: BTreeMap<String, InteractionLedger<D>>,
    entries: BTreeMap<String, Vec<JournalEntry<D>>>,
    high_water: BTreeMap<String, u64>,
    streams: BTreeMap<String, StreamId>,
    pending_executions: BTreeMap<String, BTreeMap<ExecutionId, PendingExecution<D>>>,
    pending_submissions: BTreeMap<OperationKey<D::Resource>, PendingSubmission<D>>,
    operations: BTreeMap<OperationKey<D::Resource>, OperationRecord<D>>,
    leases: BTreeMap<String, raep_ports::OwnershipLease>,
    next_fence: u64,
}

impl<D: Domain> Default for State<D> {
    fn default() -> Self {
        Self {
            interactions: BTreeMap::new(),
            entries: BTreeMap::new(),
            high_water: BTreeMap::new(),
            streams: BTreeMap::new(),
            pending_executions: BTreeMap::new(),
            pending_submissions: BTreeMap::new(),
            operations: BTreeMap::new(),
            leases: BTreeMap::new(),
            next_fence: 0,
        }
    }
}

/// In-memory reference implementation of [`DurableSessionJournal`].
///
/// It is deliberately volatile and intended for tests and local development.
/// Its small internal critical sections demonstrate the contract; production
/// hosts choose their own storage and concurrency strategy.
pub struct MemoryJournal<D: Domain> {
    state: Mutex<State<D>>,
    max_entries: NonZeroUsize,
    max_operations: NonZeroUsize,
}

impl<D: Domain> std::fmt::Debug for MemoryJournal<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("MemoryJournal")
            .field("max_entries", &self.max_entries)
            .field("max_operations", &self.max_operations)
            .finish_non_exhaustive()
    }
}

impl<D: Domain> MemoryJournal<D> {
    /// Declares the reference implementation's durability.
    pub const DURABILITY: Durability = Durability::Volatile;

    /// Creates a bounded reference journal.
    pub fn with_capacity(max_entries: NonZeroUsize) -> Self {
        Self::with_limits(max_entries, max_entries)
    }

    /// Creates a bounded reference journal with separate event and operation limits.
    pub fn with_limits(max_entries: NonZeroUsize, max_operations: NonZeroUsize) -> Self {
        Self {
            state: Mutex::new(State::default()),
            max_entries,
            max_operations,
        }
    }

    /// Returns retained events for one session.
    pub fn entries(&self, session: &str) -> Vec<JournalEntry<D>> {
        self.lock()
            .entries
            .get(session)
            .cloned()
            .unwrap_or_default()
    }
}

mod close;
mod contract;
mod ownership;
use ownership::ensure_fence;
mod recovery;
mod reservation;
mod transaction;
use transaction::{
    append_validated, apply_observation, check_append, project_interactions, settle,
    validate_record,
};
