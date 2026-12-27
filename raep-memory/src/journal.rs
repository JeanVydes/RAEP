#![warn(missing_docs)]

//! Volatile reference implementation of the complete durable-session port.

use raep_core::{Fingerprint, OperationKey};
use raep_ports::{
    BoxFuture, CloseSettlement, DurableAdmission, DurableSessionJournal, DurableStorageError,
    InteractionLedger, JournalEntry, JournalRecovery, ObservationCursor, OperationIntent,
    OperationReservation, OwnershipLease, PendingExecution, PendingObservationAck,
    PendingSubmission,
};
use raep_types::{
    Domain, ExecutionId, InteractionId, InvocationOutcome, OperationContractId, Response,
    SessionId, StreamId,
};
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::Mutex;

/// Whether a journal store survives process restart.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Durability {
    /// State is volatile and lost when its process exits.
    Volatile,
    /// State is persisted locally with write-ahead logging and checkpoints.
    Persistent,
}

pub(crate) struct OperationRecord<D: Domain> {
    pub(crate) session: SessionId,
    pub(crate) contract: Option<OperationContractId>,
    pub(crate) close: Option<(u64, i64)>,
    pub(crate) interaction: Option<InteractionId>,
    pub(crate) fingerprint: Fingerprint,
    pub(crate) state: OperationState<D>,
    pub(crate) recorded_at_millis: Option<i64>,
}

impl<D: Domain> Clone for OperationRecord<D> {
    fn clone(&self) -> Self {
        Self {
            session: self.session.clone(),
            contract: self.contract.clone(),
            close: self.close,
            interaction: self.interaction.clone(),
            fingerprint: self.fingerprint.clone(),
            state: self.state.clone(),
            recorded_at_millis: self.recorded_at_millis,
        }
    }
}

pub(crate) enum OperationState<D: Domain> {
    InFlight,
    Indeterminate,
    Terminal(Box<Response<D>>),
}

impl<D: Domain> Clone for OperationState<D> {
    fn clone(&self) -> Self {
        match self {
            Self::InFlight => Self::InFlight,
            Self::Indeterminate => Self::Indeterminate,
            Self::Terminal(response) => Self::Terminal(response.clone()),
        }
    }
}

pub(crate) struct State<D: Domain> {
    pub(crate) interactions: BTreeMap<String, InteractionLedger<D>>,
    pub(crate) entries: BTreeMap<String, Vec<JournalEntry<D>>>,
    pub(crate) high_water: BTreeMap<String, u64>,
    pub(crate) streams: BTreeMap<String, StreamId>,
    pub(crate) pending_executions: BTreeMap<String, BTreeMap<ExecutionId, PendingExecution<D>>>,
    pub(crate) pending_acks: BTreeMap<String, BTreeMap<ExecutionId, ObservationCursor>>,
    pub(crate) pending_submissions: BTreeMap<OperationKey<D::Resource>, PendingSubmission<D>>,
    pub(crate) operations: BTreeMap<OperationKey<D::Resource>, OperationRecord<D>>,
    pub(crate) leases: BTreeMap<String, raep_ports::OwnershipLease>,
    pub(crate) next_fence: u64,
}

impl<D: Domain> Clone for State<D> {
    fn clone(&self) -> Self {
        Self {
            interactions: self.interactions.clone(),
            entries: self.entries.clone(),
            high_water: self.high_water.clone(),
            streams: self.streams.clone(),
            pending_executions: self.pending_executions.clone(),
            pending_acks: self.pending_acks.clone(),
            pending_submissions: self.pending_submissions.clone(),
            operations: self.operations.clone(),
            leases: self.leases.clone(),
            next_fence: self.next_fence,
        }
    }
}

impl<D: Domain> Default for State<D> {
    fn default() -> Self {
        Self {
            interactions: BTreeMap::new(),
            entries: BTreeMap::new(),
            high_water: BTreeMap::new(),
            streams: BTreeMap::new(),
            pending_executions: BTreeMap::new(),
            pending_acks: BTreeMap::new(),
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
pub(crate) use ownership::ensure_fence;
mod recovery;
mod reservation;
mod transaction;
pub(crate) use transaction::{
    append_validated, apply_observation, check_append, clear_ack_state, list_pending_acks,
    project_interactions, settle, validate_record,
};
