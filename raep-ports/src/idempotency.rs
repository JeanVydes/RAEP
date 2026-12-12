#![warn(missing_docs)]

//! Durable storage for canonical operation admission and settlement.

use crate::{AdapterError, BoxFuture};
use raep_core::{Fingerprint, OperationKey};
use serde_json::Value;

/// The result of consulting durable admission for an operation.
#[derive(Clone, Debug, PartialEq)]
pub enum DurableAdmission {
    /// No prior record existed and this caller reserved execution.
    Reserved,
    /// The operation is already executing.
    InFlight,
    /// A terminal outcome is available for replay.
    Replayed {
        /// The original successful or rejected outcome.
        outcome: Value,
    },
    /// The operation may have taken effect, but no terminal result is known.
    Indeterminate,
    /// The operation identity was reused with a different fingerprint.
    Conflict,
}

/// Durable persistence for operation identity, admission and outcome.
///
/// Mutations are fenced by the same resource ownership token used for the
/// session journal. A restarted owner must call `recover` before serving the
/// session; that transition converts unfinished operations to indeterminate
/// so they are never executed a second time without reconciliation.
pub trait IdempotencyStore {
    /// Adapter-specific failure.
    type Error: AdapterError;

    /// Atomically reserves or classifies an operation.
    fn reserve<'a>(
        &'a mut self,
        key: &'a OperationKey,
        fingerprint: &'a Fingerprint,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<DurableAdmission, Self::Error>>;

    /// Records the original terminal outcome exactly once.
    fn settle<'a>(
        &'a mut self,
        key: &'a OperationKey,
        fingerprint: &'a Fingerprint,
        outcome: &'a Value,
        accepted: bool,
        recorded_at_millis: i64,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<(), Self::Error>>;

    /// Marks an operation indeterminate after the runtime reports an unknown
    /// result while the server is still alive.
    fn mark_indeterminate<'a>(
        &'a mut self,
        key: &'a OperationKey,
        fingerprint: &'a Fingerprint,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<(), Self::Error>>;

    /// Recovers a bounded operation set for a newly fenced session owner.
    ///
    /// Any unfinished entry is made indeterminate in the same transaction.
    fn recover<'a>(
        &'a mut self,
        resource: &'a str,
        max_items: usize,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<usize, Self::Error>>;

    /// Removes durable operation outcomes for a retired resource.
    fn remove<'a>(
        &'a mut self,
        resource: &'a str,
        fencing_token: u64,
    ) -> BoxFuture<'a, Result<(), Self::Error>>;
}
