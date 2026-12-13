#![warn(missing_docs)]

//! One admission path for every operation, whatever its carrier.
//!
//! A decoded frame is validated once here: wire version, envelope shape,
//! resource scope, supported operation and idempotency. HTTP routes,
//! WebSocket handlers, SSE commands and extensions all converge on this
//! pipeline instead of implementing their own checks.
//!
//! Admission is a protocol fact, not a runtime fact: an admitted operation has
//! a receipt, and the runtime may still be about to start it.

use crate::ServerError;
use raep_core::{Admission, Fingerprint, IdempotencyRegistry, OperationKey, Reservation};
use raep_ports::PendingExecution;
use raep_types::{ExecutionId, InvocationOutcome, Request, Response};
use std::collections::BTreeMap;

/// Stable operation identity and semantic digest used unchanged in storage.
#[derive(Clone, Debug, PartialEq)]
pub struct OperationReceipt {
    /// Authenticated identity and validated scope.
    pub key: OperationKey,
    /// Canonical request fingerprint.
    pub fingerprint: Fingerprint,
}

impl OperationReceipt {
    /// Computes the digest after identity and resource authorization, before
    /// either volatile or durable admission.
    pub fn new(request: &Request, key: OperationKey) -> Result<Self, ServerError> {
        let fingerprint = crate::idempotency::request_fingerprint(request, &key)
            .map_err(|_| ServerError::InvalidFrame("invalid operation semantics".into()))?;
        Ok(Self { key, fingerprint })
    }
}

/// What admission decided.
#[derive(Clone, Debug, PartialEq)]
pub enum Decision {
    /// Admit and execute; the caller must settle the reservation.
    Execute(OperationReceipt, Reservation),
    /// A concurrent exact duplicate: do not execute.
    Duplicate,
    /// A settled duplicate: return the recorded outcome.
    Replay {
        /// Receipt of the original operation.
        receipt: OperationReceipt,
        /// Recorded outcome.
        outcome: Box<Response>,
    },
    /// The operation was admitted earlier and its outcome is indeterminate:
    /// its reservation was abandoned or dropped. Never execute it again.
    Indeterminate {
        /// Receipt of the original operation.
        receipt: OperationReceipt,
    },
}

/// The admission pipeline for one server.
#[derive(Debug)]
pub struct AdmissionPipeline {
    registry: IdempotencyRegistry<Response>,
}

impl AdmissionPipeline {
    /// Creates a pipeline with bounded outcome retention.
    ///
    /// # Errors
    ///
    /// Returns [`raep_core::DeliveryError::InvalidCapacity`] for zero
    /// capacity.
    pub fn new(capacity: usize) -> Result<Self, raep_core::DeliveryError> {
        Ok(Self {
            registry: IdempotencyRegistry::retaining(capacity)?,
        })
    }

    /// Admits an operation whose identity and scope have already been verified.
    pub fn admit(&mut self, receipt: OperationReceipt) -> Result<Decision, ServerError> {
        Self::decision(
            receipt.clone(),
            self.registry.admit(&receipt.key, &receipt.fingerprint)?,
        )
    }

    pub(crate) fn inspect(&self, receipt: OperationReceipt) -> Result<Decision, ServerError> {
        let decision = self
            .registry
            .inspect(&receipt.key, &receipt.fingerprint)?
            .ok_or(ServerError::TaskLimit)?;
        Self::decision(receipt, decision)
    }

    pub(crate) fn discard_unstarted(&mut self, reservation: Reservation) {
        self.registry.discard_unstarted(reservation);
    }

    fn decision(
        receipt: OperationReceipt,
        admission: Admission<'_, Response>,
    ) -> Result<Decision, ServerError> {
        match admission {
            Admission::Reserved(reservation) => Ok(Decision::Execute(receipt, reservation)),
            Admission::InFlight => Ok(Decision::Duplicate),
            Admission::Conflict => Err(ServerError::IdempotencyConflict),
            Admission::Recorded { outcome, .. } => Ok(Decision::Replay {
                receipt,
                outcome: Box::new(outcome.clone()),
            }),
            Admission::Indeterminate => Ok(Decision::Indeterminate { receipt }),
        }
    }

    /// Reopens an indeterminate operation only when its runtime effect is
    /// protected by the same stable key and fingerprint.
    pub fn retry_indeterminate(
        &mut self,
        receipt: OperationReceipt,
    ) -> Result<Decision, ServerError> {
        match self
            .registry
            .retry_indeterminate(&receipt.key, &receipt.fingerprint)?
        {
            Admission::Reserved(reservation) => Ok(Decision::Execute(receipt, reservation)),
            Admission::InFlight => Ok(Decision::Duplicate),
            Admission::Conflict => Err(ServerError::IdempotencyConflict),
            Admission::Recorded { outcome, .. } => Ok(Decision::Replay {
                receipt,
                outcome: Box::new(outcome.clone()),
            }),
            Admission::Indeterminate => Ok(Decision::Indeterminate { receipt }),
        }
    }

    /// Records the settled outcome of an admitted operation.
    ///
    /// `accepted` is derived from the typed outcome.
    ///
    /// # Errors
    ///
    /// Returns [`ServerError::InvalidFrame`] when the reservation is stale.
    pub fn settle(
        &mut self,
        reservation: &Reservation,
        outcome: Response,
        recorded_at: i64,
    ) -> Result<(), ServerError> {
        let accepted = !matches!(outcome, Response::Rejected(_));
        self.registry
            .settle(reservation, outcome, accepted, recorded_at)
            .map_err(|error| ServerError::InvalidFrame(error.to_string()))
    }

    /// Marks a reserved operation indeterminate after its caller cannot
    /// establish a terminal result.
    pub fn abandon(&mut self, reservation: Reservation) {
        self.registry.abandon(reservation);
    }

    /// Do not expire admission while an accepted or started execution is
    /// pending, even when its original receipt predates the replay horizon.
    pub fn expire(&mut self, before: i64, pending: &BTreeMap<ExecutionId, PendingExecution>) {
        self.registry.expire_unless(before, |key, outcome| {
            let execution = match outcome {
                Response::Accepted(accepted) => &accepted.execution,
                Response::Invoked(InvocationOutcome::Started(execution)) => execution,
                _ => return false,
            };
            pending.get(execution).is_some_and(|p| &p.key == key)
        });
    }
}
