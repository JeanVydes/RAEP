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
use raep_types::{Domain, ExecutionId, InvocationOutcome, Request, Response};
use std::collections::BTreeMap;

/// Stable operation identity and semantic digest used unchanged in storage.
#[derive(Debug, PartialEq)]
pub struct OperationReceipt<D: Domain> {
    /// Authenticated identity and validated scope.
    pub key: OperationKey<D::Resource>,
    /// Canonical request fingerprint.
    pub fingerprint: Fingerprint,
}

impl<D: Domain> Clone for OperationReceipt<D> {
    fn clone(&self) -> Self {
        Self {
            key: self.key.clone(),
            fingerprint: self.fingerprint.clone(),
        }
    }
}

impl<D: Domain> OperationReceipt<D> {
    /// Computes the digest after identity and resource authorization, before
    /// either volatile or durable admission.
    pub fn new(request: &Request<D>, key: OperationKey<D::Resource>) -> Result<Self, ServerError> {
        let fingerprint = crate::idempotency::request_fingerprint(request, &key)
            .map_err(|_| ServerError::InvalidFrame("invalid operation semantics".into()))?;
        Ok(Self { key, fingerprint })
    }
}

/// What admission decided.
#[derive(Debug, PartialEq)]
pub enum Decision<D: Domain> {
    /// Admit and execute; the caller must settle the reservation.
    Execute(OperationReceipt<D>, Reservation<D::Resource>),
    /// A concurrent exact duplicate: do not execute.
    Duplicate,
    /// A settled duplicate: return the recorded outcome.
    Replay {
        /// Receipt of the original operation.
        receipt: OperationReceipt<D>,
        /// Recorded outcome.
        outcome: Box<Response<D>>,
    },
    /// The host must read the original outcome without repeating the effect.
    Reconcile(OperationReceipt<D>),
    /// The earlier operation may have taken effect. Do not execute on this
    /// decision. Reconcile with the effect owner before considering an
    /// explicit [`AdmissionPipeline::retry_indeterminate`].
    Indeterminate {
        /// Receipt of the original operation.
        receipt: OperationReceipt<D>,
    },
}

/// The admission pipeline for one server.
#[derive(Debug)]
pub struct AdmissionPipeline<D: Domain> {
    registry: IdempotencyRegistry<RecordedResponse<D>, D::Resource>,
}

#[derive(Debug, Clone, PartialEq)]
enum RecordedResponse<D: Domain> {
    Cached(Box<Response<D>>),
    Reconcile,
}

impl<D: Domain> AdmissionPipeline<D> {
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
    pub fn admit(&mut self, receipt: OperationReceipt<D>) -> Result<Decision<D>, ServerError> {
        let admission = self.registry.admit(&receipt.key, &receipt.fingerprint)?;
        Self::decision(receipt, admission)
    }

    pub(crate) fn inspect(&self, receipt: OperationReceipt<D>) -> Result<Decision<D>, ServerError> {
        let decision = self
            .registry
            .inspect(&receipt.key, &receipt.fingerprint)?
            .ok_or(ServerError::TaskLimit)?;
        Self::decision(receipt, decision)
    }

    pub(crate) fn discard_unstarted(&mut self, reservation: Reservation<D::Resource>) {
        self.registry.discard_unstarted(reservation);
    }

    fn decision(
        receipt: OperationReceipt<D>,
        admission: Admission<'_, RecordedResponse<D>, D::Resource>,
    ) -> Result<Decision<D>, ServerError> {
        match admission {
            Admission::Reserved(reservation) => Ok(Decision::Execute(receipt, reservation)),
            Admission::InFlight => Ok(Decision::Duplicate),
            Admission::Conflict => Err(ServerError::IdempotencyConflict),
            Admission::Recorded { outcome, .. } => match outcome {
                RecordedResponse::Cached(response) => Ok(Decision::Replay {
                    receipt,
                    outcome: response.clone(),
                }),
                RecordedResponse::Reconcile => Ok(Decision::Reconcile(receipt)),
            },
            Admission::Indeterminate => Ok(Decision::Indeterminate { receipt }),
        }
    }

    /// Explicitly requests a new reservation for an indeterminate operation.
    ///
    /// The caller must first establish that the effect owner guarantees an
    /// idempotent retry under the same stable key and fingerprint. The
    /// registry cannot establish this guarantee on the runtime's behalf.
    pub fn retry_indeterminate(
        &mut self,
        receipt: OperationReceipt<D>,
    ) -> Result<Decision<D>, ServerError> {
        let admission = self
            .registry
            .retry_indeterminate(&receipt.key, &receipt.fingerprint)?;
        Self::decision(receipt, admission)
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
        reservation: &Reservation<D::Resource>,
        outcome: Response<D>,
        recorded_at: i64,
    ) -> Result<(), ServerError> {
        let accepted = !matches!(outcome, Response::Rejected(_));
        self.registry
            .settle(
                reservation,
                RecordedResponse::Cached(Box::new(outcome)),
                accepted,
                recorded_at,
            )
            .map_err(|error| ServerError::InvalidFrame(error.to_string()))
    }

    pub(crate) fn settle_reconciled(
        &mut self,
        reservation: &Reservation<D::Resource>,
        now: i64,
    ) -> Result<(), ServerError> {
        self.registry
            .settle(reservation, RecordedResponse::Reconcile, true, now)
            .map_err(|error| ServerError::InvalidFrame(error.to_string()))
    }

    /// Marks a reserved operation indeterminate after its caller cannot
    /// establish a terminal result.
    pub fn abandon(&mut self, reservation: Reservation<D::Resource>) {
        self.registry.abandon(reservation);
    }

    /// Do not expire admission while an accepted or started execution is
    /// pending, even when its original receipt predates the replay horizon.
    pub fn expire(&mut self, before: i64, pending: &BTreeMap<ExecutionId, PendingExecution<D>>) {
        self.registry.expire_unless(before, |key, outcome| {
            let RecordedResponse::Cached(response) = outcome else {
                return false;
            };
            let execution = match response.as_ref() {
                Response::Accepted(accepted) => &accepted.execution,
                Response::Invoked(InvocationOutcome::Started(execution)) => execution,
                _ => return false,
            };
            pending.get(execution).is_some_and(|p| &p.key == key)
        });
    }
}
