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
use raep_types::{Envelope, FrameType, StandardFrameType, WIRE_VERSION};
use serde_json::Value;

/// Operations the protocol infrastructure admits itself.
const PROTOCOL_OPERATIONS: &[StandardFrameType] = &[
    StandardFrameType::SessionAttach,
    StandardFrameType::SessionDetach,
    StandardFrameType::Ack,
];

/// The protocol-level receipt of one admitted operation.
#[derive(Clone, Debug, PartialEq)]
pub struct OperationReceipt {
    /// Identity the operation was admitted under.
    pub key: OperationKey,
    /// Canonical request fingerprint.
    pub fingerprint: String,
    /// Standard frame type, when it is one.
    pub frame_type: String,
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
        /// Recorded outcome, if retained.
        outcome: Option<Value>,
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
    registry: IdempotencyRegistry<Value>,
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
            registry: IdempotencyRegistry::new(capacity)?,
        })
    }

    /// Validates an envelope and admits its operation.
    ///
    /// `principal` is the authenticated identity; `resource` is the session or
    /// connection the operation targets. Both are server-derived: a value in
    /// the frame is never trusted as identity.
    ///
    /// # Errors
    ///
    /// Returns [`ServerError::UnsupportedVersion`],
    /// [`ServerError::InvalidFrame`], [`ServerError::IdempotencyConflict`] or
    /// [`ServerError::OperationInFlight`].
    pub fn admit(
        &mut self,
        envelope: &Envelope<Value>,
        principal: &str,
        resource: &str,
    ) -> Result<Decision, ServerError> {
        if envelope.version != WIRE_VERSION {
            return Err(ServerError::UnsupportedVersion(envelope.version.clone()));
        }
        match &envelope.kind {
            FrameType::Standard(kind) if PROTOCOL_OPERATIONS.contains(kind) => {
                if envelope.session_id != resource && !resource.is_empty() {
                    return Err(ServerError::InvalidFrame(
                        "session_id does not match the addressed resource".to_owned(),
                    ));
                }
            }
            FrameType::Standard(_) | FrameType::Extension(_) => {}
        }
        let fingerprint = crate::idempotency::request_fingerprint(envelope).map_err(|error| {
            ServerError::InvalidFrame(format!("cannot fingerprint the request: {error:?}"))
        })?;
        let fingerprint = Fingerprint::new(fingerprint).map_err(|_| {
            ServerError::InvalidFrame("the computed fingerprint is not representable".to_owned())
        })?;
        let key = OperationKey::new(principal, resource, envelope.id.as_str())
            .map_err(|_| ServerError::InvalidFrame("invalid operation identity".to_owned()))?;
        let receipt = OperationReceipt {
            key: key.clone(),
            fingerprint: fingerprint.as_str().to_owned(),
            frame_type: format!("{:?}", envelope.kind),
        };
        match self.registry.admit(&key, &fingerprint)? {
            Admission::Reserved(reservation) => Ok(Decision::Execute(receipt, reservation)),
            Admission::InFlight => Ok(Decision::Duplicate),
            Admission::Conflict => Err(ServerError::IdempotencyConflict),
            Admission::Recorded { outcome, .. } => Ok(Decision::Replay {
                receipt,
                outcome: Some(outcome.clone()),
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
        let fingerprint = Fingerprint::new(receipt.fingerprint.clone()).map_err(|_| {
            ServerError::InvalidFrame("the admitted fingerprint is not representable".to_owned())
        })?;
        match self
            .registry
            .retry_indeterminate(&receipt.key, &fingerprint)?
        {
            Admission::Reserved(reservation) => Ok(Decision::Execute(receipt, reservation)),
            Admission::InFlight => Ok(Decision::Duplicate),
            Admission::Conflict => Err(ServerError::IdempotencyConflict),
            Admission::Recorded { outcome, .. } => Ok(Decision::Replay {
                receipt,
                outcome: Some(outcome.clone()),
            }),
            Admission::Indeterminate => Ok(Decision::Indeterminate { receipt }),
        }
    }

    /// Records the settled outcome of an admitted operation.
    ///
    /// `accepted` distinguishes a completed operation from a rejected one.
    ///
    /// # Errors
    ///
    /// Returns [`ServerError::InvalidFrame`] when the reservation is stale.
    pub fn settle(
        &mut self,
        reservation: &Reservation,
        outcome: Value,
        accepted: bool,
        recorded_at: i64,
    ) -> Result<(), ServerError> {
        self.registry
            .settle(reservation, outcome, accepted, recorded_at)
            .map_err(|error| ServerError::InvalidFrame(error.to_string()))
    }

    /// Marks a reserved operation indeterminate after its caller cannot
    /// establish a terminal result.
    pub fn abandon(&mut self, reservation: Reservation) {
        self.registry.abandon(reservation);
    }

    /// Drops settled outcomes older than a timestamp.
    pub fn expire(&mut self, before: i64) {
        self.registry.expire(before);
    }
}
