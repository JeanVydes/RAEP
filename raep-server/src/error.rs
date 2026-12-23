//! Internal causes remain typed; peers receive only safe protocol errors.

use raep_core::DeliveryError;
use raep_ports::{DurableStorageError, RuntimeError};
use raep_types::{ProtocolError, StandardErrorCode};

use crate::{connection::ConnectionError, effects::protocol_error};

/// A protocol owner failed before a safe response was delivered.
#[derive(Debug, thiserror::Error)]
pub enum ServerError {
    /// Carrier or fingerprint validation rejected the frame.
    #[error("invalid frame: {0}")]
    InvalidFrame(String),
    /// A connection was missing or invalid.
    #[error(transparent)]
    Connection(#[from] ConnectionError),
    /// Session/attachment authority is absent or no longer current.
    #[error("not authorized for this attachment")]
    NotAuthorizedAttachment,
    /// The requested action needs an optional mechanism.
    #[error("required capability is not negotiated")]
    CapabilityRequired,
    /// The addressed resource is unavailable to the operation.
    #[error("the addressed resource is not available")]
    ResourceUnavailable,
    /// The maximum number of tracked sessions has been reached.
    #[error("the session limit has been reached")]
    SessionLimit,
    /// The bound on supervised protocol tasks is reached.
    #[error("protocol task limit reached")]
    TaskLimit,
    /// Server has no async executor for protocol IO.
    #[error("server executor is unavailable")]
    ExecutionUnavailable,
    /// The operation identity already belongs to different data.
    #[error("operation identity conflicts with the admitted request")]
    IdempotencyConflict,
    /// A prior attempt is executing.
    #[error("operation is already in flight")]
    OperationInFlight,
    /// Effects of an earlier attempt are not yet known.
    #[error("operation outcome is indeterminate")]
    Indeterminate,
    /// Local protocol session can no longer accept operations.
    #[error("session is closed")]
    SessionClosed,
    /// The local stream snapshot cannot agree with its durable store.
    #[error("invalid durable binding")]
    InvalidDurableBinding,
    /// A newer generation owns the journal.
    #[error("session journal ownership was lost")]
    LostOwnership,
    /// Delivery invariant or effective bound.
    #[error(transparent)]
    Delivery(#[from] DeliveryError),
    /// Durable persistence failed or rejected the write.
    #[error(transparent)]
    Storage(#[from] DurableStorageError),
    /// Host adapter reported a typed failure.
    #[error(transparent)]
    Runtime(#[from] RuntimeError),
    /// The common external authorization check denied the operation.
    #[error("operation is forbidden")]
    Forbidden,
    /// The authorization adapter could not make a determination.
    #[error("authorization failed")]
    AuthorizationFailed,
    /// A delivery operation already contains a safe wire error.
    #[error("the delivery operation was rejected")]
    Wire(ProtocolError),
}

impl ServerError {
    /// Converts this internal failure into its safe wire-facing protocol error.
    pub fn protocol_error(self) -> ProtocolError {
        use StandardErrorCode as Code;
        let (code, message) = match self {
            Self::Wire(error) => return error,
            Self::Runtime(error) => {
                let raep_types::Response::Rejected(error) =
                    crate::effects::EffectFailure::from(error).into_response()
                else {
                    return protocol_error(Code::BackendFailure, "runtime operation failed");
                };
                return error;
            }
            Self::Connection(ConnectionError::OfferTooLarge) | Self::InvalidFrame(_) => (
                Code::MalformedRequest,
                "request did not match the protocol contract",
            ),
            Self::SessionLimit | Self::TaskLimit | Self::Connection(ConnectionError::Capacity) => (
                Code::ResourceExhausted,
                "an effective server limit was reached",
            ),
            Self::Connection(ConnectionError::IdentityConflict)
            | Self::AuthorizationFailed
            | Self::ExecutionUnavailable => (
                Code::BackendFailure,
                "the server could not complete the request",
            ),
            Self::Connection(_) => (Code::Unauthorized, "no valid negotiated connection"),
            Self::Forbidden | Self::NotAuthorizedAttachment => {
                (Code::Forbidden, "the requested authority is not granted")
            }
            Self::CapabilityRequired => {
                (Code::CapabilityRequired, "optional mechanism unavailable")
            }
            Self::ResourceUnavailable => (Code::NotFound, "target is not available"),
            Self::IdempotencyConflict | Self::OperationInFlight => (
                Code::Conflict,
                "operation conflicts with an existing reservation",
            ),
            Self::Indeterminate | Self::LostOwnership => {
                (Code::Indeterminate, "operation outcome is not confirmed")
            }
            Self::SessionClosed => (Code::InvalidPrecondition, "session is closed"),
            Self::Delivery(DeliveryError::ConsumerLimit { .. })
            | Self::Delivery(DeliveryError::AdmissionSaturated { .. })
            | Self::Delivery(DeliveryError::ItemTooLarge { .. })
            | Self::Delivery(DeliveryError::FrameLimit { .. })
            | Self::Storage(DurableStorageError::Capacity { .. }) => (
                Code::ResourceExhausted,
                "an effective resource limit was reached",
            ),
            Self::InvalidDurableBinding | Self::Storage(_) | Self::Delivery(_) => {
                (Code::BackendFailure, "protocol state could not be updated")
            }
        };
        protocol_error(code, message)
    }
}
