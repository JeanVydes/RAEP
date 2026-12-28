//! Safe public wire-error mappings for runtime and operation dispatch failures.
use super::EffectFailure;
use crate::operations::OperationError;
use raep_ports::RuntimeError;
use raep_types::StandardErrorCode as Code;

impl From<RuntimeError> for EffectFailure {
    fn from(error: RuntimeError) -> Self {
        let (code, message) = match error {
            RuntimeError::ResultUnavailable { state } => return Self::retained_state(state),
            RuntimeError::OutcomeUnknown { .. } => return Self::unknown_effect(),
            RuntimeError::Unsupported => (Code::Unsupported, "runtime operation is unsupported"),
            RuntimeError::InvalidIdentifier => (Code::MalformedRequest, "invalid identifier"),
            RuntimeError::NotFound => (Code::NotFound, "target is not available"),
            RuntimeError::Conflict { .. } => {
                (Code::Conflict, "runtime state rejects the operation")
            }
            RuntimeError::Denied { .. } => (Code::Forbidden, "operation is not authorized"),
            RuntimeError::Failed {
                retryable: true, ..
            } => (Code::BackendFailure, "runtime operation failed (retryable)"),
            RuntimeError::Failed {
                retryable: false, ..
            } => (
                Code::BackendFailure,
                "runtime operation failed (non-retryable)",
            ),
        };
        Self::rejected(code, message)
    }
}

impl From<OperationError> for EffectFailure {
    fn from(error: OperationError) -> Self {
        let (code, message) = match error {
            OperationError::Runtime(error) => return error.into(),
            OperationError::Output => return Self::unknown_effect(),
            OperationError::Unknown => (Code::Unsupported, "operation contract is not registered"),
            OperationError::Resource => (
                Code::InvalidPrecondition,
                "resource does not match the contract",
            ),
            OperationError::Capability => return Self::capability(),
            OperationError::Input => (Code::MalformedRequest, "input does not match the contract"),
            OperationError::InvalidSchema | OperationError::Duplicate => {
                (Code::BackendFailure, "operation registry is invalid")
            }
            OperationError::Capacity => {
                (Code::ResourceExhausted, "operation registry limit reached")
            }
        };
        Self::rejected(code, message)
    }
}
