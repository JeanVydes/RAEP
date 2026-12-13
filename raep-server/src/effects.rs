//! Runtime calls made only after authorization and admission. These routines
//! produce receipts, not synthetic execution observations.

use crate::{operations::OperationError, runtime::RuntimeBinding};
use raep_ports::{InvocationContext, RuntimeError};
use raep_types::{
    CapabilitySet, ErrorCode, ExecutionAccepted, InteractionAnswer, ProtocolError, Request,
    Response, SessionId, StandardCapability, StandardErrorCode,
};

/// Distinguishes a definitive rejection from an effect that may have happened.
#[derive(Debug)]
pub(crate) enum EffectFailure {
    Rejected(ProtocolError),
    Indeterminate(ProtocolError),
}

impl EffectFailure {
    fn rejected(code: StandardErrorCode, message: &'static str) -> Self {
        Self::Rejected(protocol_error(code, message))
    }

    fn capability() -> Self {
        Self::rejected(
            StandardErrorCode::CapabilityRequired,
            "required capability is not available for this connection",
        )
    }

    fn unknown_effect() -> Self {
        Self::Indeterminate(protocol_error(
            StandardErrorCode::Indeterminate,
            "the runtime effect is not confirmed; reconcile before retrying",
        ))
    }

    pub(crate) fn into_response(self) -> Response {
        match self {
            Self::Rejected(error) | Self::Indeterminate(error) => Response::Rejected(error),
        }
    }
}

pub(crate) fn protocol_error(code: StandardErrorCode, message: &'static str) -> ProtocolError {
    ProtocolError {
        code: ErrorCode::Standard(code),
        message: message.into(),
    }
}

impl From<RuntimeError> for EffectFailure {
    fn from(error: RuntimeError) -> Self {
        use StandardErrorCode as Code;
        let (code, message) = match error {
            RuntimeError::OutcomeUnknown { .. } => return Self::unknown_effect(),
            RuntimeError::Unsupported => (Code::Unsupported, "runtime operation is unsupported"),
            RuntimeError::InvalidIdentifier => (Code::MalformedRequest, "invalid identifier"),
            RuntimeError::NotFound => (Code::NotFound, "target is not available"),
            RuntimeError::Conflict { .. } => {
                (Code::Conflict, "runtime state rejects the operation")
            }
            RuntimeError::Denied { .. } => (Code::Forbidden, "operation is not authorized"),
            RuntimeError::Failed { .. } => (Code::BackendFailure, "runtime operation failed"),
        };
        Self::rejected(code, message)
    }
}

impl From<OperationError> for EffectFailure {
    fn from(error: OperationError) -> Self {
        use StandardErrorCode as Code;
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

/// Execute exactly one already-admitted effect against its verified session.
/// The caller owns settlement, including recording indeterminate outcomes.
/// Client tools and ordinary interaction answers share the same authority and
/// consumption checks; a tool answer is never also delivered as a generic one.
pub(crate) async fn execute_admitted(
    runtime: &RuntimeBinding,
    context: &InvocationContext,
    session: &SessionId,
    negotiated: &CapabilitySet,
    request: Request,
) -> Result<Response, EffectFailure> {
    let response = match request {
        Request::Close(_) => {
            runtime.sessions().close(context, session).await?;
            Response::Closed(session.clone())
        }
        Request::Submit(request) => {
            let execution = runtime
                .execution()
                .submit(context, session, request.message)
                .await?;
            Response::Accepted(ExecutionAccepted { execution })
        }
        Request::Cancel(request) => {
            runtime
                .execution()
                .cancel(context, &request.execution)
                .await?;
            Response::CancellationRequested(request.execution)
        }
        Request::Invoke(request) => Response::Invoked(
            runtime
                .operations()
                .invoke(context, &request, negotiated)
                .await?,
        ),
        Request::RespondInteraction(request) => {
            match request.answer {
                InteractionAnswer::ClientTool(result) => {
                    if !negotiated.contains(StandardCapability::ClientTools) {
                        return Err(EffectFailure::capability());
                    }
                    runtime
                        .client_tools()
                        .ok_or_else(EffectFailure::capability)?
                        .settle(context, session, &request.interaction, result)
                        .await?;
                }
                answer => {
                    runtime
                        .interactions()
                        .respond(context, session, &request.interaction, answer)
                        .await?;
                }
            }
            Response::InteractionReceived(request.interaction)
        }
        Request::Steer(request) => Response::Steered(
            runtime
                .steering()
                .ok_or_else(EffectFailure::capability)?
                .steer(context, &request)
                .await?,
        ),
        Request::StreamInput(request) => Response::InputReceived(
            runtime
                .streaming_input()
                .ok_or_else(EffectFailure::capability)?
                .append(context, &request)
                .await?,
        ),
        Request::Transfer(request) => Response::Transferred(
            runtime
                .content_transfer()
                .ok_or_else(EffectFailure::capability)?
                .transfer(context, &request)
                .await?,
        ),
        Request::Discover(_) | Request::Attach(_) | Request::Detach(_) | Request::Resource(_) => {
            return Err(EffectFailure::rejected(
                StandardErrorCode::InvalidPrecondition,
                "request cannot run as an admitted session effect",
            ));
        }
    };
    Ok(response)
}
