//! Runtime calls made only after authorization and admission. These routines
//! produce receipts, not synthetic execution observations.

use crate::{operations::OperationError, runtime::RuntimeBinding};
use raep_ports::{InvocationContext, RuntimeError};
use raep_types::{
    CapabilitySet, ContentPart, ErrorCode, ExecutionAccepted, InputChunk, InteractionAnswer,
    ProtocolError, Request, Response, SessionId, StandardCapability, StandardErrorCode,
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

/// A lookup failure cannot settle or erase a previously uncertain effect.
pub(crate) async fn reconcile_submission(
    runtime: &RuntimeBinding,
    context: &InvocationContext,
    session: &SessionId,
) -> Result<Response, EffectFailure> {
    runtime
        .execution()
        .reconcile_submission(context, session)
        .await
        .map(|execution| Response::Accepted(ExecutionAccepted { execution }))
        .map_err(|_| EffectFailure::unknown_effect())
}

/// Read an admitted operation's original outcome without invoking its effect.
pub(crate) async fn reconcile_invocation(
    runtime: &RuntimeBinding,
    context: &InvocationContext,
    request: &raep_types::InvokeRequest,
) -> Response {
    match runtime.operations().reconcile(context, request).await {
        Ok(outcome) => Response::Invoked(outcome),
        Err(error) => EffectFailure::from(error).into_response(),
    }
}

pub(crate) fn protocol_error(code: StandardErrorCode, message: &'static str) -> ProtocolError {
    ProtocolError::new(ErrorCode::Standard(code), message)
}

impl From<RuntimeError> for EffectFailure {
    fn from(error: RuntimeError) -> Self {
        use StandardErrorCode as Code;
        let (code, message) = match error {
            RuntimeError::ResultUnavailable { state } => match state {
                raep_ports::RetainedResultState::Pending => {
                    (Code::InvalidPrecondition, "retained result is pending")
                }
                raep_ports::RetainedResultState::Expired => {
                    (Code::ReplayUnavailable, "retained result expired")
                }
                raep_ports::RetainedResultState::Failed => {
                    (Code::BackendFailure, "retained operation failed")
                }
                raep_ports::RetainedResultState::Cancelled => {
                    (Code::Cancelled, "retained operation cancelled")
                }
                raep_ports::RetainedResultState::Indeterminate => return Self::unknown_effect(),
                raep_ports::RetainedResultState::NotRetained => {
                    (Code::Unsupported, "result was not retained")
                }
            },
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

/// Content-bearing request shapes, shared with the session ownership check.
/// Each part may contain a further reference requiring authorization.
pub(crate) fn content_parts(request: &Request) -> &[ContentPart] {
    match request {
        Request::Submit(input) => input.message.content.as_slice(),
        Request::Steer(input) => input.content.as_slice(),
        Request::StreamInput(input) => match &input.chunk {
            InputChunk::Part(part) => std::slice::from_ref(part),
            InputChunk::Abort | InputChunk::Finish => &[],
        },
        Request::RespondInteraction(response) => match &response.answer {
            InteractionAnswer::ClientTool(settlement) => match &settlement.result {
                raep_types::ToolResult::Success(content) => content.as_slice(),
                raep_types::ToolResult::Failed(_) => &[],
            },
            InteractionAnswer::Input(content) => content.as_slice(),
            InteractionAnswer::Extension(_) | InteractionAnswer::Approval(_) => &[],
        },
        Request::Close(_)
        | Request::Discover(_)
        | Request::Attach(_)
        | Request::Detach(_)
        | Request::Presentation(_)
        | Request::Resource(_)
        | Request::Invoke(_)
        | Request::Cancel(_)
        | Request::Transfer(_) => &[],
    }
}

/// Check the exact immutable negotiation before admission. Message-level
/// requirements come from the wire registry. Nested extensions and client
/// tool answers are optional even inside an otherwise core request.
/// This does not authorize resource references or verify interaction ownership.
pub(crate) fn check_negotiated(
    request: &Request,
    negotiated: &CapabilitySet,
) -> Result<(), EffectFailure> {
    if request
        .required_standard_capability()
        .is_some_and(|required| !negotiated.contains(required))
    {
        return Err(EffectFailure::capability());
    }
    if let Request::RespondInteraction(response) = request {
        let available = match &response.answer {
            InteractionAnswer::ClientTool(_) => {
                negotiated.contains(StandardCapability::ClientTools)
            }
            InteractionAnswer::Extension(extension) => {
                negotiated.contains_extension(&extension.name)
            }
            InteractionAnswer::Input(_) | InteractionAnswer::Approval(_) => true,
        };
        if !available {
            return Err(EffectFailure::capability());
        }
    }
    for part in content_parts(request) {
        if let ContentPart::Extension(extension) = part {
            if !negotiated.contains_extension(&extension.name) {
                return Err(EffectFailure::capability());
            }
        }
    }
    Ok(())
}

/// Execute exactly one already-admitted effect against its verified session.
/// The caller owns settlement, including recording indeterminate outcomes.
/// Client tools and ordinary interaction answers share the same authority and
/// consumption checks; a tool answer is never also delivered as a generic one.
pub(crate) async fn execute_admitted(
    runtime: &RuntimeBinding,
    context: &InvocationContext,
    session: &SessionId,
    request: Request,
    controller: impl FnOnce() -> crate::reservation::ControllerWindow,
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
            controller()
                .request_cancel(runtime.execution(), context, &request.execution)
                .await?;
            Response::CancellationRequested(request.execution)
        }
        Request::Invoke(request) => Response::Invoked(
            runtime
                .operations()
                .invoke(context, &request, controller)
                .await?,
        ),
        Request::RespondInteraction(request) => {
            match request.answer {
                InteractionAnswer::ClientTool(result) => {
                    runtime
                        .client_tools()
                        .ok_or_else(EffectFailure::capability)?
                        .settle(context, session, &request.interaction, result)
                        .await?;
                }
                answer => {
                    controller()
                        .deliver(
                            runtime.interactions(),
                            context,
                            &request.interaction,
                            answer,
                        )
                        .await?;
                }
            }
            Response::InteractionReceived(request.interaction)
        }
        Request::Steer(request) => {
            let receipt = runtime
                .steering()
                .ok_or_else(EffectFailure::capability)?
                .steer(context, &request)
                .await?;
            if receipt.execution != request.execution || receipt.invocation != request.invocation {
                return Err(EffectFailure::unknown_effect());
            }
            Response::Steered(receipt)
        }
        Request::StreamInput(request) => {
            let receipt = runtime
                .streaming_input()
                .ok_or_else(EffectFailure::capability)?
                .append(context, &request)
                .await?;
            if receipt != request.message {
                return Err(EffectFailure::unknown_effect());
            }
            Response::InputReceived(receipt)
        }
        Request::Transfer(request) => Response::Transferred(
            runtime
                .content_transfer()
                .ok_or_else(EffectFailure::capability)?
                .transfer(context, &request)
                .await?,
        ),
        Request::Discover(_)
        | Request::Attach(_)
        | Request::Detach(_)
        | Request::Presentation(_)
        | Request::Resource(_) => {
            return Err(EffectFailure::rejected(
                StandardErrorCode::InvalidPrecondition,
                "request cannot run as an admitted session effect",
            ));
        }
    };
    Ok(response)
}

#[cfg(test)]
mod tests;
