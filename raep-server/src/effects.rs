//! Runtime calls made only after authorization and admission. These routines
//! produce receipts, not synthetic execution observations.

mod retained;

use crate::{operations::OperationError, runtime::RuntimeBinding};
use raep_ports::{InvocationContext, RuntimeError};
use raep_types::{
    CapabilitySet, Domain, ErrorCode, ExecutionAccepted, InteractionRoute, ProtocolError, Request,
    ResourceRef, Response, SessionId, StandardCapability, StandardErrorCode,
};

/// Distinguishes a definitive rejection from an effect that may have happened.
#[derive(Debug)]
pub(crate) enum EffectFailure {
    Rejected(ProtocolError),
    Indeterminate(ProtocolError),
    Pending(ProtocolError),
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

    pub(crate) fn into_response<D: Domain>(self) -> Response<D> {
        Response::Rejected(self.into_protocol_error())
    }

    pub(crate) fn into_protocol_error(self) -> ProtocolError {
        match self {
            Self::Rejected(error) | Self::Indeterminate(error) | Self::Pending(error) => error,
        }
    }
}

/// A lookup failure cannot settle or erase a previously uncertain effect.
pub(crate) async fn reconcile_submission<D: Domain>(
    runtime: &RuntimeBinding<D>,
    context: &InvocationContext<D::Resource>,
    session: &SessionId,
) -> Result<Response<D>, EffectFailure> {
    runtime
        .execution()
        .reconcile_submission(context, session)
        .await
        .map(|execution| Response::Accepted(ExecutionAccepted { execution }))
        .map_err(|_| EffectFailure::unknown_effect())
}

/// Read an admitted operation's original outcome without invoking its effect.
pub(crate) async fn reconcile_invocation<D: Domain>(
    runtime: &RuntimeBinding<D>,
    context: &InvocationContext<D::Resource>,
    request: &raep_types::InvokeRequest<D>,
) -> Response<D> {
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
            RuntimeError::ResultUnavailable { state } => return Self::retained_state(state),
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

/// Domain resource references carried by content-bearing request types.
/// The domain walks its own vocabulary; RAEP authorizes every returned target.
pub(crate) fn request_resources<D: Domain>(request: &Request<D>) -> Vec<ResourceRef<D::Resource>> {
    match request {
        Request::Submit(input) => D::message_resource_references(&input.message),
        Request::Steer(input) => D::content_resource_references(&input.content),
        Request::StreamInput(input) => match &input.chunk {
            raep_types::InputChunk::Part(part) => D::content_part_resource_references(part),
            raep_types::InputChunk::Abort | raep_types::InputChunk::Finish => Vec::new(),
        },
        Request::RespondInteraction(response) => {
            D::interaction_answer_resource_references(&response.answer)
        }
        Request::Close(_)
        | Request::Discover(_)
        | Request::Attach(_)
        | Request::Detach(_)
        | Request::Presentation(_)
        | Request::Resource(_)
        | Request::Invoke(_)
        | Request::Cancel(_)
        | Request::Transfer(_) => Vec::new(),
    }
}

/// Whether all domain content in this request uses negotiated capabilities.
fn request_supported<D: Domain>(request: &Request<D>, negotiated: &CapabilitySet) -> bool {
    match request {
        Request::Submit(input) => D::message_supported(&input.message, negotiated),
        Request::Steer(input) => D::content_supported(&input.content, negotiated),
        Request::StreamInput(input) => match &input.chunk {
            raep_types::InputChunk::Part(part) => D::content_part_supported(part, negotiated),
            raep_types::InputChunk::Abort | raep_types::InputChunk::Finish => true,
        },
        Request::RespondInteraction(response) => {
            let route = D::interaction_answer_route(&response.answer);
            D::interaction_answer_supported(&response.answer, negotiated)
                && (route != InteractionRoute::ClientTools
                    || negotiated.contains(StandardCapability::ClientTools))
        }
        Request::Close(_)
        | Request::Discover(_)
        | Request::Attach(_)
        | Request::Detach(_)
        | Request::Presentation(_)
        | Request::Resource(_)
        | Request::Invoke(_)
        | Request::Cancel(_)
        | Request::Transfer(_) => true,
    }
}

/// Check the exact immutable negotiation before admission. Message-level
/// requirements come from the wire registry. Nested extensions and client
/// tool answers are optional even inside an otherwise core request.
/// This does not authorize resource references or verify interaction ownership.
pub(crate) fn check_negotiated<D: Domain>(
    request: &Request<D>,
    negotiated: &CapabilitySet,
) -> Result<(), EffectFailure> {
    if request
        .required_standard_capability()
        .is_some_and(|required| !negotiated.contains(required))
    {
        return Err(EffectFailure::capability());
    }
    if !request_supported(request, negotiated) {
        return Err(EffectFailure::capability());
    }
    Ok(())
}

/// Execute exactly one already-admitted effect against its verified session.
/// The caller owns settlement, including recording indeterminate outcomes.
/// Client tools and ordinary interaction answers share the same authority and
/// consumption checks; a tool answer is never also delivered as a generic one.
pub(crate) async fn execute_admitted<D: Domain>(
    runtime: &RuntimeBinding<D>,
    context: &InvocationContext<D::Resource>,
    session: &SessionId,
    request: Request<D>,
    controller: impl FnOnce() -> crate::reservation::ControllerWindow<D>,
) -> Result<Response<D>, EffectFailure> {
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
            match D::interaction_answer_route(&request.answer) {
                InteractionRoute::ClientTools => {
                    runtime
                        .client_tools()
                        .ok_or_else(EffectFailure::capability)?
                        .settle(context, session, &request.interaction, request.answer)
                        .await?;
                }
                InteractionRoute::Application => {
                    controller()
                        .deliver(
                            runtime.interactions(),
                            context,
                            &request.interaction,
                            request.answer,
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
