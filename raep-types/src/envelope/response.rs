use super::StandardFrameKind;
use crate::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Response messages for one domain.
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(bound(serialize = "", deserialize = ""))]
#[schemars(bound = "D: DomainSchema")]
#[serde(tag = "type", content = "payload", deny_unknown_fields)]
pub enum Response<D: Domain> {
    /// Return visible public descriptors.
    #[serde(rename = "response.discovery")]
    Discovery(DiscoveryResult<D>),
    /// Report an authorized binding.
    #[serde(rename = "response.attached")]
    Attached(Attachment),
    /// Confirm binding removal.
    #[serde(rename = "response.detached")]
    Detached(AttachmentId),
    /// Confirm session closure.
    #[serde(rename = "response.closed")]
    Closed(SessionId),
    /// Return public resource content.
    #[serde(rename = "response.resource")]
    Resource(ResourceResult<D>),
    /// Return the requested semantic view without creating a subscription.
    #[serde(rename = "response.presentation")]
    Presentation(View<D>),
    /// Confirm execution admission.
    #[serde(rename = "response.accepted")]
    Accepted(ExecutionAccepted),
    /// Confirm the request, not cancellation itself.
    #[serde(rename = "response.cancellation_requested")]
    CancellationRequested(ExecutionId),
    /// Return a value or execution identity.
    #[serde(rename = "response.invoked")]
    Invoked(InvocationOutcome<serde_json::Value>),
    /// Confirm accepted response.
    #[serde(rename = "response.interaction_received")]
    InteractionReceived(InteractionId),
    /// Report steering milestone.
    #[serde(rename = "response.steered")]
    Steered(SteeringUpdate),
    /// Confirm input fragment.
    #[serde(rename = "response.input_received")]
    InputReceived(D::MessageId),
    /// Confirm transfer.
    #[serde(rename = "response.transferred")]
    Transferred(ResourceId),
    /// Reject the correlated request.
    #[serde(rename = "response.rejected")]
    Rejected(ProtocolError),
}

impl<D: Domain> super::sealed::Sealed for Response<D> {}
impl<D: Domain> super::WireMessage for Response<D> {
    type Metadata = Correlation;
    fn frame_kind(&self) -> StandardFrameKind {
        match self {
            Self::Discovery(_) => StandardFrameKind::ResponseDiscovery,
            Self::Attached(_) => StandardFrameKind::ResponseAttached,
            Self::Detached(_) => StandardFrameKind::ResponseDetached,
            Self::Closed(_) => StandardFrameKind::ResponseClosed,
            Self::Resource(_) => StandardFrameKind::ResponseResource,
            Self::Presentation(_) => StandardFrameKind::ResponsePresentation,
            Self::Accepted(_) => StandardFrameKind::ResponseAccepted,
            Self::CancellationRequested(_) => StandardFrameKind::ResponseCancellationRequested,
            Self::Invoked(_) => StandardFrameKind::ResponseInvoked,
            Self::InteractionReceived(_) => StandardFrameKind::ResponseInteractionReceived,
            Self::Steered(_) => StandardFrameKind::ResponseSteered,
            Self::InputReceived(_) => StandardFrameKind::ResponseInputReceived,
            Self::Transferred(_) => StandardFrameKind::ResponseTransferred,
            Self::Rejected(_) => StandardFrameKind::ResponseRejected,
        }
    }
}

impl<D: Domain> Clone for Response<D> {
    fn clone(&self) -> Self {
        match self {
            Self::Discovery(value) => Self::Discovery(value.clone()),
            Self::Attached(value) => Self::Attached(value.clone()),
            Self::Detached(value) => Self::Detached(value.clone()),
            Self::Closed(value) => Self::Closed(value.clone()),
            Self::Resource(value) => Self::Resource(value.clone()),
            Self::Presentation(value) => Self::Presentation(value.clone()),
            Self::Accepted(value) => Self::Accepted(value.clone()),
            Self::CancellationRequested(value) => Self::CancellationRequested(value.clone()),
            Self::Invoked(value) => Self::Invoked(value.clone()),
            Self::InteractionReceived(value) => Self::InteractionReceived(value.clone()),
            Self::Steered(value) => Self::Steered(value.clone()),
            Self::InputReceived(value) => Self::InputReceived(value.clone()),
            Self::Transferred(value) => Self::Transferred(value.clone()),
            Self::Rejected(value) => Self::Rejected(value.clone()),
        }
    }
}

impl<D: Domain> PartialEq for Response<D> {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Discovery(a), Self::Discovery(b)) => a == b,
            (Self::Attached(a), Self::Attached(b)) => a == b,
            (Self::Detached(a), Self::Detached(b)) => a == b,
            (Self::Closed(a), Self::Closed(b)) => a == b,
            (Self::Resource(a), Self::Resource(b)) => a == b,
            (Self::Presentation(a), Self::Presentation(b)) => a == b,
            (Self::Accepted(a), Self::Accepted(b)) => a == b,
            (Self::CancellationRequested(a), Self::CancellationRequested(b)) => a == b,
            (Self::Invoked(a), Self::Invoked(b)) => a == b,
            (Self::InteractionReceived(a), Self::InteractionReceived(b)) => a == b,
            (Self::Steered(a), Self::Steered(b)) => a == b,
            (Self::InputReceived(a), Self::InputReceived(b)) => a == b,
            (Self::Transferred(a), Self::Transferred(b)) => a == b,
            (Self::Rejected(a), Self::Rejected(b)) => a == b,
            _ => false,
        }
    }
}

impl<D: Domain> std::fmt::Debug for Response<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Discovery(value) => formatter
                .debug_tuple("Response::Discovery")
                .field(value)
                .finish(),
            Self::Attached(value) => formatter
                .debug_tuple("Response::Attached")
                .field(value)
                .finish(),
            Self::Detached(value) => formatter
                .debug_tuple("Response::Detached")
                .field(value)
                .finish(),
            Self::Closed(value) => formatter
                .debug_tuple("Response::Closed")
                .field(value)
                .finish(),
            Self::Resource(value) => formatter
                .debug_tuple("Response::Resource")
                .field(value)
                .finish(),
            Self::Presentation(value) => formatter
                .debug_tuple("Response::Presentation")
                .field(value)
                .finish(),
            Self::Accepted(value) => formatter
                .debug_tuple("Response::Accepted")
                .field(value)
                .finish(),
            Self::CancellationRequested(value) => formatter
                .debug_tuple("Response::CancellationRequested")
                .field(value)
                .finish(),
            Self::Invoked(value) => formatter
                .debug_tuple("Response::Invoked")
                .field(value)
                .finish(),
            Self::InteractionReceived(value) => formatter
                .debug_tuple("Response::InteractionReceived")
                .field(value)
                .finish(),
            Self::Steered(value) => formatter
                .debug_tuple("Response::Steered")
                .field(value)
                .finish(),
            Self::InputReceived(_) => {
                formatter.write_str("Response::InputReceived(<domain message id>)")
            }
            Self::Transferred(value) => formatter
                .debug_tuple("Response::Transferred")
                .field(value)
                .finish(),
            Self::Rejected(value) => formatter
                .debug_tuple("Response::Rejected")
                .field(value)
                .finish(),
        }
    }
}
