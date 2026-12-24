use super::StandardFrameKind;
use crate::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Request messages for one domain.
#[derive(Serialize, Deserialize, JsonSchema)]
#[serde(bound(serialize = "", deserialize = ""))]
#[schemars(bound = "D: DomainSchema")]
#[serde(tag = "type", content = "payload", deny_unknown_fields)]
pub enum Request<D: Domain> {
    /// Discover public agents and contracts.
    #[serde(rename = "request.discover")]
    Discover(DiscoverRequest),
    /// Bind to a new or existing session.
    #[serde(rename = "request.attach")]
    Attach(AttachRequest<D>),
    /// Release this attachment.
    #[serde(rename = "request.detach")]
    Detach(DetachRequest),
    /// Request closure of a session.
    #[serde(rename = "request.close")]
    Close(CloseRequest),
    /// Retrieve an authorized resource projection.
    #[serde(rename = "request.resource")]
    Resource(ResourceRequest<D>),
    /// Read the current semantic view of an authorized resource.
    #[serde(rename = "request.presentation")]
    Presentation(ResourceRequest<D>),
    /// Submit one complete input.
    #[serde(rename = "request.submit")]
    Submit(SubmitRequest<D>),
    /// Request execution cancellation.
    #[serde(rename = "request.cancel")]
    Cancel(CancelRequest),
    /// Invoke an exact extension contract.
    #[serde(rename = "request.invoke")]
    Invoke(InvokeRequest<D>),
    /// Reply to one pending interaction.
    #[serde(rename = "request.respond_interaction")]
    RespondInteraction(InteractionResponse<D::InteractionAnswer>),
    /// Address input to active work.
    #[serde(rename = "request.steer")]
    Steer(SteerRequest<D>),
    /// Deliver input incrementally.
    #[serde(rename = "request.stream_input")]
    StreamInput(StreamInputRequest<D>),
    /// Transfer a bounded fragment.
    #[serde(rename = "request.transfer")]
    Transfer(TransferRequest<D>),
}

impl<D: Domain> super::sealed::Sealed for Request<D> {}
impl<D: Domain> super::WireMessage for Request<D> {
    type Metadata = ();
    fn frame_kind(&self) -> StandardFrameKind {
        match self {
            Self::Discover(_) => StandardFrameKind::RequestDiscover,
            Self::Attach(_) => StandardFrameKind::RequestAttach,
            Self::Detach(_) => StandardFrameKind::RequestDetach,
            Self::Close(_) => StandardFrameKind::RequestClose,
            Self::Resource(_) => StandardFrameKind::RequestResource,
            Self::Presentation(_) => StandardFrameKind::RequestPresentation,
            Self::Submit(_) => StandardFrameKind::RequestSubmit,
            Self::Cancel(_) => StandardFrameKind::RequestCancel,
            Self::Invoke(_) => StandardFrameKind::RequestInvoke,
            Self::RespondInteraction(_) => StandardFrameKind::RequestRespondInteraction,
            Self::Steer(_) => StandardFrameKind::RequestSteer,
            Self::StreamInput(_) => StandardFrameKind::RequestStreamInput,
            Self::Transfer(_) => StandardFrameKind::RequestTransfer,
        }
    }
}

impl<D: Domain> Request<D> {
    /// Standard capability for the frame or its scoped creation target.
    /// Other nested payload requirements and authorization are independent.
    #[must_use]
    pub fn required_standard_capability(&self) -> Option<StandardCapability> {
        if matches!(
            self,
            Self::Attach(AttachRequest {
                target: SessionTarget::ScopedCreate { .. },
                ..
            })
        ) {
            Some(StandardCapability::ScopedCreate)
        } else {
            self.frame_kind().capability()
        }
    }

    /// Return the requested attachment address, without treating it as proof.
    pub fn attachment(&self) -> Option<&AttachmentId> {
        Some(match self {
            Self::Discover(_) | Self::Attach(_) => return None,
            Self::Detach(r) => &r.attachment,
            Self::Close(r) => &r.attachment,
            Self::Resource(r) | Self::Presentation(r) => &r.attachment,
            Self::Submit(r) => &r.attachment,
            Self::Cancel(r) => &r.attachment,
            Self::Invoke(r) => &r.attachment,
            Self::RespondInteraction(r) => &r.attachment,
            Self::Steer(r) => &r.attachment,
            Self::StreamInput(r) => &r.attachment,
            Self::Transfer(r) => &r.attachment,
        })
    }
}

impl<D: Domain> Clone for Request<D> {
    fn clone(&self) -> Self {
        match self {
            Self::Discover(value) => Self::Discover(value.clone()),
            Self::Attach(value) => Self::Attach(value.clone()),
            Self::Detach(value) => Self::Detach(value.clone()),
            Self::Close(value) => Self::Close(value.clone()),
            Self::Resource(value) => Self::Resource(value.clone()),
            Self::Presentation(value) => Self::Presentation(value.clone()),
            Self::Submit(value) => Self::Submit(value.clone()),
            Self::Cancel(value) => Self::Cancel(value.clone()),
            Self::Invoke(value) => Self::Invoke(value.clone()),
            Self::RespondInteraction(value) => Self::RespondInteraction(value.clone()),
            Self::Steer(value) => Self::Steer(value.clone()),
            Self::StreamInput(value) => Self::StreamInput(value.clone()),
            Self::Transfer(value) => Self::Transfer(value.clone()),
        }
    }
}

impl<D: Domain> PartialEq for Request<D> {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Discover(a), Self::Discover(b)) => a == b,
            (Self::Attach(a), Self::Attach(b)) => a == b,
            (Self::Detach(a), Self::Detach(b)) => a == b,
            (Self::Close(a), Self::Close(b)) => a == b,
            (Self::Resource(a), Self::Resource(b)) => a == b,
            (Self::Presentation(a), Self::Presentation(b)) => a == b,
            (Self::Submit(a), Self::Submit(b)) => a == b,
            (Self::Cancel(a), Self::Cancel(b)) => a == b,
            (Self::Invoke(a), Self::Invoke(b)) => a == b,
            (Self::RespondInteraction(a), Self::RespondInteraction(b)) => a == b,
            (Self::Steer(a), Self::Steer(b)) => a == b,
            (Self::StreamInput(a), Self::StreamInput(b)) => a == b,
            (Self::Transfer(a), Self::Transfer(b)) => a == b,
            _ => false,
        }
    }
}

impl<D: Domain> std::fmt::Debug for Request<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Discover(value) => formatter
                .debug_tuple("Request::Discover")
                .field(value)
                .finish(),
            Self::Attach(value) => formatter
                .debug_tuple("Request::Attach")
                .field(value)
                .finish(),
            Self::Detach(value) => formatter
                .debug_tuple("Request::Detach")
                .field(value)
                .finish(),
            Self::Close(value) => formatter
                .debug_tuple("Request::Close")
                .field(value)
                .finish(),
            Self::Resource(value) => formatter
                .debug_tuple("Request::Resource")
                .field(value)
                .finish(),
            Self::Presentation(value) => formatter
                .debug_tuple("Request::Presentation")
                .field(value)
                .finish(),
            Self::Submit(value) => formatter
                .debug_tuple("Request::Submit")
                .field(value)
                .finish(),
            Self::Cancel(value) => formatter
                .debug_tuple("Request::Cancel")
                .field(value)
                .finish(),
            Self::Invoke(value) => formatter
                .debug_tuple("Request::Invoke")
                .field(value)
                .finish(),
            Self::RespondInteraction(value) => formatter
                .debug_tuple("Request::RespondInteraction")
                .field(value)
                .finish(),
            Self::Steer(value) => formatter
                .debug_tuple("Request::Steer")
                .field(value)
                .finish(),
            Self::StreamInput(value) => formatter
                .debug_tuple("Request::StreamInput")
                .field(value)
                .finish(),
            Self::Transfer(value) => formatter
                .debug_tuple("Request::Transfer")
                .field(value)
                .finish(),
        }
    }
}
