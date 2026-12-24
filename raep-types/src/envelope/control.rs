use super::StandardFrameKind;
use crate::{Ack, DeliveryInterrupted, Heartbeat, Hello, Negotiate, Replay, Welcome};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Control messages. The control vocabulary is protocol-owned and domain-neutral.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", content = "payload", deny_unknown_fields)]
pub enum Control {
    /// Offer server capabilities and limits.
    #[serde(rename = "control.hello")]
    Hello(Hello),
    /// Identify client and offer support.
    #[serde(rename = "control.negotiate")]
    Negotiate(Negotiate),
    /// Establish negotiated support.
    #[serde(rename = "control.welcome")]
    Welcome(Welcome),
    /// Acknowledge a delivered position.
    #[serde(rename = "control.ack")]
    Ack(Ack),
    /// Signal liveness.
    #[serde(rename = "control.heartbeat")]
    Heartbeat(Heartbeat),
    /// Stop delivery on the named attachment without settling any request.
    #[serde(rename = "control.delivery_interrupted")]
    DeliveryInterrupted(DeliveryInterrupted),
    /// Resume a retained stream.
    #[serde(rename = "control.replay")]
    Replay(Replay),
}

impl super::sealed::Sealed for Control {}
impl super::WireMessage for Control {
    type Metadata = ();
    fn frame_kind(&self) -> StandardFrameKind {
        match self {
            Self::Hello(_) => StandardFrameKind::ControlHello,
            Self::Negotiate(_) => StandardFrameKind::ControlNegotiate,
            Self::Welcome(_) => StandardFrameKind::ControlWelcome,
            Self::Ack(_) => StandardFrameKind::ControlAck,
            Self::Heartbeat(_) => StandardFrameKind::ControlHeartbeat,
            Self::DeliveryInterrupted(_) => StandardFrameKind::ControlDeliveryInterrupted,
            Self::Replay(_) => StandardFrameKind::ControlReplay,
        }
    }
}
