use crate::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

mod control;
mod event;
mod frame;
mod kinds;
mod request;
mod response;

pub use control::*;
pub use event::*;
pub use frame::*;
pub use kinds::*;
pub use request::*;
pub use response::*;

mod sealed {
    pub trait Sealed {}
}

/// A closed family of wire messages. Only the message determines its discriminator.
pub trait WireMessage: sealed::Sealed {
    /// Required metadata for this direction.
    type Metadata: Clone
        + std::fmt::Debug
        + PartialEq
        + Serialize
        + serde::de::DeserializeOwned
        + JsonSchema;
    /// Determine the discriminator, never read it from an independent field.
    fn frame_kind(&self) -> StandardFrameKind;
}
/// Incompatible protocol baseline. No implicit downgrade.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub enum WireVersion {
    /// Typed envelope baseline.
    #[serde(rename = "3.0")]
    V3,
}
/// Serialized protocol baseline.
pub const WIRE_VERSION: &str = "3.0";

/// Mandatory correlation for every response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Correlation {
    /// Frame being answered; mandatory even for rejections.
    pub request: FrameId,
}

/// Session stream position and optional originating request.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct EventPosition {
    /// Logical session independent of the current transport.
    pub session: SessionId,
    /// Stream and sequence allocated by the single sequencing authority.
    pub position: StreamPosition,
    /// Originating request frame, if the observation was solicited.
    pub request: Option<FrameId>,
}

/// Timestamp in Unix milliseconds. Direction determines metadata.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Header<T> {
    /// Negotiated protocol baseline.
    pub version: WireVersion,
    /// Stable identifier within its typed domain.
    pub id: FrameId,
    /// Sender time in Unix milliseconds; not a source of ordering.
    pub timestamp: i64,
    /// Direction-specific correlation or sequencing data; null for requests and control.
    pub metadata: T,
}

/// A typed frame with the exact header required by the message family.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(bound = "M: JsonSchema")]
pub struct Envelope<M: WireMessage> {
    /// Common and direction-specific metadata.
    pub header: Header<M::Metadata>,
    /// Adjacent-tagged concrete message.
    pub message: M,
}
impl<M: WireMessage> Envelope<M> {
    /// Construct an envelope using the current protocol baseline.
    pub fn new(id: FrameId, timestamp: i64, metadata: M::Metadata, message: M) -> Self {
        Self {
            header: Header {
                version: WireVersion::V3,
                id,
                timestamp,
                metadata,
            },
            message,
        }
    }
}

/// Empty delivery projection for an event the current recipient may not see.
/// Preserves ordering without identifying its kind, resource or execution.
/// Not a host observation, a journal entry, or evidence of settlement.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Withheld {}

impl<D: Domain> Envelope<Event<D>> {
    /// Project this envelope for one recipient only. The authoritative event
    /// is never replaced in retention. Preserve the stream position, not the
    /// originating request, so even a withheld event can be acknowledged.
    pub fn withheld(mut self) -> Self {
        self.header.metadata.request = None;
        self.message = Event::Withheld(Withheld {});
        self
    }
}
