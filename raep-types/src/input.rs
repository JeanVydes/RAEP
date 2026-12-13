use crate::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
/// Visible input or assembled output, not private inference state.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Message {
    /// id for this Message.
    pub id: MessageId,
    /// content for this Message.
    pub content: Content,
}

/// Host-defined content within the negotiated frame bound.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExtensionContent {
    /// name for this ExtensionContent.
    pub name: ExtensionName,
    /// payload for this ExtensionContent.
    pub payload: serde_json::Value,
}

/// Complete new part with a zero-based contiguous index.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PartAdded {
    /// message for this PartAdded.
    pub message: MessageId,
    /// index for this PartAdded.
    pub index: u32,
    /// part for this PartAdded.
    pub part: ContentPart,
}

/// UTF-8 text appended at this exact byte offset; valid only for text parts.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PartDelta {
    /// message for this PartDelta.
    pub message: MessageId,
    /// index for this PartDelta.
    pub index: u32,
    /// offset for this PartDelta.
    pub offset: u64,
    /// text for this PartDelta.
    pub text: String,
}
/// Visible content. Media references resolve to host-validated resources.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ContentPart {
    /// Text variant.
    Text(String),
    /// Image variant.
    Image(MediaSource),
    /// Audio variant.
    Audio(MediaSource),
    /// Video variant.
    Video(MediaSource),
    /// File variant.
    File(ResourceRef),
    /// Structured variant.
    Structured(serde_json::Value),
    /// Extension variant.
    Extension(ExtensionContent),
}
/// Ordered visible output of one message.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum MessageEvent {
    /// Opened variant.
    Opened(MessageId),
    /// PartAdded variant.
    PartAdded(PartAdded),
    /// PartDelta variant.
    PartDelta(PartDelta),
    /// Closed variant.
    Closed(MessageId),
}
/// Input is admitted only on explicit finish.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum InputChunk {
    /// Part variant.
    Part(ContentPart),
    /// Finish variant.
    Finish,
    /// Abort variant.
    Abort,
}
/// Upload one fragment or end the transfer.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum TransferChunk {
    /// Data variant.
    Data(BoundedBytes),
    /// Finish variant.
    Finish,
    /// Abort variant.
    Abort,
}
/// Media references are resolved under resource authorization, never by fetching arbitrary URLs.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct MediaSource {
    /// Reference to the typed media resource. The host validates media class and size on access.
    pub resource: ResourceRef,
}
/// Content construction failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum PayloadError {
    /// Required collection is missing or larger than its protocol ceiling.
    #[error("content outside allowed length")]
    InvalidLength,
}
macro_rules! bounded {
    ($name:ident,$item:ty,$source:literal,$limit:literal,$doc:literal) => {
        #[doc=$doc]
        #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
        #[serde(try_from=$source)]
        #[schemars(!try_from)]
        pub struct $name(#[schemars(length(min=1,max=$limit))] Vec<$item>);
        impl $name {
            /// Maximum item count before lower deployment limits.
            pub const MAX_LEN: usize = $limit;
            /// Check the protocol bounds.
            pub fn new(items: Vec<$item>) -> Result<Self, PayloadError> {
                if items.is_empty() || items.len() > Self::MAX_LEN {
                    return Err(PayloadError::InvalidLength);
                }
                Ok(Self(items))
            }
            /// Borrow the validated sequence.
            pub fn as_slice(&self) -> &[$item] {
                &self.0
            }
            /// Recover the validated sequence.
            pub fn into_inner(self) -> Vec<$item> {
                self.0
            }
        }
        impl TryFrom<Vec<$item>> for $name {
            type Error = PayloadError;
            fn try_from(items: Vec<$item>) -> Result<Self, Self::Error> {
                Self::new(items)
            }
        }
    };
}
bounded!(
    Content,
    ContentPart,
    "Vec<ContentPart>",
    256,
    "A nonempty ordered collection of at most 256 parts."
);
bounded!(
    BoundedBytes,
    u8,
    "Vec<u8>",
    65536,
    "A nonempty transfer fragment of at most 64 KiB."
);
