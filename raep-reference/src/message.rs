//! Reference message, content and incremental output model.
use crate::MessageId;
use raep_types::{ExtensionContent, PayloadError};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Visible input or assembled output, not private inference state.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Message {
    /// Stable identifier within its typed domain.
    pub id: MessageId,
    /// Ordered nonempty visible content.
    pub content: Content,
}

/// Complete new part with a zero-based contiguous index.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PartAdded {
    /// Identity of the message being updated.
    pub message: MessageId,
    /// Zero-based contiguous fragment or part index.
    pub index: u32,
    /// New complete part at the next contiguous index.
    pub part: ContentPart,
}

/// UTF-8 text appended at this exact byte offset; valid only for text parts.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PartDelta {
    /// Identity of the message being updated.
    pub message: MessageId,
    /// Zero-based index of the text part to extend.
    pub index: u32,
    /// Zero-based byte offset of the next fragment.
    pub offset: u64,
    /// Visible UTF-8 text appended without interpreting it as structured content.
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
    File(raep_types::ResourceRef<super::ReferenceResource>),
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
/// Media references are resolved under resource authorization, never by fetching arbitrary URLs.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct MediaSource {
    /// Reference to the typed media resource. The host validates media class and size on access.
    pub resource: raep_types::ResourceRef<super::ReferenceResource>,
}

/// A nonempty ordered collection of at most 256 parts.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(try_from = "Vec<ContentPart>")]
#[schemars(!try_from)]
pub struct Content(#[schemars(length(min = 1, max = 256))] Vec<ContentPart>);
impl Content {
    /// Maximum item count before lower deployment limits.
    pub const MAX_LEN: usize = 256;
    /// Check the protocol bounds.
    ///
    /// # Errors
    /// Returns [`PayloadError::InvalidLength`] for an empty or oversized collection.
    pub fn new(items: Vec<ContentPart>) -> Result<Self, PayloadError> {
        if items.is_empty() || items.len() > Self::MAX_LEN {
            return Err(PayloadError::InvalidLength);
        }
        Ok(Self(items))
    }
    /// Borrow the validated sequence.
    pub fn as_slice(&self) -> &[ContentPart] {
        &self.0
    }
    /// Recover the validated sequence.
    pub fn into_inner(self) -> Vec<ContentPart> {
        self.0
    }
}
impl TryFrom<Vec<ContentPart>> for Content {
    type Error = PayloadError;
    fn try_from(items: Vec<ContentPart>) -> Result<Self, Self::Error> {
        Self::new(items)
    }
}
