use crate::*;
use schemars::JsonSchema;
use serde::de::DeserializeOwned;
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

/// Host-defined content within the negotiated frame bound.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExtensionContent {
    /// Case-sensitive public name.
    pub name: ExtensionName,
    /// Extension-owned JSON subject to the carrier frame bound.
    pub payload: serde_json::Value,
}

impl ExtensionContent {
    /// Constructs extension-owned payload data through its typed DTO.
    pub fn from_typed<T>(name: ExtensionName, payload: &T) -> Result<Self, serde_json::Error>
    where
        T: Serialize,
    {
        Ok(Self {
            name,
            payload: serde_json::to_value(payload)?,
        })
    }

    /// Decodes extension-owned payload data into its typed DTO.
    pub fn decode_typed<T>(&self) -> Result<T, serde_json::Error>
    where
        T: DeserializeOwned,
    {
        serde_json::from_value(self.payload.clone())
    }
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

#[cfg(test)]
mod extension_typed_tests {
    use super::ExtensionContent;
    use crate::ExtensionName;
    use serde::{Deserialize, Serialize};

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    struct Payload {
        alias: String,
    }

    #[test]
    fn typed_round_trip_preserves_wire_payload() {
        let name: ExtensionName = serde_json::from_value(serde_json::json!("north.inference"))
            .expect("valid extension name");
        let content = ExtensionContent::from_typed(
            name,
            &Payload {
                alias: "main".into(),
            },
        )
        .expect("typed payload");
        assert_eq!(content.payload, serde_json::json!({"alias":"main"}));
        assert_eq!(
            content.decode_typed::<Payload>().expect("typed decode"),
            Payload {
                alias: "main".into()
            }
        );
    }

    #[test]
    fn typed_decode_rejects_malformed_payload() {
        let name: ExtensionName = serde_json::from_value(serde_json::json!("north.inference"))
            .expect("valid extension name");
        let content = ExtensionContent {
            name,
            payload: serde_json::json!({"alias":12}),
        };
        assert!(content.decode_typed::<Payload>().is_err());
    }
}
