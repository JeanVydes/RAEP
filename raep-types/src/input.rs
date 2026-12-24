use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Host-defined content within the negotiated frame bound.
///
/// This is the protocol-owned extension-content carrier: the host that offers
/// the matching extension mechanism interprets the payload through its typed
/// DTO.
#[derive(Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExtensionContent {
    /// Case-sensitive public name.
    pub name: crate::ExtensionName,
    /// Extension-owned JSON subject to the carrier frame bound.
    pub payload: serde_json::Value,
}

impl ExtensionContent {
    /// Constructs extension-owned payload data through its typed DTO.
    pub fn from_typed<T>(name: crate::ExtensionName, payload: &T) -> Result<Self, serde_json::Error>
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
        T: for<'de> Deserialize<'de>,
    {
        T::deserialize(&self.payload)
    }
}

/// Input is admitted only on explicit finish.
///
/// `P` is the domain-defined content fragment.
#[derive(Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum InputChunk<P> {
    /// Part variant.
    Part(P),
    /// Finish variant.
    Finish,
    /// Abort variant.
    Abort,
}

/// Upload one fragment or end the transfer.
#[derive(Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum TransferChunk {
    /// Data variant.
    Data(BoundedBytes),
    /// Finish variant.
    Finish,
    /// Abort variant.
    Abort,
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
        #[derive(Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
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
    BoundedBytes,
    u8,
    "Vec<u8>",
    65536,
    "A nonempty transfer fragment of at most 64 KiB."
);

impl std::fmt::Debug for ExtensionContent {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ExtensionContent")
            .field("name", &self.name)
            .field("payload", &"<redacted>")
            .finish()
    }
}

impl<P> std::fmt::Debug for InputChunk<P> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Part(_) => formatter.write_str("InputChunk::Part(<redacted>)"),
            Self::Finish => formatter.write_str("InputChunk::Finish"),
            Self::Abort => formatter.write_str("InputChunk::Abort"),
        }
    }
}

impl std::fmt::Debug for TransferChunk {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Data(bytes) => {
                write!(
                    formatter,
                    "TransferChunk::Data({} bytes)",
                    bytes.as_slice().len()
                )
            }
            Self::Finish => formatter.write_str("TransferChunk::Finish"),
            Self::Abort => formatter.write_str("TransferChunk::Abort"),
        }
    }
}

impl std::fmt::Debug for BoundedBytes {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "BoundedBytes({} bytes)", self.0.len())
    }
}
