#![warn(missing_docs)]

use crate::PayloadError;
use serde::{Deserialize, Serialize};
use std::fmt;
use uuid::Uuid;

macro_rules! id_type {
    ($(#[$meta:meta])* $name:ident, $validate:expr, $pattern:literal) => {
        $(#[$meta])*
        #[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize, schemars::JsonSchema)]
        #[serde(try_from = "String")]
        #[schemars(!try_from)]
        pub struct $name(#[schemars(length(min=1,max=128),regex(pattern=$pattern))] String);

        impl $name {
            /// Creates an identifier from a non-empty, bounded string.
            pub fn new(value: impl Into<String>) -> Result<Self, IdentifierError> {
                let value = value.into();
                if value.is_empty() || value.len()>512 || value.chars().count() > 128 || !($validate)(&value) {
                    return Err(IdentifierError);
                }
                Ok(Self(value))
            }


            /// Returns the identifier text.
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl TryFrom<String> for $name {type Error=IdentifierError;fn try_from(value:String)->Result<Self,Self::Error>{Self::new(value)}}
impl std::str::FromStr for $name {type Err=IdentifierError;fn from_str(value:&str)->Result<Self,Self::Err>{Self::new(value)}}
impl fmt::Display for $name {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str(&self.0)
            }
        }
    };
}

/// Error returned when an identifier violates the wire bounds.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IdentifierError;

impl fmt::Display for IdentifierError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("identifier violates grammar or 1..=128 character bound")
    }
}

impl std::error::Error for IdentifierError {}

/// Original opaque evidence supplied by the host for a scoped session creation.
/// Bounds and syntax alone authenticate neither the evidence nor its holder.
#[derive(
    Clone, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(try_from = "Vec<u8>")]
#[schemars(!try_from)]
pub struct AdmissionEvidence(
    #[schemars(length(min = 1, max = AdmissionEvidence::MAX_BYTES))] Vec<u8>,
);

impl AdmissionEvidence {
    /// Maximum size of the evidence in octets, before the separate frame limit.
    pub const MAX_BYTES: usize = 512;

    /// Preserve the supplied bytes without interpreting or authenticating them.
    ///
    /// # Errors
    /// Returns [PayloadError::InvalidLength] for empty or oversized evidence.
    pub fn new(bytes: Vec<u8>) -> Result<Self, PayloadError> {
        if bytes.is_empty() || bytes.len() > Self::MAX_BYTES {
            return Err(PayloadError::InvalidLength);
        }
        Ok(Self(bytes))
    }

    /// Borrow exactly the supplied evidence for serialization or verification.
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl TryFrom<Vec<u8>> for AdmissionEvidence {
    type Error = PayloadError;

    fn try_from(bytes: Vec<u8>) -> Result<Self, Self::Error> {
        Self::new(bytes)
    }
}

impl fmt::Debug for AdmissionEvidence {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("AdmissionEvidence([redacted])")
    }
}

macro_rules! identities {
($($name:ident),+)=>{$(
id_type!(#[doc=concat!("Opaque ",stringify!($name)," (1–128 Unicode scalar values).")] $name, |_:&str|true, "^[\\s\\S]+$");
impl $name {
/// Fresh local correlation identifier, never a proof of authority.
pub fn generate()->Self{Self(Uuid::new_v4().to_string())}
}
)+}
}
identities!(
    FrameId,
    SessionId,
    ToolCallId,
    AgentId,
    ClientId,
    ConnectionId,
    AttachmentId,
    ExecutionId,
    MessageId,
    InteractionId,
    InvocationId,
    SubjectId,
    TenantId,
    ResourceId,
    StreamId,
    ToolName,
    ViewId,
    ContractVersion
);
fn valid_component(s: &str) -> bool {
    s.starts_with(|c: char| c.is_ascii_lowercase())
        && s.bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, b'_' | b'-'))
}
id_type!(
    /// Case-sensitive namespace and local name, separated by dots. At least two components.
    ExtensionName,
    |s: &str| s.contains('.') && s.split('.').all(valid_component),
    r"^[a-z][a-z0-9_-]*(\.[a-z][a-z0-9_-]*)+$"
);
id_type!(
    /// Well-formed unrecognized standard name. Never operational.
    UnknownCapabilityName,
    |s: &str| valid_component(s) && crate::StandardCapability::parse(s).is_none(),
    r"^[a-z][a-z0-9_-]*$"
);
