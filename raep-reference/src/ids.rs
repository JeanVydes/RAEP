//! Reference-domain identifiers, deliberately distinct from protocol identities.
use serde::{Deserialize, Serialize};
use std::fmt;
use uuid::Uuid;

use raep_types::IdentifierError;

macro_rules! id_type {
    ($(#[$meta:meta])* $name:ident) => {
        $(#[$meta])*
        #[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize, schemars::JsonSchema)]
        #[serde(try_from = "String")]
        #[schemars(!try_from)]
        pub struct $name(#[schemars(length(min=1,max=128))] String);

        impl $name {
            /// Creates an identifier from a non-empty, bounded string.
            pub fn new(value: impl Into<String>) -> Result<Self, IdentifierError> {
                let value = value.into();
                if value.is_empty() || value.len() > 512 || value.chars().count() > 128 {
                    return Err(IdentifierError);
                }
                Ok(Self(value))
            }
            /// Returns the identifier text.
            pub fn as_str(&self) -> &str {
                &self.0
            }
            /// Fresh local identifier.
            pub fn generate() -> Self {
                Self(Uuid::new_v4().to_string())
            }
        }
        impl TryFrom<String> for $name {
            type Error = IdentifierError;
            fn try_from(value: String) -> Result<Self, Self::Error> {
                Self::new(value)
            }
        }
        impl std::str::FromStr for $name {
            type Err = IdentifierError;
            fn from_str(value: &str) -> Result<Self, Self::Err> {
                Self::new(value)
            }
        }
        impl fmt::Display for $name {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str(&self.0)
            }
        }
    };
}

id_type!(
    /// Opaque reference agent identity (1–128 Unicode scalar values).
    AgentId
);
id_type!(
    /// Opaque reference message identity (1–128 Unicode scalar values).
    MessageId
);
id_type!(
    /// Opaque reference tool-call identity (1–128 Unicode scalar values).
    ToolCallId
);
id_type!(
    /// Opaque reference tool name (1–128 Unicode scalar values).
    ToolName
);
