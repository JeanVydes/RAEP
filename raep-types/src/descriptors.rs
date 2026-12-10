#![warn(missing_docs)]

//! Discoverable, runtime-defined operations.
//!
//! A descriptor is metadata, not authority: invoking an operation still goes
//! through the ordinary admission, authorization and idempotency path. The
//! descriptor says what an operation is so a client can present it, not who
//! may run it.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// What an operation does to the world.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SideEffect {
    /// Reads only.
    ReadOnly,
    /// Changes state owned by the runtime.
    Mutating,
    /// Changes state outside the runtime.
    External,
    /// May do any of the above depending on its input.
    Mixed,
}

/// How an operation reports its result.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InvocationMode {
    /// The result is the response.
    Immediate,
    /// The response is a receipt; the result arrives as an event.
    Asynchronous,
    /// The result arrives as a stream of events.
    Streamed,
}

/// The idempotency guarantee an operation offers.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Idempotency {
    /// Repeating the call repeats the effect.
    None,
    /// Repeating with the same operation id and content is safe.
    RequestId,
    /// The operation is naturally idempotent.
    Natural,
}

/// Public metadata of one runtime operation.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct OperationDescriptor {
    /// Stable identity, namespaced for extensions.
    pub id: String,
    /// Extension namespace, absent for standard operations.
    pub namespace: Option<String>,
    /// Operation version.
    pub version: String,
    /// Short title.
    pub title: String,
    /// Longer description.
    pub description: Option<String>,
    /// JSON Schema of the input.
    pub input_schema: Value,
    /// JSON Schema of the output.
    pub output_schema: Option<Value>,
    /// Resource kinds the operation applies to.
    pub resources: Vec<String>,
    /// Capabilities required to invoke it.
    pub requires: Vec<String>,
    /// What it does to the world.
    pub side_effect: SideEffect,
    /// How it reports its result.
    pub mode: InvocationMode,
    /// Whether it can be cancelled.
    pub cancellable: bool,
    /// Whether it reports progress.
    pub progress: bool,
    /// Its idempotency guarantee.
    pub idempotency: Idempotency,
}

/// Largest accepted descriptor schema, in serialized bytes.
pub const MAX_SCHEMA_BYTES: usize = 64 * 1024;

impl OperationDescriptor {
    /// Validates the descriptor's shape and bounds.
    ///
    /// # Errors
    ///
    /// Returns [`DescriptorError`] for an unusable descriptor.
    pub fn validate(&self, max_schema_bytes: usize) -> Result<(), DescriptorError> {
        if self.id.is_empty() || self.id.chars().count() > 128 {
            return Err(DescriptorError::InvalidId);
        }
        if self.version.is_empty() || self.title.is_empty() {
            return Err(DescriptorError::MissingMetadata);
        }
        if let Some(namespace) = &self.namespace {
            if !is_valid_namespace(namespace) {
                return Err(DescriptorError::InvalidNamespace);
            }
        }
        for schema in [Some(&self.input_schema), self.output_schema.as_ref()]
            .into_iter()
            .flatten()
        {
            let bytes = serde_json::to_vec(schema).map_err(|_| DescriptorError::InvalidSchema)?;
            if bytes.len() > max_schema_bytes {
                return Err(DescriptorError::SchemaTooLarge { bytes: bytes.len() });
            }
            validate_schema_references(schema)?;
        }
        Ok(())
    }
}

/// Descriptor validation failures.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DescriptorError {
    /// The identity is empty or too long.
    InvalidId,
    /// A required metadata field is empty.
    MissingMetadata,
    /// The namespace is not a valid extension namespace.
    InvalidNamespace,
    /// A schema is not serializable.
    InvalidSchema,
    /// A schema exceeds the negotiated size.
    SchemaTooLarge {
        /// Serialized size.
        bytes: usize,
    },
    /// A schema references something other than a local definition.
    ExternalReference {
        /// The rejected reference.
        reference: String,
    },
}

/// Checks that an extension namespace is `[a-z0-9][a-z0-9._-]*`.
pub fn is_valid_namespace(namespace: &str) -> bool {
    let mut chars = namespace.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    first.is_ascii_lowercase()
        || first.is_ascii_digit()
            && namespace.chars().all(|c| {
                c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '.' | '_' | '-')
            })
}

/// Rejects remote `$ref` values: local fragments and relative pointers only.
fn validate_schema_references(schema: &Value) -> Result<(), DescriptorError> {
    match schema {
        Value::Object(map) => {
            if let Some(Value::String(reference)) = map.get("$ref") {
                if !(reference.starts_with('#') || reference.starts_with('/')) {
                    return Err(DescriptorError::ExternalReference {
                        reference: reference.clone(),
                    });
                }
            }
            for value in map.values() {
                validate_schema_references(value)?;
            }
            Ok(())
        }
        Value::Array(items) => {
            for item in items {
                validate_schema_references(item)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}
