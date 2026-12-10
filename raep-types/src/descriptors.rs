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

/// Deepest accepted schema nesting, counting the root as depth 1.
///
/// A schema is untrusted JSON: without a bound, a deeply nested document could
/// exhaust the stack while it is walked.
pub const MAX_SCHEMA_DEPTH: usize = 128;

/// Largest accepted extension namespace, in characters.
///
/// The grammar alone is unbounded; a namespace names an extension in frame
/// types, capabilities and operation ids, so it carries the same 128 character
/// bound as an operation id.
pub const MAX_NAMESPACE_CHARS: usize = 128;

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
            // The walk checks size and depth against the negotiated bound while it
            // descends, instead of serializing an unbounded document first.
            validate_schema(schema, max_schema_bytes, 1)?;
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
    /// A schema nests deeper than [`MAX_SCHEMA_DEPTH`].
    SchemaTooDeep,
    /// A schema references something other than a local definition.
    ExternalReference {
        /// The rejected reference.
        reference: String,
    },
}

/// Checks that an extension namespace is `[a-z0-9][a-z0-9._-]*` and at most
/// [`MAX_NAMESPACE_CHARS`] characters.
pub fn is_valid_namespace(namespace: &str) -> bool {
    if namespace.chars().count() > MAX_NAMESPACE_CHARS {
        return false;
    }
    let mut chars = namespace.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    let first_ok = first.is_ascii_lowercase() || first.is_ascii_digit();
    first_ok
        && chars
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '.' | '_' | '-'))
}

/// Validates one schema value: local references only, bounded depth and
/// bounded serialized size.
///
/// Size is measured on the same serde_json encoding the wire uses, accumulated
/// node by node, so nothing larger than the bound is ever buffered and the walk
/// stops as soon as the bound is exceeded. This proves local-reference, depth
/// and size conformance only: it is not a JSON Schema validator and says nothing
/// about whether the schema is itself well formed.
fn validate_schema(schema: &Value, max_bytes: usize, depth: usize) -> Result<(), DescriptorError> {
    if depth > MAX_SCHEMA_DEPTH {
        return Err(DescriptorError::SchemaTooDeep);
    }
    let mut used = 0;
    measure(schema, max_bytes, &mut used)?;
    validate_schema_references(schema, max_bytes, depth)
}

/// Adds the serde_json encoded length of `value` to `used`, failing as soon as
/// it would exceed `max_bytes`.
fn measure(value: &Value, max_bytes: usize, used: &mut usize) -> Result<(), DescriptorError> {
    let own = match value {
        Value::Null => 4,
        Value::Bool(true) => 4,
        Value::Bool(false) => 5,
        Value::Number(number) => number.to_string().len(),
        // A string is quoted and escaped; measuring it through the encoder keeps
        // the count identical to the wire encoding without keeping the bytes.
        Value::String(text) => {
            let encoded =
                serde_json::to_string(text).map_err(|_| DescriptorError::InvalidSchema)?;
            encoded.len()
        }
        // Container delimiters, separators and keys are added by the branches
        // below; `Value::Object` and `Value::Array` have no bytes of their own.
        Value::Array(_) | Value::Object(_) => 0,
    };
    *used = used
        .checked_add(own)
        .ok_or(DescriptorError::SchemaTooLarge { bytes: usize::MAX })?;
    if *used > max_bytes {
        return Err(DescriptorError::SchemaTooLarge { bytes: *used });
    }
    match value {
        Value::Array(items) => {
            // `[` + `]` + one `,` between items.
            add_constant(used, 2, max_bytes)?;
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    add_constant(used, 1, max_bytes)?;
                }
                measure(item, max_bytes, used)?;
            }
            Ok(())
        }
        Value::Object(map) => {
            // `{` + `}` + one `,` between members and one `:` per member.
            add_constant(used, 2, max_bytes)?;
            for (index, (key, item)) in map.iter().enumerate() {
                if index > 0 {
                    add_constant(used, 1, max_bytes)?;
                }
                let encoded =
                    serde_json::to_string(key).map_err(|_| DescriptorError::InvalidSchema)?;
                add_constant(used, encoded.len() + 1, max_bytes)?;
                measure(item, max_bytes, used)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn add_constant(used: &mut usize, amount: usize, max_bytes: usize) -> Result<(), DescriptorError> {
    *used = used
        .checked_add(amount)
        .ok_or(DescriptorError::SchemaTooLarge { bytes: usize::MAX })?;
    if *used > max_bytes {
        return Err(DescriptorError::SchemaTooLarge { bytes: *used });
    }
    Ok(())
}

/// Rejects `$ref` values that are not local: only `#...` fragments and `/...`
/// JSON pointers are accepted.
///
/// `//host/path` is a protocol-relative reference and is rejected like any
/// other remote reference.
fn validate_schema_references(
    schema: &Value,
    max_bytes: usize,
    depth: usize,
) -> Result<(), DescriptorError> {
    match schema {
        Value::Object(map) => {
            if let Some(reference) = map.get("$ref") {
                let Value::String(reference) = reference else {
                    return Err(DescriptorError::InvalidSchema);
                };
                if !(reference.starts_with('#') || is_local_pointer(reference)) {
                    return Err(DescriptorError::ExternalReference {
                        reference: reference.clone(),
                    });
                }
            }
            for value in map.values() {
                validate_schema(value, max_bytes, depth + 1)?;
            }
            Ok(())
        }
        Value::Array(items) => {
            for item in items {
                validate_schema(item, max_bytes, depth + 1)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

/// Whether a reference is a JSON pointer into this document: a single leading
/// slash, never a protocol-relative `//authority` reference.
fn is_local_pointer(reference: &str) -> bool {
    reference.starts_with('/') && !reference.starts_with("//")
}
