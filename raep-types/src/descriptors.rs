#![warn(missing_docs)]

//! Discoverable, runtime-defined operations.
//!
//! A descriptor is metadata, not authority: invoking an operation still goes
//! through the ordinary admission, authorization and idempotency path. The
//! descriptor says what an operation is so a client can present it, not who
//! may run it.
//!
use crate::*;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// What an operation does to the world.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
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
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum InvocationMode {
    /// The result is the response.
    Immediate,
    /// The response is a receipt; the result arrives as an event.
    Asynchronous,
}

/// The idempotency guarantee an operation offers.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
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
/// Validate at registration with the effective limits, before schema compilation.
///
/// `K` is the domain-defined resource applicability class.
#[derive(Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OperationDescriptor<K> {
    /// Stable identity, namespaced for extensions.
    pub id: OperationContractId,
    /// Scope required in addition to operation and resource checks.
    pub scope: Scope,
    /// Short title.
    pub title: String,
    /// Longer description.
    pub description: Option<String>,
    /// JSON Schema of the input.
    pub input_schema: Value,
    /// JSON Schema of the output.
    pub output_schema: Value,
    /// Resource kinds the operation applies to.
    pub resources: Vec<ResourceKind<K>>,
    /// Capabilities required to invoke it.
    pub requires: CapabilitySet,
    /// What it does to the world.
    pub side_effect: SideEffect,
    /// How it reports its result.
    pub mode: InvocationMode,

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

impl<K> OperationDescriptor<K> {
    /// Validate local resource bounds and reference policy. The registry must
    /// additionally compile both schemas with a Draft 2020-12 validator.
    pub fn validate(&self, max_schema_bytes: usize) -> Result<(), DescriptorError> {
        if self.title.is_empty() || self.resources.is_empty() {
            return Err(DescriptorError::MissingMetadata);
        }
        for schema in [&self.input_schema, &self.output_schema] {
            validate_schema(schema, max_schema_bytes.min(MAX_SCHEMA_BYTES), 1)?;
        }
        Ok(())
    }
}
/// Descriptor validation failures.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DescriptorError {
    /// A required metadata field is empty.
    MissingMetadata,

    /// A schema is not serializable.
    InvalidSchema,
    /// A schema exceeds the negotiated size.
    SchemaTooLarge {
        /// Serialized size.
        bytes: usize,
    },
    /// A schema nests deeper than [`MAX_SCHEMA_DEPTH`].
    SchemaTooDeep,
    /// A local pointer could not be resolved or the bounded expansion was exhausted.
    InvalidReference,
    /// A schema references something other than a local definition.
    ExternalReference {
        /// The rejected reference.
        reference: String,
    },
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
    let mut expansion_budget = MAX_SCHEMA_BYTES;
    validate_schema_references(schema, schema, depth, &mut expansion_budget)?;
    let mut used = 0;
    measure(schema, max_bytes, &mut used)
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
                add_constant(
                    used,
                    encoded
                        .len()
                        .checked_add(1)
                        .ok_or(DescriptorError::SchemaTooLarge { bytes: usize::MAX })?,
                    max_bytes,
                )?;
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

/// Bounded, acyclic local JSON pointers only. The validator resolves references
/// lazily, so reject missing targets and bound the expanded work here rather
/// than discovering them after a handler runs. This is a reference policy,
/// not a second implementation of JSON Schema. No base changes, indirect
/// local anchors, dynamic references or dialect changes are permitted.
fn validate_schema_references(
    root: &Value,
    schema: &Value,
    depth: usize,
    remaining: &mut usize,
) -> Result<(), DescriptorError> {
    if depth > MAX_SCHEMA_DEPTH {
        return Err(DescriptorError::SchemaTooDeep);
    }
    *remaining = remaining
        .checked_sub(1)
        .ok_or(DescriptorError::InvalidReference)?;
    let child_depth = depth.checked_add(1).ok_or(DescriptorError::SchemaTooDeep)?;
    match schema {
        Value::Object(map) => {
            for (key, value) in map {
                match key.as_str() {
                    "$schema"
                        if value.as_str()
                            != Some("https://json-schema.org/draft/2020-12/schema") =>
                    {
                        return Err(DescriptorError::InvalidSchema)
                    }
                    "$ref" | "$dynamicRef" | "$recursiveRef" | "$id" => {
                        let reference = value.as_str().ok_or(DescriptorError::InvalidSchema)?;
                        let Some(pointer) = reference.strip_prefix('#') else {
                            return Err(DescriptorError::ExternalReference {
                                reference: reference.to_owned(),
                            });
                        };
                        if key != "$ref" || !pointer.starts_with('/') || pointer.contains('%') {
                            return Err(DescriptorError::InvalidReference);
                        }
                        *remaining = remaining
                            .checked_sub(pointer.len())
                            .ok_or(DescriptorError::InvalidReference)?;
                        let target = root
                            .pointer(pointer)
                            .filter(|s| s.is_object() || s.is_boolean())
                            .ok_or(DescriptorError::InvalidReference)?;
                        validate_schema_references(root, target, child_depth, remaining)?;
                    }
                    _ => {}
                }
                validate_schema_references(root, value, child_depth, remaining)?;
            }
        }
        Value::Array(items) => {
            for item in items {
                validate_schema_references(root, item, child_depth, remaining)?;
            }
        }
        _ => {}
    }
    Ok(())
}

impl<K> std::fmt::Debug for OperationDescriptor<K> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("OperationDescriptor")
            .field("id", &self.id)
            .field("scope", &self.scope)
            .field("title", &self.title)
            .field("description", &self.description)
            .field("input_schema", &"<schema>")
            .field("output_schema", &"<schema>")
            .field("resources", &self.resources)
            .field("requires", &self.requires)
            .field("side_effect", &self.side_effect)
            .field("mode", &self.mode)
            .field("idempotency", &self.idempotency)
            .finish()
    }
}
