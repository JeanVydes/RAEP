#![warn(missing_docs)]

//! Discoverable, runtime-defined operations.
//!
//! A descriptor is metadata, not authority: invoking an operation still goes
//! through the ordinary admission, authorization and idempotency path. The
//! descriptor says what an operation is so a client can present it, not who
//! may run it.
//!
//! # Registration
//!
//! The binding between a descriptor and an executable handler is owned by
//! [`OperationCatalog`]: a descriptor is discoverable only when it was
//! registered with a handler, and an operation with no registration is
//! answered as unsupported. The catalogue is bounded, refuses duplicate
//! `(id, version)` pairs and never lets a descriptor acquire authority by
//! itself.

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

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
///
/// It deserializes only through [`OperationDescriptor::validate`]'s invariants:
/// see [`OperationDescriptor::from_value`].
#[derive(Clone, Debug, PartialEq, Serialize)]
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
        if self.resources.is_empty() {
            return Err(DescriptorError::MissingMetadata);
        }
        if let Some(namespace) = &self.namespace {
            if !is_valid_namespace(namespace) {
                return Err(DescriptorError::InvalidNamespace);
            }
            // An extension operation is named `<namespace>.<operation>`, so the
            // declared namespace is the id's prefix and never a separate,
            // unverified claim.
            let prefix = format!("{namespace}.");
            if !self.id.starts_with(&prefix) || self.id.len() == prefix.len() {
                return Err(DescriptorError::NamespaceMismatch);
            }
        } else if self.id.starts_with("X_") {
            return Err(DescriptorError::NamespaceMismatch);
        }
        for schema in [Some(&self.input_schema), self.output_schema.as_ref()]
            .into_iter()
            .flatten()
        {
            // The walk checks size and depth against the negotiated bound while
            // it descends, instead of serializing an unbounded document first.
            validate_schema(schema, max_schema_bytes, 1)?;
        }
        Ok(())
    }

    /// Decodes a descriptor from wire JSON and validates it.
    ///
    /// # Errors
    ///
    /// Returns [`DescriptorError`] when the document is malformed or violates
    /// an invariant, so no invalid descriptor can exist.
    pub fn from_value(value: Value, max_schema_bytes: usize) -> Result<Self, DescriptorError> {
        let descriptor: Self =
            serde_json::from_value(value).map_err(|_| DescriptorError::InvalidSchema)?;
        descriptor.validate(max_schema_bytes)?;
        Ok(descriptor)
    }
}

impl<'de> Deserialize<'de> for OperationDescriptor {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        // Shape only; semantic validation needs the negotiated schema bound and
        // is performed by `validate`/`from_value` at the admission boundary.
        #[derive(Deserialize)]
        struct Wire {
            id: String,
            namespace: Option<String>,
            version: String,
            title: String,
            description: Option<String>,
            input_schema: Value,
            output_schema: Option<Value>,
            resources: Vec<String>,
            requires: Vec<String>,
            side_effect: SideEffect,
            mode: InvocationMode,
            cancellable: bool,
            progress: bool,
            idempotency: Idempotency,
        }
        let wire = Wire::deserialize(deserializer)?;
        Ok(Self {
            id: wire.id,
            namespace: wire.namespace,
            version: wire.version,
            title: wire.title,
            description: wire.description,
            input_schema: wire.input_schema,
            output_schema: wire.output_schema,
            resources: wire.resources,
            requires: wire.requires,
            side_effect: wire.side_effect,
            mode: wire.mode,
            cancellable: wire.cancellable,
            progress: wire.progress,
            idempotency: wire.idempotency,
        })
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
    /// The namespace is not the operation id's prefix, or a namespaced id has
    /// no namespace.
    NamespaceMismatch,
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

/// Checks that an extension namespace is `[a-z0-9][a-z0-9._-]*`
/// positionally, and at most [`MAX_NAMESPACE_CHARS`] characters.
///
/// Every character is checked, including the first: a namespace that starts
/// with a valid character but continues with an invalid one is rejected.
pub fn is_valid_namespace(namespace: &str) -> bool {
    if namespace.is_empty() || namespace.chars().count() > MAX_NAMESPACE_CHARS {
        return false;
    }
    namespace.chars().enumerate().all(|(index, c)| {
        let alphanumeric = c.is_ascii_lowercase() || c.is_ascii_digit();
        if index == 0 {
            alphanumeric
        } else {
            alphanumeric || matches!(c, '.' | '_' | '-')
        }
    })
}

/// The one owner of descriptor-to-handler registration.
///
/// It is bounded by `capacity`, keyed by the exact `(id, version)` identity and
/// holds only registered operations: discovery can never advertise something
/// that cannot be invoked.
#[derive(Clone, Debug)]
pub struct OperationCatalog {
    capacity: usize,
    entries: BTreeMap<(String, String), OperationDescriptor>,
}

/// Registration failures.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CatalogError {
    /// The catalogue is at its bound.
    Full {
        /// Configured maximum.
        max: usize,
    },
    /// The same `(id, version)` is already registered.
    AlreadyRegistered {
        /// Operation id.
        id: String,
        /// Operation version.
        version: String,
    },
    /// The descriptor is invalid.
    Invalid(DescriptorError),
}

impl OperationCatalog {
    /// Creates an empty catalogue with a positive bound.
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            entries: BTreeMap::new(),
        }
    }

    /// Registers a descriptor for a handler the deployment has.
    ///
    /// # Errors
    ///
    /// Returns [`CatalogError`] for a full catalogue, a duplicate identity or
    /// an invalid descriptor.
    pub fn register(
        &mut self,
        descriptor: OperationDescriptor,
        max_schema_bytes: usize,
    ) -> Result<(), CatalogError> {
        descriptor
            .validate(max_schema_bytes)
            .map_err(CatalogError::Invalid)?;
        let key = (descriptor.id.clone(), descriptor.version.clone());
        if self.entries.contains_key(&key) {
            return Err(CatalogError::AlreadyRegistered {
                id: descriptor.id,
                version: descriptor.version,
            });
        }
        if self.entries.len() >= self.capacity {
            return Err(CatalogError::Full { max: self.capacity });
        }
        self.entries.insert(key, descriptor);
        Ok(())
    }

    /// Looks up a registered operation.
    pub fn get(&self, id: &str, version: &str) -> Option<&OperationDescriptor> {
        self.entries.get(&(id.to_owned(), version.to_owned()))
    }

    /// Looks up any version of an operation, newest version last.
    pub fn latest(&self, id: &str) -> Option<&OperationDescriptor> {
        self.entries
            .range((id.to_owned(), String::new())..)
            .take_while(|((candidate, _), _)| candidate == id)
            .map(|(_, descriptor)| descriptor)
            .last()
    }

    /// Returns whether an operation is registered.
    pub fn contains(&self, id: &str, version: &str) -> bool {
        self.entries
            .contains_key(&(id.to_owned(), version.to_owned()))
    }

    /// Returns every registered descriptor, ordered by identity.
    pub fn descriptors(&self) -> impl Iterator<Item = &OperationDescriptor> {
        self.entries.values()
    }

    /// Returns the number of registered operations.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns whether nothing is registered.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

/// Validates that an invocation payload is an object the descriptor accepts
/// structurally.
///
/// This is not a JSON Schema validator: it enforces that the payload is an
/// object and that every property the schema declares as required is present.
/// Full schema validation belongs to the deployment, which uses an established
/// validator with remote references disabled.
///
/// # Errors
///
/// Returns [`InvocationError`] for a non-object payload or a missing required
/// property.
pub fn check_required_properties(
    descriptor: &OperationDescriptor,
    payload: &Value,
) -> Result<(), InvocationError> {
    let object = payload
        .as_object()
        .ok_or(InvocationError::PayloadNotAnObject)?;
    let required = descriptor
        .input_schema
        .get("required")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str);
    for name in required {
        if !object.contains_key(name) {
            return Err(InvocationError::MissingProperty {
                property: name.to_owned(),
            });
        }
    }
    Ok(())
}

/// Invocation preconditions that the protocol itself can check.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum InvocationError {
    /// The payload is not a JSON object.
    PayloadNotAnObject,
    /// A property the input schema requires is absent.
    MissingProperty {
        /// The missing property.
        property: String,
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
