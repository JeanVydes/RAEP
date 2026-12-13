use super::OperationError;
use jsonschema::{Draft, JSONSchema, SchemaResolver, SchemaResolverError};
use serde_json::Value;
use std::sync::Arc;
// Cargo feature unification can re-enable default resolvers. Refuse all
// external loads even when another consumer enables HTTP or file resolution.
struct NoExternalReferences;
impl SchemaResolver for NoExternalReferences {
    fn resolve(&self, _: &Value, _: &url::Url, _: &str) -> Result<Arc<Value>, SchemaResolverError> {
        Err(SchemaResolverError::msg(
            "external references are forbidden",
        ))
    }
}

pub(super) fn compile(schema: &Value) -> Result<JSONSchema, OperationError> {
    JSONSchema::options()
        .with_draft(Draft::Draft202012)
        .with_resolver(NoExternalReferences)
        .compile(schema)
        .map_err(|_| OperationError::InvalidSchema)
}

// Count encoded bytes without allocating a duplicate payload. Refuse nesting
// beyond the deserializer's own safe depth, including host-generated outputs.
pub(super) fn bounded(value: &Value, limit: usize) -> bool {
    fn shallow(value: &Value, remaining: u8) -> bool {
        let Some(child_depth) = remaining.checked_sub(1) else {
            return false;
        };
        match value {
            Value::Array(items) => items.iter().all(|v| shallow(v, child_depth)),
            Value::Object(items) => items.values().all(|v| shallow(v, child_depth)),
            _ => true,
        }
    }
    shallow(value, 128) && crate::encoded_size(value, limit).is_some()
}
