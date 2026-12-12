#![warn(missing_docs)]

//! Canonical request identity for idempotent admission.
//!
//! A request fingerprint covers everything that changes an operation's
//! effect and nothing that legitimately varies on retry. The envelope id,
//! timestamp and untrusted extension metadata are excluded; the wire version,
//! frame type, resource scope and payload are included.
//!
//! The fingerprint goes through the open extension boundary, so it is
//! canonicalized first: object keys are sorted and no insignificant JSON
//! whitespace survives.

use raep_types::Envelope;
use serde_json::Value;
use sha2::{Digest, Sha256};

/// Largest payload accepted into a fingerprint, in serialized bytes.
pub const MAX_FINGERPRINT_INPUT_BYTES: usize = 8 * 1024 * 1024;

/// A request that cannot be fingerprinted.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FingerprintError {
    /// The payload exceeded [`MAX_FINGERPRINT_INPUT_BYTES`].
    TooLarge {
        /// Serialized size.
        bytes: usize,
    },
    /// The payload is not representable as canonical JSON.
    Unrepresentable,
}

/// Computes the canonical fingerprint of a request envelope.
///
/// # Errors
///
/// Returns [`FingerprintError`] for an oversized or unrepresentable payload.
pub fn request_fingerprint(envelope: &Envelope<Value>) -> Result<String, FingerprintError> {
    let canonical = canonical_json(&envelope.payload)?;
    let payload = serde_json::to_vec(&canonical).map_err(|_| FingerprintError::Unrepresentable)?;
    if payload.len() > MAX_FINGERPRINT_INPUT_BYTES {
        return Err(FingerprintError::TooLarge {
            bytes: payload.len(),
        });
    }
    let mut digest = Sha256::new();
    digest.update(envelope.version.as_bytes());
    digest.update([0]);
    digest.update(frame_type(envelope).as_bytes());
    digest.update([0]);
    digest.update(envelope.session_id.as_bytes());
    digest.update([0]);
    if let Some(turn) = &envelope.turn_id {
        digest.update(turn.as_str().as_bytes());
    }
    digest.update([0]);
    if let Some(job) = &envelope.job_id {
        digest.update(job.as_str().as_bytes());
    }
    digest.update([0]);
    digest.update(&payload);
    let hex: String = digest
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    Ok(format!("sha256:{hex}"))
}

/// Produces the runtime idempotency identity for a session creation request.
///
/// Principal identity and operation identity are independently length
/// prefixed before hashing, so arbitrary characters cannot make two pairs
/// ambiguous. The request fingerprint is passed separately so the runtime can
/// reject reuse of the same key with different semantics.
pub fn session_creation_key(
    principal: &str,
    operation_id: &str,
) -> Result<String, FingerprintError> {
    let mut digest = Sha256::new();
    for component in [principal, operation_id] {
        let length =
            u64::try_from(component.len()).map_err(|_| FingerprintError::Unrepresentable)?;
        digest.update(length.to_be_bytes());
        digest.update(component.as_bytes());
    }
    let hex: String = digest
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    Ok(format!("session-create:{hex}"))
}

fn frame_type(envelope: &Envelope<Value>) -> String {
    match &envelope.kind {
        raep_types::FrameType::Standard(kind) => format!("{kind:?}"),
        raep_types::FrameType::Extension(name) => name.clone(),
    }
}

/// Serializes a value canonically: sorted object keys, no whitespace.
///
/// Numbers keep their JSON representation. Very deep structures are rejected
/// instead of being walked without a bound.
///
/// # Errors
///
/// Returns [`FingerprintError::Unrepresentable`] beyond 64 nesting levels.
pub fn canonical_json(value: &Value) -> Result<Value, FingerprintError> {
    fn walk(value: &Value, depth: usize) -> Result<Value, FingerprintError> {
        if depth > 64 {
            return Err(FingerprintError::Unrepresentable);
        }
        Ok(match value {
            Value::Object(map) => {
                let mut keys: Vec<&String> = map.keys().collect();
                keys.sort();
                let mut out = serde_json::Map::with_capacity(keys.len());
                for key in keys {
                    let child = map.get(key).ok_or(FingerprintError::Unrepresentable)?;
                    out.insert(key.clone(), walk(child, depth + 1)?);
                }
                Value::Object(out)
            }
            Value::Array(items) => Value::Array(
                items
                    .iter()
                    .map(|item| walk(item, depth + 1))
                    .collect::<Result<_, _>>()?,
            ),
            other => other.clone(),
        })
    }
    walk(value, 0)
}
