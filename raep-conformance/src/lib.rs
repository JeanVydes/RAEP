//! Shared contract tests for consumers and implementations of RAEP.
//!
//! A frame vector sets an expectation for the *shape* of one JSON document.
//! It does not establish authorization, agreement on capabilities, delivery
//! guarantees, or the outcome of an invocation. Test those across peers.
#![warn(missing_docs)]

pub mod reference_runtime;
pub mod scenarios;
pub mod storage;

use serde::Deserialize;

/// One portable JSON test case. The raw value is deliberately untyped:
/// negative examples cannot be represented as valid protocol frames.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FrameVector {
    /// Stable case label, meaningful in reports across implementations.
    pub id: String,
    /// Expected outcome of decoding this document, not admitting it.
    pub valid: bool,
    /// The exact JSON value presented to the decoder.
    pub frame: serde_json::Value,
}

/// Read a trusted fixture document for use with any implementation.
///
/// # Errors
/// Returns a parsing error if the document is not an array of frame vectors.
pub fn load_frame_vectors(document: &str) -> Result<Vec<FrameVector>, serde_json::Error> {
    serde_json::from_str(document)
}
