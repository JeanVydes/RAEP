//! Deployment bounds and mandatory validation of untrusted semantic views.
use super::View;
use crate::{Domain, PresentationVocabulary};
use serde_json::Value;
use std::collections::BTreeMap;

/// Bounds applied at the protocol presentation boundary.
///
/// `max_depth`, `max_nodes`, `max_string_chars` and `max_items` are generic
/// structural limits a domain may apply to its vocabulary. `max_bytes`
/// bounds the complete serialized view, including metadata and fallback, and
/// is always enforced by RAEP.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PresentationLimits {
    /// Maximum domain-defined nesting depth.
    pub max_depth: usize,
    /// Maximum domain-defined nodes in one view.
    pub max_nodes: usize,
    /// Maximum characters in one string.
    pub max_string_chars: usize,
    /// Maximum entries in one collection.
    pub max_items: usize,
    /// Maximum bytes of the whole serialized view, metadata and fallback
    /// included.
    pub max_bytes: usize,
}

impl Default for PresentationLimits {
    fn default() -> Self {
        Self {
            max_depth: 16,
            max_nodes: 4096,
            max_string_chars: 16 * 1024,
            max_items: 1024,
            max_bytes: 256 * 1024,
        }
    }
}

/// Why a view was rejected.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PresentationError {
    /// Nesting exceeded the depth limit.
    TooDeep,
    /// The view exceeded the node limit.
    TooManyNodes,
    /// A string exceeded the character limit.
    StringTooLong,
    /// A collection exceeded the item limit.
    TooManyItems,
    /// The serialized view exceeded the byte limit.
    TooLarge {
        /// Serialized size.
        bytes: usize,
    },
    /// The view is not decodable or its domain vocabulary is invalid.
    Invalid {
        /// What was rejected.
        reason: String,
    },
}

impl std::fmt::Display for PresentationError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TooDeep => formatter.write_str("presentation nesting exceeds the depth limit"),
            Self::TooManyNodes => formatter.write_str("view exceeds the node limit"),
            Self::StringTooLong => formatter.write_str("a string exceeds the character limit"),
            Self::TooManyItems => formatter.write_str("a collection exceeds the item limit"),
            Self::TooLarge { bytes } => {
                write!(formatter, "view is {bytes} bytes, over the byte limit")
            }
            Self::Invalid { reason } => write!(formatter, "invalid view: {reason}"),
        }
    }
}

impl std::error::Error for PresentationError {}

impl<D: Domain> View<D> {
    /// Validates the view against the protocol shell and the domain vocabulary.
    ///
    /// RAEP bounds the view identity, title and accessible label, metadata,
    /// fallback presence and total serialized size, and always calls the
    /// domain's mandatory [`PresentationVocabulary::validate`](crate::PresentationVocabulary::validate)
    /// for both root and fallback.
    ///
    /// # Errors
    ///
    /// Returns [`PresentationError`] describing the first violated bound.
    pub fn validate(&self, limits: &PresentationLimits) -> Result<(), PresentationError> {
        validate_str(self.id.as_str(), limits)?;
        for text in [self.title.as_deref(), self.accessible_label.as_deref()]
            .into_iter()
            .flatten()
        {
            validate_str(text, limits)?;
        }
        self.root.validate(limits)?;
        if let Some(fallback) = &self.fallback {
            fallback.validate(limits)?;
        }
        validate_metadata(&self.metadata, limits)?;
        let bytes = serde_json::to_vec(self).map_err(|error| PresentationError::Invalid {
            reason: error.to_string(),
        })?;
        if bytes.len() > limits.max_bytes {
            return Err(PresentationError::TooLarge { bytes: bytes.len() });
        }
        Ok(())
    }
}

/// Bounds every metadata key and value.
///
/// Metadata is arbitrary JSON, so it is bounded as its serialized text: each
/// key and each value must fit `max_string_chars`, the entry count must fit
/// `max_items`, and the total is covered by the view's byte bound.
fn validate_metadata(
    metadata: &BTreeMap<String, Value>,
    limits: &PresentationLimits,
) -> Result<(), PresentationError> {
    check_len(metadata.len(), limits)?;
    for (key, value) in metadata {
        validate_str(key, limits)?;
        let text = serde_json::to_string(value).map_err(|error| PresentationError::Invalid {
            reason: error.to_string(),
        })?;
        validate_str(&text, limits)?;
    }
    Ok(())
}

fn validate_str(value: &str, limits: &PresentationLimits) -> Result<(), PresentationError> {
    if value.chars().count() > limits.max_string_chars {
        return Err(PresentationError::StringTooLong);
    }
    Ok(())
}

fn check_len(len: usize, limits: &PresentationLimits) -> Result<(), PresentationError> {
    if len > limits.max_items {
        return Err(PresentationError::TooManyItems);
    }
    Ok(())
}
