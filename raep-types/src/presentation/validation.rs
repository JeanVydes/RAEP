//! Deployment bounds and mandatory validation of untrusted semantic views.
use super::View;
use crate::{Domain, PresentationVocabulary};
use serde_json::Value;
use std::collections::BTreeMap;
use std::io::{self, Write};

/// Bounds applied at the protocol presentation boundary.
///
/// `max_nodes` is an aggregate budget for the complete view: root and fallback
/// share one [`PresentationBudget`]. `max_depth` applies to each presentation
/// tree (root and fallback each start at depth 1), `max_string_chars` applies
/// to each string and `max_items` to each collection. `max_bytes` bounds the
/// complete serialized view, including metadata and fallback, and is always
/// enforced incrementally by RAEP.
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

/// Shared node budget for one complete view, covering root and fallback.
///
/// `PresentationLimits::max_nodes` is a per-view aggregate. Domains charge one
/// unit per vocabulary node through this budget; root and fallback receive the
/// same mutable budget.
pub struct PresentationBudget {
    remaining: usize,
}

impl PresentationBudget {
    /// Creates a budget with `limits.max_nodes` available nodes.
    pub fn new(limits: &PresentationLimits) -> Self {
        Self {
            remaining: limits.max_nodes,
        }
    }

    /// Nodes still available in this view.
    pub fn remaining(&self) -> usize {
        self.remaining
    }

    /// Charges nodes for the complete view.
    ///
    /// # Errors
    /// Returns [`PresentationError::TooManyNodes`] when the aggregate budget
    /// would be exceeded.
    pub fn charge(&mut self, nodes: usize) -> Result<(), PresentationError> {
        self.remaining = self
            .remaining
            .checked_sub(nodes)
            .ok_or(PresentationError::TooManyNodes)?;
        Ok(())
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
    /// total serialized size and aggregate node budget, and always calls the
    /// domain's mandatory [`PresentationVocabulary::validate`](crate::PresentationVocabulary::validate)
    /// for both root and fallback with the same [`PresentationBudget`].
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
        let mut budget = PresentationBudget::new(limits);
        self.root.validate(limits, &mut budget)?;
        if let Some(fallback) = &self.fallback {
            fallback.validate(limits, &mut budget)?;
        }
        validate_metadata(&self.metadata, limits)?;
        let mut writer = LimitWriter::new(Some(limits.max_bytes), None);
        if let Err(error) = serde_json::to_writer(&mut writer, self) {
            return Err(writer.error(error));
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
        let mut writer = LimitWriter::new(Some(limits.max_bytes), Some(limits.max_string_chars));
        if let Err(error) = serde_json::to_writer(&mut writer, value) {
            return Err(writer.error(error));
        }
    }
    Ok(())
}

/// Counting writer that aborts as soon as a byte or character bound is crossed,
/// without buffering the complete serialized document.
struct LimitWriter {
    bytes: usize,
    chars: usize,
    max_bytes: Option<usize>,
    max_chars: Option<usize>,
    failure: Option<PresentationError>,
}

impl LimitWriter {
    fn new(max_bytes: Option<usize>, max_chars: Option<usize>) -> Self {
        Self {
            bytes: 0,
            chars: 0,
            max_bytes,
            max_chars,
            failure: None,
        }
    }

    fn error(&mut self, fallback: serde_json::Error) -> PresentationError {
        self.failure
            .take()
            .unwrap_or_else(|| PresentationError::Invalid {
                reason: fallback.to_string(),
            })
    }
}

impl Write for LimitWriter {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        let next_bytes = self.bytes.checked_add(buffer.len()).ok_or_else(|| {
            self.failure = Some(PresentationError::TooLarge { bytes: usize::MAX });
            io::Error::other("presentation byte limit")
        })?;
        let added_chars = buffer.iter().filter(|byte| (**byte & 0xc0) != 0x80).count();
        let next_chars = self.chars.checked_add(added_chars);
        if self.max_bytes.is_some_and(|max| next_bytes > max) {
            self.failure = Some(PresentationError::TooLarge { bytes: next_bytes });
            return Err(io::Error::other("presentation byte limit"));
        }
        let Some(next_chars) = next_chars else {
            self.failure = Some(PresentationError::StringTooLong);
            return Err(io::Error::other("presentation character limit"));
        };
        if self.max_chars.is_some_and(|max| next_chars > max) {
            self.failure = Some(PresentationError::StringTooLong);
            return Err(io::Error::other("presentation character limit"));
        }
        self.bytes = next_bytes;
        self.chars = next_chars;
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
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
