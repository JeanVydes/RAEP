//! Deployment bounds and validation of untrusted semantic view trees.
use super::{Component, View};
use serde_json::Value;
use std::collections::BTreeMap;

/// Bounds applied to every presentation tree.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PresentationLimits {
    /// Maximum nesting depth.
    pub max_depth: usize,
    /// Maximum nodes in one view.
    pub max_nodes: usize,
    /// Maximum characters in one string.
    pub max_string_chars: usize,
    /// Maximum entries in one collection.
    pub max_items: usize,
    /// Maximum samples in one series.
    pub max_samples: usize,
    /// Maximum bytes of the whole serialized view, metadata and fallback
    /// included.
    ///
    /// Item, node and string bounds do not bound the total: many small nodes,
    /// or a metadata tree of small values, can still be large.
    pub max_bytes: usize,
}

impl Default for PresentationLimits {
    fn default() -> Self {
        Self {
            max_depth: 16,
            max_nodes: 4096,
            max_string_chars: 16 * 1024,
            max_items: 1024,
            max_samples: 4096,
            max_bytes: 256 * 1024,
        }
    }
}

/// Why a view was rejected.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PresentationError {
    /// Nesting exceeded the depth limit.
    TooDeep,
    /// The tree exceeded the node limit.
    TooManyNodes,
    /// A string exceeded the character limit.
    StringTooLong,
    /// A collection exceeded the item limit.
    TooManyItems,
    /// A series exceeded the sample limit.
    TooManySamples,
    /// The serialized view exceeded the byte limit.
    TooLarge {
        /// Serialized size.
        bytes: usize,
    },
    /// The view is not decodable under the given limits.
    Invalid {
        /// What was rejected.
        reason: String,
    },
}

impl std::fmt::Display for PresentationError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TooDeep => formatter.write_str("component nesting exceeds the depth limit"),
            Self::TooManyNodes => formatter.write_str("view exceeds the node limit"),
            Self::StringTooLong => formatter.write_str("a string exceeds the character limit"),
            Self::TooManyItems => formatter.write_str("a collection exceeds the item limit"),
            Self::TooManySamples => formatter.write_str("a series exceeds the sample limit"),
            Self::TooLarge { bytes } => {
                write!(formatter, "view is {bytes} bytes, over the byte limit")
            }
            Self::Invalid { reason } => write!(formatter, "invalid view: {reason}"),
        }
    }
}

impl std::error::Error for PresentationError {}

impl View {
    /// Validates the view against presentation limits.
    ///
    /// Covers the identity strings, the title and accessible label, the root
    /// component, the fallback, every metadata key and value (as JSON text
    /// bounded by `max_string_chars`) and the total serialized size.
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
        let mut budget = limits.max_nodes;
        validate_component(&self.root, limits, 1, &mut budget)?;
        if let Some(fallback) = &self.fallback {
            validate_component(fallback, limits, 1, &mut budget)?;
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

fn take_node(budget: &mut usize) -> Result<(), PresentationError> {
    *budget = budget
        .checked_sub(1)
        .ok_or(PresentationError::TooManyNodes)?;
    Ok(())
}

fn validate_component(
    component: &Component,
    limits: &PresentationLimits,
    depth: usize,
    budget: &mut usize,
) -> Result<(), PresentationError> {
    if depth > limits.max_depth {
        return Err(PresentationError::TooDeep);
    }
    take_node(budget)?;
    let child_depth = depth.checked_add(1).ok_or(PresentationError::TooDeep)?;
    match component {
        Component::Text { text } | Component::Markdown { text } => validate_str(text, limits)?,
        Component::Properties { entries } => {
            check_len(entries.len(), limits)?;
            for (key, value) in entries {
                validate_str(key, limits)?;
                validate_component(value, limits, child_depth, budget)?;
            }
        }
        Component::List { items, .. }
        | Component::Group {
            children: items, ..
        } => {
            check_len(items.len(), limits)?;
            for item in items {
                validate_component(item, limits, child_depth, budget)?;
            }
        }
        Component::Table { columns, rows } => {
            check_len(columns.len(), limits)?;
            check_len(rows.len(), limits)?;
            for column in columns {
                validate_str(column, limits)?;
            }
            for row in rows {
                check_len(row.len(), limits)?;
                for cell in row {
                    validate_component(cell, limits, child_depth, budget)?;
                }
            }
        }
        Component::Progress { label, .. } => {
            if let Some(label) = label {
                validate_str(label, limits)?;
            }
        }
        Component::Status { text, .. } => validate_str(text, limits)?,
        Component::Metric { name, unit, .. } => {
            validate_str(name, limits)?;
            if let Some(unit) = unit {
                validate_str(unit, limits)?;
            }
        }
        Component::Series { label, samples } => {
            validate_str(label, limits)?;
            if samples.len() > limits.max_samples {
                return Err(PresentationError::TooManySamples);
            }
        }
        Component::Action {
            operation, label, ..
        } => {
            validate_str(operation.name.as_str(), limits)?;
            validate_str(operation.version.as_str(), limits)?;
            validate_str(label, limits)?;
        }
        Component::Form {
            operation,
            submit_label,
            fields,
        } => {
            validate_str(operation.name.as_str(), limits)?;
            validate_str(operation.version.as_str(), limits)?;
            validate_str(submit_label, limits)?;
            check_len(fields.len(), limits)?;
            for field in fields {
                validate_str(&field.name, limits)?;
                validate_str(&field.label, limits)?;
            }
        }
        Component::Artifact {
            artifact_id,
            mime_type,
            name,
            alt,
        } => {
            validate_str(artifact_id.as_str(), limits)?;
            for value in [mime_type, name, alt].into_iter().flatten() {
                validate_str(value, limits)?;
            }
        }
        // Nothing to bound beyond the node it already consumed: the payload of
        // an unknown component was dropped at decode time.
        Component::Unknown => {}
    }
    Ok(())
}

fn check_len(len: usize, limits: &PresentationLimits) -> Result<(), PresentationError> {
    if len > limits.max_items {
        return Err(PresentationError::TooManyItems);
    }
    Ok(())
}
