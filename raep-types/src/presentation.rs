#![warn(missing_docs)]

//! Semantic presentation: views a service exposes without knowing which
//! client renders them.
//!
//! A view is data, never executable code. A client renders what it knows,
//! falls back for what it does not, and can always invoke an authorized
//! operation even if it renders nothing. Every collection and string is
//! bounded, and validation rejects a view that exceeds a bound instead of
//! truncating it silently.

use serde::{Deserialize, Serialize};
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
}

impl Default for PresentationLimits {
    fn default() -> Self {
        Self {
            max_depth: 16,
            max_nodes: 4096,
            max_string_chars: 16 * 1024,
            max_items: 1024,
            max_samples: 4096,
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
}

/// The smallest useful vocabulary of semantic components.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Component {
    /// Plain text.
    Text {
        /// The text.
        text: String,
    },
    /// Markdown source.
    Markdown {
        /// Markdown text.
        text: String,
    },
    /// Labelled properties.
    Properties {
        /// Ordered property entries.
        entries: Vec<(String, Component)>,
    },
    /// An ordered list.
    List {
        /// Items.
        items: Vec<Component>,
        /// Whether the list is ordered.
        ordered: bool,
    },
    /// A table.
    Table {
        /// Column headers.
        columns: Vec<String>,
        /// Rows of cells.
        rows: Vec<Vec<Component>>,
    },
    /// A progress value.
    Progress {
        /// Completed amount.
        value: f64,
        /// Total amount.
        total: f64,
        /// Optional label.
        label: Option<String>,
    },
    /// A status indicator.
    Status {
        /// Machine-readable level.
        level: StatusLevel,
        /// Human-readable text.
        text: String,
    },
    /// One numeric metric.
    Metric {
        /// Metric name.
        name: String,
        /// Current value.
        value: f64,
        /// Optional unit.
        unit: Option<String>,
    },
    /// A numeric series.
    Series {
        /// Series label.
        label: String,
        /// Samples in time order.
        samples: Vec<f64>,
    },
    /// A group of components.
    Group {
        /// Group title.
        title: Option<String>,
        /// Children.
        children: Vec<Component>,
    },
    /// A user-gesture button bound to a discoverable operation.
    Action {
        /// Operation identity the action invokes.
        operation: String,
        /// Button label.
        label: String,
        /// Whether the client may invoke it.
        enabled: bool,
    },
    /// A form bound to one discoverable operation.
    Form {
        /// Operation identity the form submits.
        operation: String,
        /// Submit label.
        submit_label: String,
        /// Fields, typed by a small schema.
        fields: Vec<FormField>,
    },
    /// A reference to an artifact.
    Artifact {
        /// Opaque artifact reference.
        artifact_id: String,
        /// MIME type when known.
        mime_type: Option<String>,
        /// Display name.
        name: Option<String>,
        /// Human-readable alternative.
        alt: Option<String>,
    },
}

/// Status severity.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StatusLevel {
    /// Ordinary information.
    Info,
    /// Positive outcome.
    Success,
    /// Attention is needed.
    Warning,
    /// A failure.
    Error,
}

/// A typed form field.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FormField {
    /// Field name, passed to the operation.
    pub name: String,
    /// Field label.
    pub label: String,
    /// Value type.
    pub kind: FieldKind,
    /// Whether the field is required.
    pub required: bool,
    /// Initial value.
    pub initial: Option<Value>,
}

/// The value types a form field accepts.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FieldKind {
    /// A string.
    Text,
    /// A boolean.
    Boolean,
    /// An integer.
    Integer,
    /// A number.
    Number,
    /// One of a fixed set of strings.
    Choice,
}

/// One semantic view of a resource.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct View {
    /// View identity, stable across revisions.
    pub id: String,
    /// Resource the view presents.
    pub resource: String,
    /// Revision; a client discards older revisions.
    pub revision: u64,
    /// Human-readable title.
    pub title: Option<String>,
    /// Accessible summary of the whole view.
    pub accessible_label: Option<String>,
    /// Root component.
    pub root: Component,
    /// Metadata the client does not render.
    pub metadata: BTreeMap<String, Value>,
    /// Shown when a client does not support `root`.
    pub fallback: Option<Box<Component>>,
}

impl View {
    /// Validates the view against presentation limits.
    ///
    /// # Errors
    ///
    /// Returns [`PresentationError`] describing the first violated bound.
    pub fn validate(&self, limits: &PresentationLimits) -> Result<(), PresentationError> {
        validate_str(&self.id, limits)?;
        validate_str(&self.resource, limits)?;
        let mut budget = limits.max_nodes;
        validate_component(&self.root, limits, 1, &mut budget)?;
        if let Some(fallback) = &self.fallback {
            validate_component(fallback, limits, 1, &mut budget)?;
        }
        Ok(())
    }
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
    let child_depth = depth + 1;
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
            validate_str(operation, limits)?;
            validate_str(label, limits)?;
        }
        Component::Form {
            operation,
            submit_label,
            fields,
        } => {
            validate_str(operation, limits)?;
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
            validate_str(artifact_id, limits)?;
            for value in [mime_type, name, alt].into_iter().flatten() {
                validate_str(value, limits)?;
            }
        }
    }
    Ok(())
}

fn check_len(len: usize, limits: &PresentationLimits) -> Result<(), PresentationError> {
    if len > limits.max_items {
        return Err(PresentationError::TooManyItems);
    }
    Ok(())
}
