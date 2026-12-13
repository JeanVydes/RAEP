#![warn(missing_docs)]

//! Semantic presentation: views a service exposes without knowing which
//! client renders them.
//!
//! A view is data, never executable code. A client renders what it knows,
//! falls back for what it does not, and can always invoke an authorized
//! operation even if it renders nothing. Every collection and string is
//! bounded, and validation rejects a view that exceeds a bound instead of
//! truncating it silently.
//!
//! Decoding a view from the wire goes through [`ValidatedView::from_json`] or
//! [`ValidatedView::from_bytes`] with the limits the deployment negotiated:
//! [`View`] deliberately has no `Deserialize`, because a decode without those
//! limits would silently substitute a default policy.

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

/// The smallest useful vocabulary of semantic components.
///
/// The vocabulary is open on the wire: a client that meets a component kind it
/// does not know decodes it as [`Component::Unknown`] instead of failing the
/// whole view, so the view's `fallback` stays reachable exactly when it is
/// needed. An unknown component renders nothing on its own and never carries
/// authority.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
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
        operation: crate::OperationContractId,
        /// Button label.
        label: String,
        /// Whether the client may invoke it.
        enabled: bool,
    },
    /// A form bound to one discoverable operation.
    Form {
        /// Operation identity the form submits.
        operation: crate::OperationContractId,
        /// Submit label.
        submit_label: String,
        /// Fields, typed by a small schema.
        fields: Vec<FormField>,
    },
    /// A reference to an artifact.
    Artifact {
        /// Opaque artifact reference.
        artifact_id: crate::ResourceId,
        /// MIME type when known.
        mime_type: Option<String>,
        /// Display name.
        name: Option<String>,
        /// Human-readable alternative.
        alt: Option<String>,
    },
    /// A component kind this client does not know.
    ///
    /// Decoded from any `kind` outside the vocabulary above. Its remaining
    /// fields are dropped: unknown content is never interpreted, and a client
    /// renders the view's `fallback` instead.
    #[serde(other)]
    Unknown,
}

/// Status severity.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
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
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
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
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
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
///
/// Raw wire projection; require [ValidatedView] before rendering under negotiated limits.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct View {
    /// View identity, stable across revisions.
    pub id: crate::ViewId,
    /// Resource the view presents.
    pub resource: crate::ResourceRef,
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

/// A view that satisfied explicit limits when it was decoded.
///
/// The limits are supplied at the boundary because only the deployment knows
/// them: [`PresentationLimits::default`] documents a typical profile, not a
/// negotiated policy. Decode with [`ValidatedView::from_json`] or
/// [`ValidatedView::from_bytes`]; the inner [`View`] is then safe to render.
///
/// The type deliberately has no `Deserialize`: decoding without the limits a
/// deployment negotiated would silently substitute the default profile.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(transparent)]
pub struct ValidatedView(View);

impl ValidatedView {
    /// Exact contract references to check against the authorized catalog.
    /// Includes forms and actions nested inside containers or the fallback;
    /// all target this view's resource. Work is bounded by validation.
    pub fn operations(&self) -> Vec<&crate::OperationContractId> {
        let mut operations = Vec::new();
        let mut pending = vec![&self.0.root];
        pending.extend(self.0.fallback.as_deref());
        while let Some(node) = pending.pop() {
            match node {
                Component::Action { operation, .. } | Component::Form { operation, .. } => {
                    operations.push(operation);
                }
                Component::Group { children, .. }
                | Component::List {
                    items: children, ..
                } => {
                    pending.extend(children);
                }
                Component::Properties { entries } => {
                    pending.extend(entries.iter().map(|(_, value)| value));
                }
                Component::Table { rows, .. } => pending.extend(rows.iter().flatten()),
                Component::Text { .. }
                | Component::Markdown { .. }
                | Component::Progress { .. }
                | Component::Status { .. }
                | Component::Metric { .. }
                | Component::Series { .. }
                | Component::Artifact { .. }
                | Component::Unknown => {}
            }
        }
        operations
    }

    /// Validates an already-constructed view under explicit limits.
    ///
    /// # Errors
    ///
    /// Returns [`PresentationError`] describing the first violated bound.
    pub fn new(view: View, limits: &PresentationLimits) -> Result<Self, PresentationError> {
        view.validate(limits)?;
        Ok(Self(view))
    }

    /// Decodes and validates a JSON view under explicit limits.
    ///
    /// # Errors
    ///
    /// Returns [`PresentationError::Invalid`] when the document does not
    /// decode, and the bound error when it decodes but violates a limit.
    pub fn from_json(
        document: &str,
        limits: &PresentationLimits,
    ) -> Result<Self, PresentationError> {
        Self::from_bytes(document.as_bytes(), limits)
    }

    /// Decodes and validates a JSON view under explicit limits.
    ///
    /// The document is rejected before decoding when it already exceeds
    /// `max_bytes`.
    ///
    /// # Errors
    ///
    /// Returns [`PresentationError::Invalid`] when the document does not
    /// decode, and the bound error when it decodes but violates a limit.
    pub fn from_bytes(
        document: &[u8],
        limits: &PresentationLimits,
    ) -> Result<Self, PresentationError> {
        if document.len() > limits.max_bytes {
            return Err(PresentationError::TooLarge {
                bytes: document.len(),
            });
        }
        let raw: View =
            serde_json::from_slice(document).map_err(|error| PresentationError::Invalid {
                reason: error.to_string(),
            })?;
        Self::new(raw, limits)
    }

    /// Returns the validated view.
    pub fn as_view(&self) -> &View {
        &self.0
    }

    /// Consumes the wrapper and returns the validated view.
    pub fn into_view(self) -> View {
        self.0
    }
}

/// What a client knows about one view at a given revision.
///
/// A view is revisioned: a client discards a view whose revision it has already
/// passed, and a request that names an old revision is answered with the current
/// one so the client can resynchronize instead of mixing two snapshots.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum ViewOutcome {
    /// The current view.
    Current {
        /// The validated view, boxed so one large view does not size every
        /// outcome.
        view: Box<ValidatedView>,
    },
    /// The client already holds this revision or a newer one.
    NotModified {
        /// Revision the client holds.
        revision: u64,
    },
    /// There is no view for the resource.
    NotFound,
    /// The requested revision is older than what the runtime retains.
    StaleRevision {
        /// Oldest retained revision.
        oldest: u64,
        /// Current revision.
        current: u64,
    },
    /// The runtime cannot serve presentation right now.
    Unavailable {
        /// Whether the client may retry.
        retryable: bool,
    },
}

impl ViewOutcome {
    /// Returns whether the outcome ends the exchange without a new view.
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            Self::NotModified { .. } | Self::NotFound | Self::StaleRevision { .. }
        )
    }
}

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
