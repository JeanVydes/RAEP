//! Reference semantic presentation vocabulary (a deliberately rich UI-like
//! vocabulary used only by this example domain, never interpreted by RAEP).
mod validation;
use raep_types::OperationContractId;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// The smallest useful vocabulary of semantic components.
///
/// The vocabulary is open on the wire: a client that meets a component kind it
/// does not know decodes it as [`Component::Unknown`] instead of failing the
/// whole view, so the view's `fallback` stays reachable exactly when it is
/// needed. An unknown component renders nothing on its own and never carries
/// authority.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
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
        operation: OperationContractId,
        /// Button label.
        label: String,
        /// Whether the client may invoke it.
        enabled: bool,
    },
    /// A form bound to one discoverable operation.
    Form {
        /// Operation identity the form submits.
        operation: OperationContractId,
        /// Submit label.
        submit_label: String,
        /// Fields, typed by a small schema.
        fields: Vec<FormField>,
    },
    /// A reference to an artifact.
    Artifact {
        /// Opaque artifact reference.
        artifact_id: raep_types::ResourceId,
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
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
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
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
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
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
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

impl raep_types::PresentationVocabulary for Component {
    type Resource = crate::ReferenceResource;

    fn validate(
        &self,
        limits: &raep_types::PresentationLimits,
        budget: &mut raep_types::PresentationBudget,
    ) -> Result<(), raep_types::PresentationError> {
        validation::validate_component(self, limits, 1, budget)
    }

    fn operations(
        &self,
        default_resource: &crate::ResourceRef,
    ) -> Vec<raep_types::OperationReference<crate::ReferenceResource>> {
        validation::operations(self, default_resource)
    }
}
