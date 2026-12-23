//! Reference agent activity vocabulary.
use raep_types::ExtensionName;
use serde::{Deserialize, Serialize};

/// One kind of observable work.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ActivityKind {
    /// Generating content.
    Generating,
    /// Exposed reasoning.
    Reasoning,
    /// Executing a tool.
    ToolExecution,
    /// Waiting on a consumer response.
    AwaitingInteraction,
    /// Host-specific named activity.
    Extension(ExtensionName),
}

/// One activity occurrence.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Activity {
    /// What is happening.
    pub kind: ActivityKind,
    /// Correlating detail, for example a tool call id.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}
