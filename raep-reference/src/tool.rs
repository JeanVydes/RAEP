//! Reference tool and reasoning vocabulary.
use crate::{Content, ToolCallId, ToolName};
use raep_types::ProtocolError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Public view of a tool request with host-specific arguments.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ToolCall {
    /// Stable identifier within its typed domain.
    pub id: ToolCallId,
    /// Case-sensitive public name.
    pub name: ToolName,
    /// Host-defined public tool arguments, not an instruction to execute.
    pub arguments: serde_json::Value,
}

/// Public tool progress.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ToolProgress {
    /// Stable identifier within its typed domain.
    pub id: ToolCallId,
    /// Public description of progress.
    pub detail: String,
}

/// A result for one prior call.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ToolSettlement {
    /// Stable identifier within its typed domain.
    pub id: ToolCallId,
    /// Final success or failure, not an approval decision.
    pub result: ToolResult,
}

/// A tool result, separate from approval.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ToolResult {
    /// Success variant.
    Success(Content),
    /// Failed variant.
    Failed(ProtocolError),
}

/// Only content explicitly exposed by the host.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Reasoning {
    /// Visible variant.
    Visible(String),
    /// Summary variant.
    Summary(String),
}
