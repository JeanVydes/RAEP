//! Reference interaction challenges and answers.
use crate::{Content, ToolCall, ToolSettlement};
use raep_types::ExtensionInteraction;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Challenge delivered to an authorized respondent.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum InteractionRequest {
    /// Approval variant.
    Approval(String),
    /// Input variant.
    Input(String),
    /// ClientTool variant.
    ClientTool(ToolCall),
    /// Extension variant.
    Extension(ExtensionInteraction),
}

/// A reply, subject to correlation and authorization.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum InteractionAnswer {
    /// Approval variant.
    Approval(ApprovalDecision),
    /// Input variant.
    Input(Content),
    /// ClientTool variant.
    ClientTool(ToolSettlement),
    /// Extension variant.
    Extension(ExtensionInteraction),
}

/// Decision only, not an authority grant.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ApprovalDecision {
    /// Approve variant.
    Approve,
    /// Deny variant.
    Deny,
}

impl raep_types::InteractionChallenge for InteractionRequest {
    type Answer = InteractionAnswer;

    fn route(&self) -> raep_types::InteractionRoute {
        match self {
            Self::ClientTool(_) => raep_types::InteractionRoute::ClientTools,
            Self::Approval(_) | Self::Input(_) | Self::Extension(_) => {
                raep_types::InteractionRoute::Application
            }
        }
    }

    fn accepts(&self, answer: &InteractionAnswer) -> bool {
        match (self, answer) {
            (Self::Approval(_), InteractionAnswer::Approval(_))
            | (Self::Input(_), InteractionAnswer::Input(_)) => true,
            (Self::ClientTool(call), InteractionAnswer::ClientTool(reply)) => call.id == reply.id,
            (Self::Extension(challenge), InteractionAnswer::Extension(reply)) => {
                challenge.name == reply.name
            }
            _ => false,
        }
    }
}
