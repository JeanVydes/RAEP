//! The concrete reference domain used by the example, benchmarks and conformance
//! fixtures. It is deliberately outside `raep-types`: RAEP knows none of it.
use crate::{
    Activity, AgentId, Component, Content, ContentPart, InteractionAnswer, InteractionRequest,
    Message, MessageEvent, MessageId, Reasoning, ToolCall, ToolCallId, ToolProgress, ToolResult,
    UsageObservation,
};
use raep_types::{
    CapabilitySet, ContractVersion, Domain, DomainIdentity, ExtensionName, IdentifierError,
    InteractionRoute, ResourceRef, StandardCapability,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Marker for the reference copy-editing/conversation domain.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReferenceDomain;

/// Reference-domain application resources.
#[derive(
    Clone, Debug, PartialEq, Eq, Hash, Ord, PartialOrd, Serialize, Deserialize, JsonSchema,
)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ReferenceResource {
    /// A reference agent.
    Agent(AgentId),
    /// A reference message.
    Message(MessageId),
}

/// Applicability class of a reference resource.
#[derive(
    Clone, Debug, PartialEq, Eq, Hash, Ord, PartialOrd, Serialize, Deserialize, JsonSchema,
)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ReferenceResourceKind {
    /// Agent resource class.
    Agent,
    /// Message resource class.
    Message,
}

/// Public reference agent projection.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Agent {
    /// Stable identity.
    pub id: AgentId,
    /// Public display name.
    pub name: String,
    /// Optional public summary.
    pub description: Option<String>,
}

/// Resource references in one content part.
fn part_references(part: &ContentPart) -> Vec<ResourceRef<ReferenceResource>> {
    match part {
        ContentPart::File(resource) => vec![resource.clone()],
        ContentPart::Image(media) | ContentPart::Audio(media) | ContentPart::Video(media) => {
            vec![media.resource.clone()]
        }
        ContentPart::Text(_) | ContentPart::Structured(_) | ContentPart::Extension(_) => vec![],
    }
}

/// Resource references in ordered content.
fn content_references(content: &Content) -> Vec<ResourceRef<ReferenceResource>> {
    content
        .as_slice()
        .iter()
        .flat_map(part_references)
        .collect()
}

impl Domain for ReferenceDomain {
    fn identity() -> Result<DomainIdentity, IdentifierError> {
        Ok(DomainIdentity::new(
            ExtensionName::new("raep.reference.agent")?,
            ContractVersion::new("1")?,
        ))
    }

    fn compatible_with(peer: &DomainIdentity) -> bool {
        let Ok(local) = Self::identity() else {
            return false;
        };
        peer == &local
    }

    type Agent = Agent;
    type AgentId = AgentId;
    type Resource = ReferenceResource;
    type ResourceKind = ReferenceResourceKind;
    type SessionTarget = AgentId;

    type MessageId = MessageId;
    type Message = Message;
    type MessageEvent = MessageEvent;
    type Content = Content;
    type ContentPart = ContentPart;

    type ToolCallId = ToolCallId;
    type ToolCall = ToolCall;
    type ToolProgress = ToolProgress;
    type ToolResult = ToolResult;

    type Reasoning = Reasoning;
    type Usage = UsageObservation;
    type Activity = Activity;

    type InteractionRequest = InteractionRequest;
    type InteractionAnswer = InteractionAnswer;
    type Presentation = Component;

    fn agent_id(agent: &Self::Agent) -> &Self::AgentId {
        &agent.id
    }

    fn resource_kind(resource: &Self::Resource) -> Self::ResourceKind {
        match resource {
            ReferenceResource::Agent(_) => ReferenceResourceKind::Agent,
            ReferenceResource::Message(_) => ReferenceResourceKind::Message,
        }
    }

    fn session_target_resource(target: &Self::SessionTarget) -> ResourceRef<Self::Resource> {
        ResourceRef::Domain(ReferenceResource::Agent(target.clone()))
    }

    fn message_resource_references(message: &Self::Message) -> Vec<ResourceRef<Self::Resource>> {
        content_references(&message.content)
    }

    fn content_resource_references(content: &Self::Content) -> Vec<ResourceRef<Self::Resource>> {
        content_references(content)
    }

    fn content_part_resource_references(
        part: &Self::ContentPart,
    ) -> Vec<ResourceRef<Self::Resource>> {
        part_references(part)
    }

    fn interaction_answer_resource_references(
        answer: &Self::InteractionAnswer,
    ) -> Vec<ResourceRef<Self::Resource>> {
        match answer {
            InteractionAnswer::Input(content) => content_references(content),
            InteractionAnswer::ClientTool(settlement) => match &settlement.result {
                ToolResult::Success(content) => content_references(content),
                ToolResult::Failed(_) => vec![],
            },
            InteractionAnswer::Approval(_) | InteractionAnswer::Extension(_) => vec![],
        }
    }

    fn message_supported(message: &Self::Message, negotiated: &CapabilitySet) -> bool {
        Self::content_supported(&message.content, negotiated)
    }

    fn content_supported(content: &Self::Content, negotiated: &CapabilitySet) -> bool {
        content
            .as_slice()
            .iter()
            .all(|part| Self::content_part_supported(part, negotiated))
    }

    fn content_part_supported(part: &Self::ContentPart, negotiated: &CapabilitySet) -> bool {
        match part {
            ContentPart::Extension(extension) => negotiated.contains_extension(&extension.name),
            ContentPart::Text(_)
            | ContentPart::Image(_)
            | ContentPart::Audio(_)
            | ContentPart::Video(_)
            | ContentPart::File(_)
            | ContentPart::Structured(_) => true,
        }
    }

    fn interaction_request_supported(
        request: &Self::InteractionRequest,
        negotiated: &CapabilitySet,
    ) -> bool {
        match request {
            InteractionRequest::ClientTool(_) => {
                negotiated.contains(StandardCapability::ClientTools)
            }
            InteractionRequest::Extension(extension) => {
                negotiated.contains_extension(&extension.name)
            }
            InteractionRequest::Approval(_) | InteractionRequest::Input(_) => true,
        }
    }

    fn interaction_answer_supported(
        answer: &Self::InteractionAnswer,
        negotiated: &CapabilitySet,
    ) -> bool {
        match answer {
            InteractionAnswer::ClientTool(settlement) => {
                negotiated.contains(StandardCapability::ClientTools)
                    && match &settlement.result {
                        ToolResult::Success(content) => {
                            Self::content_supported(content, negotiated)
                        }
                        ToolResult::Failed(_) => true,
                    }
            }
            InteractionAnswer::Extension(extension) => {
                negotiated.contains_extension(&extension.name)
            }
            InteractionAnswer::Input(content) => Self::content_supported(content, negotiated),
            InteractionAnswer::Approval(_) => true,
        }
    }

    fn interaction_answer_route(answer: &Self::InteractionAnswer) -> InteractionRoute {
        match answer {
            InteractionAnswer::ClientTool(_) => InteractionRoute::ClientTools,
            InteractionAnswer::Approval(_)
            | InteractionAnswer::Input(_)
            | InteractionAnswer::Extension(_) => InteractionRoute::Application,
        }
    }
}
