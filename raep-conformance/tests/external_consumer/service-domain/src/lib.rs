//! Minimal concrete domain used by the external-consumer dependency test.
use raep_types::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ServiceDomain;

#[derive(Clone, Debug, PartialEq, Eq, Hash, Ord, PartialOrd, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ServiceResource {
    Service(String),
    Ticket(String),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Challenge {
    pub action: String,
}

impl InteractionChallenge for Challenge {
    type Answer = String;
    fn route(&self) -> InteractionRoute {
        InteractionRoute::Application
    }
    fn accepts(&self, answer: &Self::Answer) -> bool {
        self.action == *answer
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Panel {
    pub title: String,
}

impl PresentationVocabulary for Panel {
    type Resource = ServiceResource;
    fn validate(&self, limits: &PresentationLimits) -> Result<(), PresentationError> {
        if self.title.chars().count() > limits.max_string_chars {
            return Err(PresentationError::StringTooLong);
        }
        Ok(())
    }
    fn operations(
        &self,
        _default_resource: &ResourceRef<Self::Resource>,
    ) -> Vec<OperationReference<Self::Resource>> {
        Vec::new()
    }
}

impl Domain for ServiceDomain {
    fn identity() -> Result<DomainIdentity, IdentifierError> {
        Ok(DomainIdentity::new(
            ExtensionName::new("external.service")?,
            ContractVersion::new("1")?,
        ))
    }

    fn compatible_with(peer: &DomainIdentity) -> bool {
        let Ok(local) = Self::identity() else {
            return false;
        };
        peer == &local
    }

    type Agent = String;
    type AgentId = String;
    type Resource = ServiceResource;
    type ResourceKind = String;
    type SessionTarget = String;
    type MessageId = String;
    type Message = String;
    type MessageEvent = String;
    type Content = String;
    type ContentPart = String;
    type ToolCallId = String;
    type ToolCall = String;
    type ToolProgress = String;
    type ToolResult = String;
    type Reasoning = String;
    type Usage = String;
    type Activity = String;
    type InteractionRequest = Challenge;
    type InteractionAnswer = String;
    type Presentation = Panel;

    fn agent_id(agent: &Self::Agent) -> &Self::AgentId {
        agent
    }
    fn resource_kind(_resource: &Self::Resource) -> Self::ResourceKind {
        "service".into()
    }
    fn session_target_resource(target: &Self::SessionTarget) -> ResourceRef<Self::Resource> {
        ResourceRef::Domain(ServiceResource::Service(target.clone()))
    }
    fn message_resource_references(_: &Self::Message) -> Vec<ResourceRef<Self::Resource>> {
        Vec::new()
    }
    fn content_resource_references(_: &Self::Content) -> Vec<ResourceRef<Self::Resource>> {
        Vec::new()
    }
    fn content_part_resource_references(_: &Self::ContentPart) -> Vec<ResourceRef<Self::Resource>> {
        Vec::new()
    }
    fn interaction_answer_resource_references(
        _: &Self::InteractionAnswer,
    ) -> Vec<ResourceRef<Self::Resource>> {
        Vec::new()
    }
    fn message_supported(_: &Self::Message, _: &CapabilitySet) -> bool {
        true
    }
    fn content_supported(_: &Self::Content, _: &CapabilitySet) -> bool {
        true
    }
    fn content_part_supported(_: &Self::ContentPart, _: &CapabilitySet) -> bool {
        true
    }
    fn interaction_request_supported(_: &Self::InteractionRequest, _: &CapabilitySet) -> bool {
        true
    }
    fn interaction_answer_supported(_: &Self::InteractionAnswer, _: &CapabilitySet) -> bool {
        true
    }
    fn interaction_answer_route(_: &Self::InteractionAnswer) -> InteractionRoute {
        InteractionRoute::Application
    }
}
