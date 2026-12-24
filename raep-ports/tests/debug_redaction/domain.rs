//! Sensitive domain fixture for redacted diagnostics.
use raep_types::*;
use serde::{Deserialize, Serialize};
use std::fmt;

#[derive(Clone, PartialEq, Eq, Hash, Ord, PartialOrd, Serialize, Deserialize)]
pub(super) struct Secret(pub(super) String);

impl fmt::Debug for Secret {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("DOMAIN-DEBUG-MARKER")
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub(super) struct SecretChallenge;

impl InteractionChallenge for SecretChallenge {
    type Answer = Secret;
    fn route(&self) -> InteractionRoute {
        InteractionRoute::Application
    }
    fn accepts(&self, _answer: &Self::Answer) -> bool {
        true
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub(super) struct SecretPresentation;

impl PresentationVocabulary for SecretPresentation {
    type Resource = Secret;

    fn validate(
        &self,
        _limits: &PresentationLimits,
        budget: &mut PresentationBudget,
    ) -> Result<(), PresentationError> {
        budget.charge(1)
    }

    fn operations(
        &self,
        _default_resource: &ResourceRef<Self::Resource>,
    ) -> Vec<OperationReference<Self::Resource>> {
        vec![OperationReference {
            contract: OperationContractId {
                name: ExtensionName::new("secret.action").unwrap(),
                version: ContractVersion::new("1").unwrap(),
            },
            resource: ResourceRef::Domain(Secret("OPERATION-TARGET-SECRET".into())),
        }]
    }
}

pub(super) struct SecretDomain;

impl Domain for SecretDomain {
    fn identity() -> Result<DomainIdentity, IdentifierError> {
        Ok(DomainIdentity::new(
            ExtensionName::new("raep.test.secret")?,
            ContractVersion::new("1")?,
        ))
    }
    fn compatible_with(peer: &DomainIdentity) -> bool {
        Self::identity().is_ok_and(|local| peer == &local)
    }

    type Agent = Secret;
    type AgentId = Secret;
    type Resource = Secret;
    type ResourceKind = Secret;
    type SessionTarget = Secret;
    type MessageId = Secret;
    type Message = Secret;
    type MessageEvent = Secret;
    type Content = Secret;
    type ContentPart = Secret;
    type ToolCallId = Secret;
    type ToolCall = Secret;
    type ToolProgress = Secret;
    type ToolResult = Secret;
    type Reasoning = Secret;
    type Usage = Secret;
    type Activity = Secret;
    type InteractionRequest = SecretChallenge;
    type InteractionAnswer = Secret;
    type Presentation = SecretPresentation;

    fn agent_id(agent: &Self::Agent) -> &Self::AgentId {
        agent
    }
    fn resource_kind(resource: &Self::Resource) -> Self::ResourceKind {
        resource.clone()
    }
    fn session_target_resource(target: &Self::SessionTarget) -> ResourceRef<Self::Resource> {
        ResourceRef::Domain(target.clone())
    }
    fn message_resource_references(_: &Self::Message) -> Vec<ResourceRef<Self::Resource>> {
        vec![ResourceRef::Domain(Secret("RESOURCE-REF-SECRET".into()))]
    }
    fn content_resource_references(_: &Self::Content) -> Vec<ResourceRef<Self::Resource>> {
        vec![ResourceRef::Domain(Secret("RESOURCE-REF-SECRET".into()))]
    }
    fn content_part_resource_references(_: &Self::ContentPart) -> Vec<ResourceRef<Self::Resource>> {
        vec![ResourceRef::Domain(Secret("RESOURCE-REF-SECRET".into()))]
    }
    fn interaction_answer_resource_references(
        _: &Self::InteractionAnswer,
    ) -> Vec<ResourceRef<Self::Resource>> {
        vec![ResourceRef::Domain(Secret("RESOURCE-REF-SECRET".into()))]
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

pub(super) fn resource() -> ResourceRef<Secret> {
    ResourceRef::Domain(Secret("RESOURCE-SECRET".into()))
}
