#![cfg(test)]
//! The domain contract must not impose unrelated derives on the marker type or
//! on associated values.
use raep_types::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

struct BareDomain;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
struct NoPresentation;

impl PresentationVocabulary for NoPresentation {
    type Resource = String;
    fn validate(
        &self,
        _limits: &PresentationLimits,
        _budget: &mut PresentationBudget,
    ) -> Result<(), PresentationError> {
        Ok(())
    }
    fn operations(
        &self,
        _default_resource: &ResourceRef<Self::Resource>,
    ) -> Vec<OperationReference<Self::Resource>> {
        Vec::new()
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
struct Challenge;

impl InteractionChallenge for Challenge {
    type Answer = String;
    fn route(&self) -> InteractionRoute {
        InteractionRoute::Application
    }
    fn accepts(&self, _answer: &Self::Answer) -> bool {
        true
    }
}

impl Domain for BareDomain {
    fn identity() -> Result<DomainIdentity, IdentifierError> {
        Ok(DomainIdentity::new(
            ExtensionName::new("raep.test.bare")?,
            ContractVersion::new("1")?,
        ))
    }

    fn compatible_with(peer: &DomainIdentity) -> bool {
        let Ok(local) = Self::identity() else {
            return false;
        };
        peer.name == local.name && (peer.version == local.version || peer.version.as_str() == "0")
    }

    type Agent = String;
    type AgentId = String;
    type Resource = String;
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
    type Presentation = NoPresentation;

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

#[test]
fn a_domain_marker_needs_no_clone_debug_partial_eq_eq_or_default() {
    let frame: Frame<BareDomain> = Frame::Control(Envelope::new(
        FrameId::generate(),
        0,
        (),
        Control::Heartbeat(Heartbeat {}),
    ));
    let cloned = frame.clone();
    assert!(cloned == frame);
    assert!(serde_json::to_vec(&frame).is_ok());
    assert!(schemars::schema_for!(Frame<BareDomain>)
        .get("$defs")
        .is_some());

    let view = View {
        id: ViewId::generate(),
        resource: ResourceRef::Session(SessionId::generate()),
        revision: 1,
        title: None,
        accessible_label: None,
        root: NoPresentation,
        metadata: Default::default(),
        fallback: Some(Box::new(NoPresentation)),
    };
    let validated = ValidatedView::<BareDomain>::new(view, &PresentationLimits::default()).unwrap();
    assert!(validated.operations().is_empty());
    assert_eq!(BareDomain::agent_id(&"agent".into()), "agent");
    assert!(Challenge.accepts(&"yes".into()));
}

#[test]
fn domain_identity_models_explicit_version_compatibility() {
    let current = BareDomain::identity().unwrap();
    let previous = DomainIdentity::new(
        ExtensionName::new("raep.test.bare").unwrap(),
        ContractVersion::new("0").unwrap(),
    );
    let future = DomainIdentity::new(
        ExtensionName::new("raep.test.bare").unwrap(),
        ContractVersion::new("2").unwrap(),
    );
    assert_eq!(current.name.as_str(), "raep.test.bare");
    assert_eq!(current.version.as_str(), "1");
    assert!(BareDomain::compatible_with(&current));
    assert!(BareDomain::compatible_with(&previous));
    assert!(!BareDomain::compatible_with(&future));
}
