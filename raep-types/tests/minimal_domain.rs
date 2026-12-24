#![cfg(test)]
//! Minimal domain proof: no AI vocabulary or presentation components.
use raep_types::*;
use serde::{Deserialize, Serialize};

struct MinimalDomain;

#[derive(Clone, PartialEq, Serialize, Deserialize)]
struct MinimalInteraction;

impl InteractionChallenge for MinimalInteraction {
    type Answer = ();
    fn route(&self) -> InteractionRoute {
        InteractionRoute::Application
    }
    fn accepts(&self, _answer: &Self::Answer) -> bool {
        true
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
struct MinimalPresentation {
    operations: usize,
}

impl PresentationVocabulary for MinimalPresentation {
    type Resource = ();
    fn validate(
        &self,
        _limits: &PresentationLimits,
        budget: &mut PresentationBudget,
    ) -> Result<(), PresentationError> {
        budget.charge(1)
    }
    fn operations(
        &self,
        default_resource: &ResourceRef<Self::Resource>,
    ) -> Vec<OperationReference<Self::Resource>> {
        let reference = OperationReference {
            contract: OperationContractId {
                name: ExtensionName::new("raep.test.action").unwrap(),
                version: ContractVersion::new("1").unwrap(),
            },
            resource: default_resource.clone(),
        };
        vec![reference; self.operations]
    }
}

impl Domain for MinimalDomain {
    fn identity() -> Result<DomainIdentity, IdentifierError> {
        Ok(DomainIdentity::new(
            ExtensionName::new("raep.test.minimal")?,
            ContractVersion::new("1")?,
        ))
    }
    fn compatible_with(peer: &DomainIdentity) -> bool {
        let Ok(local) = Self::identity() else {
            return false;
        };
        peer == &local
    }
    type Agent = ();
    type AgentId = ();
    type Resource = ();
    type ResourceKind = ();
    type SessionTarget = ();
    type MessageId = ();
    type Message = ();
    type MessageEvent = ();
    type Content = ();
    type ContentPart = ();
    type ToolCallId = ();
    type ToolCall = ();
    type ToolProgress = ();
    type ToolResult = ();
    type Reasoning = ();
    type Usage = ();
    type Activity = ();
    type InteractionRequest = MinimalInteraction;
    type InteractionAnswer = ();
    type Presentation = MinimalPresentation;

    fn agent_id(_agent: &()) -> &() {
        &()
    }
    fn resource_kind(_resource: &()) {}
    fn session_target_resource(_target: &()) -> ResourceRef<()> {
        ResourceRef::Server
    }
    fn message_resource_references(_message: &()) -> Vec<ResourceRef<()>> {
        Vec::new()
    }
    fn content_resource_references(_content: &()) -> Vec<ResourceRef<()>> {
        Vec::new()
    }
    fn content_part_resource_references(_part: &()) -> Vec<ResourceRef<()>> {
        Vec::new()
    }
    fn interaction_answer_resource_references(_answer: &()) -> Vec<ResourceRef<()>> {
        Vec::new()
    }
    fn message_supported(_message: &(), _negotiated: &CapabilitySet) -> bool {
        true
    }
    fn content_supported(_content: &(), _negotiated: &CapabilitySet) -> bool {
        true
    }
    fn content_part_supported(_part: &(), _negotiated: &CapabilitySet) -> bool {
        true
    }
    fn interaction_request_supported(
        _request: &MinimalInteraction,
        _negotiated: &CapabilitySet,
    ) -> bool {
        true
    }
    fn interaction_answer_supported(_answer: &(), _negotiated: &CapabilitySet) -> bool {
        true
    }
    fn interaction_answer_route(_answer: &()) -> InteractionRoute {
        InteractionRoute::Application
    }
}

#[test]
fn a_minimal_domain_uses_no_ai_vocabulary_and_no_presentation_components() {
    let view = View::<MinimalDomain> {
        id: ViewId::generate(),
        resource: ResourceRef::Session(SessionId::generate()),
        revision: 1,
        title: None,
        accessible_label: None,
        root: MinimalPresentation { operations: 0 },
        metadata: Default::default(),
        fallback: None,
    };
    let validated =
        ValidatedView::<MinimalDomain>::new(view.clone(), &PresentationLimits::default()).unwrap();
    assert!(validated.operations().is_empty());
    let frame = Frame::<MinimalDomain>::Response(Envelope::new(
        FrameId::generate(),
        1,
        Correlation {
            request: FrameId::generate(),
        },
        Response::Presentation(view),
    ));
    assert_eq!(
        serde_json::to_value(&frame).unwrap()["message"]["type"],
        "response.presentation"
    );
    let event = Event::<MinimalDomain>::Usage(Observed {
        execution: ExecutionId::generate(),
        value: (),
    });
    let encoded = serde_json::to_value(&event).unwrap();
    assert_eq!(encoded["type"], "event.usage");
    let decoded: Event<MinimalDomain> = serde_json::from_value(encoded).unwrap();
    assert_eq!(decoded, event);
}

#[test]
fn operation_reference_cardinality_is_bounded_by_max_nodes() {
    let view = View::<MinimalDomain> {
        id: ViewId::generate(),
        resource: ResourceRef::Session(SessionId::generate()),
        revision: 1,
        title: None,
        accessible_label: None,
        root: MinimalPresentation { operations: 3 },
        metadata: Default::default(),
        fallback: None,
    };
    let limits = PresentationLimits {
        max_nodes: 2,
        ..PresentationLimits::default()
    };
    assert!(matches!(
        ValidatedView::<MinimalDomain>::new(view, &limits),
        Err(PresentationError::TooManyNodes)
    ));
}
