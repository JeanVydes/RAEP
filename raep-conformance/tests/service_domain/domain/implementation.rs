//! Domain implementation for the service vocabulary.
use super::*;

impl Domain for ServiceDomain {
    fn identity() -> Result<DomainIdentity, IdentifierError> {
        Ok(DomainIdentity::new(
            ExtensionName::new("raep.test.service")?,
            ContractVersion::new("1")?,
        ))
    }

    fn compatible_with(peer: &DomainIdentity) -> bool {
        let Ok(local) = Self::identity() else {
            return false;
        };
        peer == &local
    }

    type Agent = ServiceFront;
    type AgentId = String;
    type Resource = ServiceResource;
    type ResourceKind = ServiceResourceKind;
    type SessionTarget = ServiceRequest;

    type MessageId = String;
    type Message = ServiceMessage;
    type MessageEvent = ServiceProgress;
    type Content = ServiceDocument;
    type ContentPart = ServiceFragment;

    type ToolCallId = ();
    type ToolCall = ();
    type ToolProgress = ();
    type ToolResult = ();

    type Reasoning = ();
    type Usage = ();
    type Activity = ServiceActivity;

    type InteractionRequest = ServiceChallenge;
    type InteractionAnswer = ServiceDecision;
    type Presentation = ServiceWidget;

    fn agent_id(agent: &Self::Agent) -> &Self::AgentId {
        &agent.service
    }

    fn resource_kind(resource: &Self::Resource) -> Self::ResourceKind {
        match resource {
            ServiceResource::Service(_) => ServiceResourceKind::Service,
            ServiceResource::Ticket(_) => ServiceResourceKind::Ticket,
        }
    }

    fn session_target_resource(target: &Self::SessionTarget) -> ResourceRef<Self::Resource> {
        ResourceRef::Domain(ServiceResource::Service(target.service.clone()))
    }

    fn message_resource_references(message: &Self::Message) -> Vec<ResourceRef<Self::Resource>> {
        message
            .fragments
            .iter()
            .filter_map(|fragment| fragment.reference.clone())
            .collect()
    }

    fn content_resource_references(content: &Self::Content) -> Vec<ResourceRef<Self::Resource>> {
        content
            .fragments
            .iter()
            .filter_map(|fragment| fragment.reference.clone())
            .collect()
    }

    fn content_part_resource_references(
        part: &Self::ContentPart,
    ) -> Vec<ResourceRef<Self::Resource>> {
        part.reference.iter().cloned().collect()
    }

    fn interaction_answer_resource_references(
        answer: &Self::InteractionAnswer,
    ) -> Vec<ResourceRef<Self::Resource>> {
        answer.resource.iter().cloned().collect()
    }

    fn message_supported(_message: &Self::Message, _negotiated: &CapabilitySet) -> bool {
        true
    }

    fn content_supported(_content: &Self::Content, _negotiated: &CapabilitySet) -> bool {
        true
    }

    fn content_part_supported(_part: &Self::ContentPart, _negotiated: &CapabilitySet) -> bool {
        true
    }

    fn interaction_request_supported(
        _request: &Self::InteractionRequest,
        _negotiated: &CapabilitySet,
    ) -> bool {
        true
    }

    fn interaction_answer_supported(
        _answer: &Self::InteractionAnswer,
        _negotiated: &CapabilitySet,
    ) -> bool {
        true
    }

    fn interaction_answer_route(answer: &Self::InteractionAnswer) -> InteractionRoute {
        if answer.client_tools {
            InteractionRoute::ClientTools
        } else {
            InteractionRoute::Application
        }
    }
}
