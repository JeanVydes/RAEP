//! A defective domain cannot be repaired by RAEP's opaque-type boundary;
//! the extraction obligation and its consequence are explicit and tested.
use crate::effects::request_resources;
use raep_reference::{
    Content, ContentPart, Message, MessageId, ReferenceDomain, ReferenceResource,
};
use raep_types as rt;
use raep_types::Domain;

struct DefectiveDomain;

impl Domain for DefectiveDomain {
    fn identity() -> Result<rt::DomainIdentity, rt::IdentifierError> {
        ReferenceDomain::identity()
    }
    fn compatible_with(peer: &rt::DomainIdentity) -> bool {
        ReferenceDomain::compatible_with(peer)
    }

    type Agent = <ReferenceDomain as Domain>::Agent;
    type AgentId = <ReferenceDomain as Domain>::AgentId;
    type Resource = <ReferenceDomain as Domain>::Resource;
    type ResourceKind = <ReferenceDomain as Domain>::ResourceKind;
    type SessionTarget = <ReferenceDomain as Domain>::SessionTarget;
    type MessageId = <ReferenceDomain as Domain>::MessageId;
    type Message = <ReferenceDomain as Domain>::Message;
    type MessageEvent = <ReferenceDomain as Domain>::MessageEvent;
    type Content = <ReferenceDomain as Domain>::Content;
    type ContentPart = <ReferenceDomain as Domain>::ContentPart;
    type ToolCallId = <ReferenceDomain as Domain>::ToolCallId;
    type ToolCall = <ReferenceDomain as Domain>::ToolCall;
    type ToolProgress = <ReferenceDomain as Domain>::ToolProgress;
    type ToolResult = <ReferenceDomain as Domain>::ToolResult;
    type Reasoning = <ReferenceDomain as Domain>::Reasoning;
    type Usage = <ReferenceDomain as Domain>::Usage;
    type Activity = <ReferenceDomain as Domain>::Activity;
    type InteractionRequest = <ReferenceDomain as Domain>::InteractionRequest;
    type InteractionAnswer = <ReferenceDomain as Domain>::InteractionAnswer;
    type Presentation = <ReferenceDomain as Domain>::Presentation;

    fn agent_id(agent: &Self::Agent) -> &Self::AgentId {
        ReferenceDomain::agent_id(agent)
    }
    fn resource_kind(resource: &Self::Resource) -> Self::ResourceKind {
        ReferenceDomain::resource_kind(resource)
    }
    fn session_target_resource(target: &Self::SessionTarget) -> rt::ResourceRef<Self::Resource> {
        ReferenceDomain::session_target_resource(target)
    }
    fn message_resource_references(_: &Self::Message) -> Vec<rt::ResourceRef<Self::Resource>> {
        Vec::new() // Deliberately omits every nested resource reference.
    }
    fn content_resource_references(
        content: &Self::Content,
    ) -> Vec<rt::ResourceRef<Self::Resource>> {
        ReferenceDomain::content_resource_references(content)
    }
    fn content_part_resource_references(
        part: &Self::ContentPart,
    ) -> Vec<rt::ResourceRef<Self::Resource>> {
        ReferenceDomain::content_part_resource_references(part)
    }
    fn interaction_answer_resource_references(
        answer: &Self::InteractionAnswer,
    ) -> Vec<rt::ResourceRef<Self::Resource>> {
        ReferenceDomain::interaction_answer_resource_references(answer)
    }
    fn message_supported(message: &Self::Message, negotiated: &rt::CapabilitySet) -> bool {
        ReferenceDomain::message_supported(message, negotiated)
    }
    fn content_supported(content: &Self::Content, negotiated: &rt::CapabilitySet) -> bool {
        ReferenceDomain::content_supported(content, negotiated)
    }
    fn content_part_supported(part: &Self::ContentPart, negotiated: &rt::CapabilitySet) -> bool {
        ReferenceDomain::content_part_supported(part, negotiated)
    }
    fn interaction_request_supported(
        request: &Self::InteractionRequest,
        negotiated: &rt::CapabilitySet,
    ) -> bool {
        ReferenceDomain::interaction_request_supported(request, negotiated)
    }
    fn interaction_answer_supported(
        answer: &Self::InteractionAnswer,
        negotiated: &rt::CapabilitySet,
    ) -> bool {
        ReferenceDomain::interaction_answer_supported(answer, negotiated)
    }
    fn interaction_answer_route(answer: &Self::InteractionAnswer) -> rt::InteractionRoute {
        ReferenceDomain::interaction_answer_route(answer)
    }
}

#[test]
fn an_omitted_domain_reference_is_not_discoverable_by_raep() {
    let hidden = rt::ResourceRef::Domain(ReferenceResource::Message(
        MessageId::new("hidden").unwrap(),
    ));
    let reference_message = Message {
        id: MessageId::generate(),
        content: Content::new(vec![ContentPart::File(hidden.clone())]).unwrap(),
    };
    let reference_request = rt::Request::<ReferenceDomain>::Submit(rt::SubmitRequest {
        attachment: rt::AttachmentId::generate(),
        invocation: rt::InvocationId::generate(),
        message: reference_message.clone(),
    });
    assert_eq!(request_resources(&reference_request), vec![hidden]);

    let defective_request = rt::Request::<DefectiveDomain>::Submit(rt::SubmitRequest {
        attachment: rt::AttachmentId::generate(),
        invocation: rt::InvocationId::generate(),
        message: reference_message,
    });
    // RAEP authorizes exactly what the installed Domain reports. This defective
    // Domain omits the File target, so RAEP cannot see it; the host/domain
    // contract, not the protocol, is the failing party.
    assert!(request_resources(&defective_request).is_empty());
}
