//! Domain version separation in fingerprints and persisted state.
use super::*;
use raep_core::OperationKey;
use raep_ports::JournalEntry;
use raep_server::idempotency::request_fingerprint;

struct ServiceV2;

impl Domain for ServiceV2 {
    fn identity() -> Result<DomainIdentity, IdentifierError> {
        Ok(DomainIdentity::new(
            ExtensionName::new("raep.test.service")?,
            ContractVersion::new("2")?,
        ))
    }
    fn compatible_with(peer: &DomainIdentity) -> bool {
        let Ok(local) = Self::identity() else {
            return false;
        };
        peer.name == local.name && (peer.version == local.version || peer.version.as_str() == "1")
    }

    type Agent = <ServiceDomain as Domain>::Agent;
    type AgentId = <ServiceDomain as Domain>::AgentId;
    type Resource = <ServiceDomain as Domain>::Resource;
    type ResourceKind = <ServiceDomain as Domain>::ResourceKind;
    type SessionTarget = <ServiceDomain as Domain>::SessionTarget;
    type MessageId = <ServiceDomain as Domain>::MessageId;
    type Message = <ServiceDomain as Domain>::Message;
    type MessageEvent = <ServiceDomain as Domain>::MessageEvent;
    type Content = <ServiceDomain as Domain>::Content;
    type ContentPart = <ServiceDomain as Domain>::ContentPart;
    type ToolCallId = <ServiceDomain as Domain>::ToolCallId;
    type ToolCall = <ServiceDomain as Domain>::ToolCall;
    type ToolProgress = <ServiceDomain as Domain>::ToolProgress;
    type ToolResult = <ServiceDomain as Domain>::ToolResult;
    type Reasoning = <ServiceDomain as Domain>::Reasoning;
    type Usage = <ServiceDomain as Domain>::Usage;
    type Activity = <ServiceDomain as Domain>::Activity;
    type InteractionRequest = <ServiceDomain as Domain>::InteractionRequest;
    type InteractionAnswer = <ServiceDomain as Domain>::InteractionAnswer;
    type Presentation = <ServiceDomain as Domain>::Presentation;

    fn agent_id(agent: &Self::Agent) -> &Self::AgentId {
        ServiceDomain::agent_id(agent)
    }
    fn resource_kind(resource: &Self::Resource) -> Self::ResourceKind {
        ServiceDomain::resource_kind(resource)
    }
    fn session_target_resource(target: &Self::SessionTarget) -> ResourceRef<Self::Resource> {
        ServiceDomain::session_target_resource(target)
    }
    fn message_resource_references(message: &Self::Message) -> Vec<ResourceRef<Self::Resource>> {
        ServiceDomain::message_resource_references(message)
    }
    fn content_resource_references(content: &Self::Content) -> Vec<ResourceRef<Self::Resource>> {
        ServiceDomain::content_resource_references(content)
    }
    fn content_part_resource_references(
        part: &Self::ContentPart,
    ) -> Vec<ResourceRef<Self::Resource>> {
        ServiceDomain::content_part_resource_references(part)
    }
    fn interaction_answer_resource_references(
        answer: &Self::InteractionAnswer,
    ) -> Vec<ResourceRef<Self::Resource>> {
        ServiceDomain::interaction_answer_resource_references(answer)
    }
    fn message_supported(message: &Self::Message, negotiated: &CapabilitySet) -> bool {
        ServiceDomain::message_supported(message, negotiated)
    }
    fn content_supported(content: &Self::Content, negotiated: &CapabilitySet) -> bool {
        ServiceDomain::content_supported(content, negotiated)
    }
    fn content_part_supported(part: &Self::ContentPart, negotiated: &CapabilitySet) -> bool {
        ServiceDomain::content_part_supported(part, negotiated)
    }
    fn interaction_request_supported(
        request: &Self::InteractionRequest,
        negotiated: &CapabilitySet,
    ) -> bool {
        ServiceDomain::interaction_request_supported(request, negotiated)
    }
    fn interaction_answer_supported(
        answer: &Self::InteractionAnswer,
        negotiated: &CapabilitySet,
    ) -> bool {
        ServiceDomain::interaction_answer_supported(answer, negotiated)
    }
    fn interaction_answer_route(answer: &Self::InteractionAnswer) -> InteractionRoute {
        ServiceDomain::interaction_answer_route(answer)
    }
}

#[test]
fn domain_version_is_part_of_fingerprint_and_persisted_state_identity() {
    let principal = Principal {
        subject: SubjectId::new("alice").unwrap(),
        tenant: None,
    };
    let invocation = InvocationId::generate();
    let resource = service_resource();
    let key = OperationKey::<ServiceResource>::new(principal, resource.clone(), invocation.clone());
    let attachment = AttachmentId::generate();
    let request = |input| {
        Request::<ServiceDomain>::Invoke(InvokeRequest {
            attachment: attachment.clone(),
            invocation: invocation.clone(),
            contract: inspect_contract(),
            resource: resource.clone(),
            input,
        })
    };
    let request_v2 = Request::<ServiceV2>::Invoke(InvokeRequest {
        attachment: attachment.clone(),
        invocation: invocation.clone(),
        contract: inspect_contract(),
        resource: resource.clone(),
        input: serde_json::json!({"a": 1, "b": 2}),
    });
    let fingerprint_v1 =
        request_fingerprint::<ServiceDomain>(&request(serde_json::json!({"a": 1, "b": 2})), &key)
            .unwrap();
    let reordered_v1 =
        request_fingerprint::<ServiceDomain>(&request(serde_json::json!({"b": 2, "a": 1})), &key)
            .unwrap();
    let fingerprint_v2 = request_fingerprint::<ServiceV2>(&request_v2, &key).unwrap();
    assert_eq!(fingerprint_v1, reordered_v1);
    assert_ne!(fingerprint_v1, fingerprint_v2);

    let foreign_version = JournalEntry::<ServiceDomain> {
        domain: ServiceV2::identity().unwrap(),
        envelope: Envelope::new(
            FrameId::generate(),
            1,
            EventPosition {
                session: SessionId::generate(),
                position: StreamPosition {
                    stream: StreamId::generate(),
                    sequence: Sequence::new(1).unwrap(),
                },
                request: None,
            },
            Event::<ServiceDomain>::Execution(ExecutionObservationPayload {
                execution_id: ExecutionId::generate(),
                observation: ExecutionObservation::Lifecycle(ExecutionLifecycle::Active),
            }),
        ),
        operation: None,
        cursor: None,
    };
    assert!(foreign_version.validate().is_err());
}
