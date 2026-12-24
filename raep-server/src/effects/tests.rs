use super::*;
mod defective;
use raep_reference::{
    AdmissionEvidence, AgentId, AttachAccess, AttachRequest, AttachmentId, CapabilitySet, Content,
    ContentPart, ExtensionContent, ExtensionName, InputChunk, InteractionAnswer, InteractionId,
    InteractionResponse, InvocationId, MessageId, Request, ResourceRef, SessionId, SessionTarget,
    StandardCapability, StreamInputRequest, ToolCallId, ToolResult, ToolSettlement,
};

#[test]
fn nested_tool_answers_require_both_negotiations() {
    let name = ExtensionName::new("example.result").unwrap();
    let content = Content::new(vec![
        ContentPart::Extension(ExtensionContent {
            name: name.clone(),
            payload: serde_json::json!({}),
        }),
        ContentPart::File(ResourceRef::Session(SessionId::generate())),
    ])
    .unwrap();
    let request = Request::RespondInteraction(InteractionResponse {
        attachment: AttachmentId::generate(),
        invocation: InvocationId::generate(),
        interaction: InteractionId::generate(),
        answer: InteractionAnswer::ClientTool(ToolSettlement {
            id: ToolCallId::generate(),
            result: ToolResult::Success(content),
        }),
    });
    let mut negotiated = CapabilitySet::new();
    assert!(matches!(
        check_negotiated(&request, &negotiated),
        Err(EffectFailure::Rejected(_))
    ));
    negotiated.insert(StandardCapability::ClientTools);
    assert!(check_negotiated(&request, &negotiated).is_err());
    negotiated.insert_extension(name);
    check_negotiated(&request, &negotiated).unwrap();
    assert_eq!(request_resources(&request).len(), 1);
}

#[test]
fn even_empty_stream_end_needs_the_wire_capability() {
    let request = Request::StreamInput(StreamInputRequest {
        attachment: AttachmentId::generate(),
        invocation: InvocationId::generate(),
        message: MessageId::generate(),
        index: 0,
        chunk: InputChunk::Finish,
    });
    let mut negotiated = CapabilitySet::new();
    assert!(check_negotiated(&request, &negotiated).is_err());
    negotiated.insert(StandardCapability::StreamingInput);
    check_negotiated(&request, &negotiated).unwrap();
}

#[test]
fn invalid_results_after_dispatch_are_indeterminate_not_rejections() {
    assert!(matches!(
        EffectFailure::from(OperationError::Output),
        EffectFailure::Indeterminate(_)
    ));
    assert!(matches!(
        EffectFailure::from(OperationError::Input),
        EffectFailure::Rejected(_)
    ));
}

#[test]
fn scoped_target_requires_selection_within_core_attach() {
    let attach = AttachRequest {
        target: SessionTarget::ScopedCreate {
            target: AgentId::new("demo").unwrap(),
            evidence: AdmissionEvidence::new(vec![1]).unwrap(),
        },
        access: AttachAccess::AcquireController,
        invocation: InvocationId::generate(),
        after: None,
    };
    let core = Request::Attach(AttachRequest {
        target: SessionTarget::Create(AgentId::new("demo").unwrap()),
        ..attach.clone()
    });
    let negotiated = CapabilitySet::new();
    check_negotiated(&core, &negotiated).unwrap();
    assert!(check_negotiated(&Request::Attach(attach), &negotiated).is_err());
}
