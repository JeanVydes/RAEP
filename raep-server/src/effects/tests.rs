use super::*;
use crate::operations::OperationError;
use raep_ports::RuntimeError;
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
fn retained_result_states_map_to_distinct_categories_and_recovery() {
    use raep_ports::{Recovery, RetainedResultState as State};
    use raep_reference::ReferenceDomain;
    use raep_types::StandardErrorCode as Code;

    let cases = [
        (
            State::Pending,
            Code::InvalidPrecondition,
            Recovery::Reconcile,
        ),
        (
            State::Expired,
            Code::ReplayUnavailable,
            Recovery::DoNotRetry,
        ),
        (State::Failed, Code::BackendFailure, Recovery::DoNotRetry),
        (State::Cancelled, Code::Cancelled, Recovery::DoNotRetry),
        (
            State::Indeterminate,
            Code::Indeterminate,
            Recovery::Reconcile,
        ),
        (State::NotRetained, Code::Unsupported, Recovery::DoNotRetry),
    ];
    for (state, expected_code, expected_recovery) in cases {
        let error = RuntimeError::ResultUnavailable { state };
        assert_eq!(error.recovery(), expected_recovery);
        let failure = EffectFailure::from(error);
        match state {
            State::Pending => assert!(matches!(failure, EffectFailure::Pending(_))),
            State::Indeterminate => assert!(matches!(failure, EffectFailure::Indeterminate(_))),
            _ => assert!(matches!(failure, EffectFailure::Rejected(_))),
        }
        let Response::Rejected(proto) = failure.into_response::<ReferenceDomain>() else {
            panic!("expected rejected response for {state:?}");
        };
        assert_eq!(proto.code, ErrorCode::Standard(expected_code.clone()));
        let wire =
            crate::ServerError::Runtime(RuntimeError::ResultUnavailable { state }).protocol_error();
        assert_eq!(wire.code, ErrorCode::Standard(expected_code));
    }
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

#[test]
fn runtime_error_taxonomy_preserves_retryability_without_leaking_messages() {
    use raep_reference::ReferenceDomain;
    use raep_types::StandardErrorCode as Code;

    let secret = "super-secret-internal-credential-xyz";
    let cases = [
        (
            RuntimeError::Failed {
                message: secret.into(),
                retryable: true,
            },
            Code::BackendFailure,
            "retryable",
        ),
        (
            RuntimeError::Failed {
                message: secret.into(),
                retryable: false,
            },
            Code::BackendFailure,
            "non-retryable",
        ),
        (
            RuntimeError::Denied {
                reason: secret.into(),
            },
            Code::Forbidden,
            "not authorized",
        ),
        (
            RuntimeError::Conflict {
                reason: secret.into(),
            },
            Code::Conflict,
            "rejects the operation",
        ),
        (
            RuntimeError::OutcomeUnknown {
                message: secret.into(),
            },
            Code::Indeterminate,
            "not confirmed",
        ),
        (RuntimeError::Unsupported, Code::Unsupported, "unsupported"),
        (
            RuntimeError::InvalidIdentifier,
            Code::MalformedRequest,
            "identifier",
        ),
        (RuntimeError::NotFound, Code::NotFound, "not available"),
    ];
    for (err, expected_code, expected_hint) in cases {
        let Response::Rejected(proto) = EffectFailure::from(err).into_response::<ReferenceDomain>()
        else {
            panic!("expected rejected response");
        };
        assert_eq!(proto.code, ErrorCode::Standard(expected_code));
        assert!(
            !proto.message.contains(secret),
            "wire error leaked secret: {}",
            proto.message
        );
        assert!(
            proto.message.to_ascii_lowercase().contains(expected_hint),
            "expected {expected_hint:?} in {:?}",
            proto.message
        );
    }
}
