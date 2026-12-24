#![cfg(test)]
use raep_reference::*;
use serde_json::json;

#[test]
fn generated_ids_are_bounded() {
    assert!(SessionId::generate().as_str().len() <= 128);
    assert_ne!(FrameId::generate(), FrameId::generate());
}

#[test]
fn envelope_uses_wire_field_names() -> Result<(), serde_json::Error> {
    let frame = Frame::from(Envelope::new(
        FrameId::generate(),
        17,
        (),
        Request::Discover(DiscoverRequest {}),
    ));
    let mut wire = serde_json::to_value(&frame)?;
    assert_eq!(wire["message"]["type"], "request.discover");
    assert_eq!(wire["header"]["version"], "3.0");
    assert_eq!(serde_json::from_value::<Frame>(wire.clone())?, frame);
    wire["message"]["type"] = json!("request.cancel");
    assert!(serde_json::from_value::<Frame>(wire).is_err());
    Ok(())
}

#[test]
fn user_input_enforces_one_content_form() {
    assert!(Content::new(vec![]).is_err());
    assert!(serde_json::from_value::<Content>(json!([])).is_err());
    assert!(serde_json::from_value::<Message>(
        json!({"id":"m","content":[{"text":"x"}],"prompt":"y"})
    )
    .is_err());
    assert!(serde_json::from_value::<ContentPart>(json!({"image":"png","text":"hello"})).is_err());
}

#[test]
fn typed_payloads_serialize_to_schema_names() -> Result<(), serde_json::Error> {
    for k in StandardFrameKind::ALL {
        assert_eq!(serde_json::to_value(k)?, k.as_str());
        assert!(k.payload_schema::<ReferenceDomain>().as_object().is_some());
    }
    Ok(())
}

#[test]
fn usage_and_tool_outcomes_are_distinct() {
    assert!(serde_json::from_value::<ToolResult>(json!({"approve":true})).is_err());
    assert!(!InteractionRequest::Approval("allow?".into()).accepts(
        &InteractionAnswer::ClientTool(ToolSettlement {
            id: ToolCallId::generate(),
            result: ToolResult::Success(
                Content::new(vec![ContentPart::Text("done".into())]).unwrap()
            )
        })
    ));
}

#[test]
fn steering_is_a_negotiated_mechanism_not_queue_policy() {
    assert_eq!(
        StandardFrameKind::RequestSteer.capability(),
        Some(StandardCapability::Steering)
    );
    assert_eq!(StandardFrameKind::RequestSubmit.capability(), None);
}

#[test]
fn unknown_observations_cannot_settle() {
    assert!(!ExecutionObservation::UnknownState {
        state: "settled".into()
    }
    .is_terminal());
}

#[test]
fn scoped_create_is_nested_under_core_attach() {
    let agent = AgentId::new("agent").unwrap();
    let scoped = SessionTarget::ScopedCreate {
        target: agent.clone(),
        evidence: AdmissionEvidence::new(vec![0, 255]).unwrap(),
    };
    let scope_wire = json!({"scoped_create": {"target": "agent", "evidence": [0, 255]}});
    assert_eq!(serde_json::to_value(&scoped).unwrap(), scope_wire);
    assert_eq!(
        serde_json::from_value::<SessionTarget>(scope_wire).unwrap(),
        scoped
    );
    assert_eq!(
        serde_json::to_value(SessionTarget::Create(agent)).unwrap(),
        json!({"create": "agent"})
    );
    assert_eq!(
        serde_json::to_value(SessionTarget::Existing(SessionId::new("session").unwrap())).unwrap(),
        json!({"existing": "session"})
    );
    assert!(serde_json::from_value::<SessionTarget>(
        json!({"scoped_create": {"target": "agent", "evidence": [0], "after": null}})
    )
    .is_err());

    let request = Request::Attach(AttachRequest {
        target: scoped,
        access: AttachAccess::AcquireController,
        invocation: InvocationId::new("intent").unwrap(),
        after: None,
    });
    assert_eq!(request.frame_kind(), StandardFrameKind::RequestAttach);
    assert_eq!(request.frame_kind().capability(), None);
    assert_eq!(
        request.required_standard_capability(),
        Some(StandardCapability::ScopedCreate)
    );
}

#[test]
fn scoped_create_evidence_is_bounded_and_redacted() {
    let bytes = vec![255; AdmissionEvidence::MAX_BYTES];
    let evidence = AdmissionEvidence::new(bytes.clone()).unwrap();
    assert_eq!(evidence.as_bytes(), &bytes);
    assert_eq!(format!("{evidence:?}"), "AdmissionEvidence([redacted])");
    assert_eq!(
        serde_json::from_value::<AdmissionEvidence>(json!(bytes)).unwrap(),
        evidence
    );
    assert!(AdmissionEvidence::new(vec![]).is_err());
    assert!(serde_json::from_value::<AdmissionEvidence>(json!([])).is_err());
    let excessive = AdmissionEvidence::MAX_BYTES.checked_add(1).unwrap();
    assert!(serde_json::from_value::<AdmissionEvidence>(json!(vec![0; excessive])).is_err());
}

#[test]
fn previous_wire_version_is_rejected() {
    let wire = json!({
        "header":{"version":"2.0","id":"f","timestamp":1,"metadata":null},
        "message":{"type":"request.discover","payload":{}}
    });
    assert!(serde_json::from_value::<Frame>(wire).is_err());
}
