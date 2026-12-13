#![cfg(test)]
use raep_types::*;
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
    assert_eq!(wire["header"]["version"], "2.0");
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
        assert!(k.payload_schema().as_object().is_some());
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
