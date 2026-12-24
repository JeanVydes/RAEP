use raep_reference::*;
use serde_json::json;

#[test]
fn cursor_origin_is_not_an_emitted_position() {
    assert!(serde_json::from_value::<StreamPosition>(json!({"stream":"s","sequence":0})).is_err());
    assert!(serde_json::from_value::<StreamPosition>(json!({"stream":"","sequence":1})).is_err());
    assert!(serde_json::from_value::<Replay>(json!({"attachment":"a","after":null})).is_ok());
    assert!(serde_json::from_value::<Ack>(json!({"attachment":"a","position":null})).is_err());
}

#[test]
fn validated_identities_and_schema_have_the_same_bounds() {
    for n in [0, 1, 128, 129] {
        let text = "á".repeat(n);
        let valid = (1..=128).contains(&n);
        assert_eq!(SessionId::new(text.clone()).is_ok(), valid);
        assert_eq!(text.parse::<SessionId>().is_ok(), valid);
        assert_eq!(
            serde_json::from_value::<SessionId>(json!(text)).is_ok(),
            valid
        );
    }
    let schema = schemars::schema_for!(SessionId);
    assert_eq!(schema.get("minLength"), Some(&json!(1)), "{schema:?}");
    assert_eq!(schema.get("maxLength"), Some(&json!(128)));
    assert_eq!(
        schemars::schema_for!(Content).get("minItems"),
        Some(&json!(1))
    );
    assert!(schemars::schema_for!(Frame).get("$defs").is_some());
}

#[test]
fn capability_negotiation_is_not_authorization() -> Result<(), serde_json::Error> {
    let peer: Vec<AdvertisedCapability> = serde_json::from_value(json!([
        "steering",
        "presentation",
        "future",
        "acme.example",
        "acme.unknown"
    ]))?;
    let mut installed: CapabilitySet = [
        StandardCapability::Steering,
        StandardCapability::Presentation,
    ]
    .into_iter()
    .collect();
    let mut allowed: CapabilitySet = [StandardCapability::Presentation].into_iter().collect();
    let name: ExtensionName = serde_json::from_value(json!("acme.example"))?;
    installed.insert_extension(name.clone());
    allowed.insert_extension(name);
    assert_eq!(installed.negotiate(&allowed, &peer), allowed);
    assert!(matches!(
        peer.get(2),
        Some(AdvertisedCapability::UnknownStandard(_))
    ));
    for bad in ["", "A", "acme..x", "bad.name ", "a/b", "foo.", "a\tb"] {
        assert!(serde_json::from_value::<AdvertisedCapability>(json!(bad)).is_err());
    }
    assert!(serde_json::from_value::<CapabilitySet>(
        json!({"standard":["future"],"extensions":[]})
    )
    .is_err());
    Ok(())
}

#[test]
fn principal_tenant_boundary_is_not_a_delimiter() -> Result<(), serde_json::Error> {
    let a: Principal = serde_json::from_value(json!({"subject":"1:a:b"}))?;
    let b: Principal = serde_json::from_value(json!({"subject":"b","tenant":"a"}))?;
    assert_ne!(a, b);
    Ok(())
}

#[test]
fn mandatory_correlation_and_direction() {
    let response = json!({"header":{"version":"3.0","timestamp":1,"id":"a","metadata":null},"message":{"type":"response.accepted","payload":{"execution":"e"}}});
    assert!(serde_json::from_value::<Frame>(response).is_err());
}

#[test]
fn contradictory_settlement_or_cancellation_is_never_accepted() -> Result<(), serde_json::Error> {
    for lifecycle in [
        ExecutionLifecycle::Active,
        ExecutionLifecycle::Admitted,
        ExecutionLifecycle::Cancelling,
        ExecutionLifecycle::Settled {
            outcome: ExecutionOutcome::Cancelled,
        },
    ] {
        let v = serde_json::to_value(&lifecycle)?;
        assert_eq!(serde_json::from_value::<ExecutionLifecycle>(v)?, lifecycle);
    }
    for bad in [
        json!({"phase":"active","outcome":{"status":"cancelled"}}),
        json!({"phase":"settled","outcome":{"status":"cancelled","acknowledged":false}}),
        json!({"phase":"settled","outcome":{"status":"completed","code":"conflict"}}),
    ] {
        assert!(serde_json::from_value::<ExecutionLifecycle>(bad).is_err());
    }
    Ok(())
}

#[test]
fn replacing_control_requires_an_explicit_expected_attachment() -> Result<(), serde_json::Error> {
    let access: AttachAccess =
        serde_json::from_value(json!({"replace_controller":{"expected":"prior"}}))?;
    assert_eq!(access.mode(), AttachMode::Controller);
    for bad in [
        json!({"observe":{"expected":"prior"}}),
        json!({"replace_controller":{}}),
        json!({"replace_controller":{"expected":""}}),
        json!({"acquire_controller":{"takeover":true}}),
    ] {
        assert!(serde_json::from_value::<AttachAccess>(bad).is_err());
    }
    Ok(())
}

#[test]
fn replay_rejection_preserves_an_empty_retained_window() -> Result<(), serde_json::Error> {
    let gap = ReplayGap {
        stream: StreamId::generate(),
        earliest: None,
        high_water: Sequence::new(17),
    };
    let rejection = ProtocolError::replay_unavailable("prefix expired", gap);
    let response = Frame::from(Envelope::new(
        FrameId::generate(),
        10,
        Correlation {
            request: FrameId::generate(),
        },
        Response::Rejected(rejection),
    ));
    let wire = serde_json::to_value(&response)?;
    assert_eq!(
        wire.pointer("/message/payload/replay_gap/high_water"),
        Some(&json!(17))
    );
    assert_eq!(serde_json::from_value::<Frame>(wire)?, response);
    let plain = ProtocolError::new(ErrorCode::Standard(StandardErrorCode::Forbidden), "denied");
    assert!(serde_json::to_value(plain)?.get("replay_gap").is_none());
    Ok(())
}

#[test]
fn a_view_read_never_falls_back_to_core_resource_access() -> Result<(), serde_json::Error> {
    let mut frame = json!({
        "header":{"version":"3.0","timestamp":1,"id":"f","metadata":null},
        "message":{"type":"request.presentation","payload":{"attachment":"a","resource":{"session":"s"}}}
    });
    let read = serde_json::from_value::<Frame>(frame.clone())?;
    assert_eq!(
        read.frame_kind().capability(),
        Some(StandardCapability::Presentation)
    );
    assert!(matches!(
        read,
        Frame::Request(Envelope {
            message: Request::Presentation(_),
            ..
        })
    ));
    if let Some(name) = frame.pointer_mut("/message/type") {
        *name = json!("request.resource");
    }
    let core = serde_json::from_value::<Frame>(frame)?;
    assert_eq!(core.frame_kind().capability(), None);
    assert!(matches!(
        core,
        Frame::Request(Envelope {
            message: Request::Resource(_),
            ..
        })
    ));
    Ok(())
}

#[test]
fn recipient_projection_retains_order_not_execution_or_request() -> Result<(), serde_json::Error> {
    let position = StreamPosition {
        stream: StreamId::generate(),
        sequence: Sequence::MIN,
    };
    let original = Envelope::new(
        FrameId::generate(),
        10,
        EventPosition {
            session: SessionId::generate(),
            position: position.clone(),
            request: Some(FrameId::generate()),
        },
        Event::Execution(ExecutionObservationPayload {
            execution_id: ExecutionId::generate(),
            observation: ExecutionObservation::Lifecycle(ExecutionLifecycle::Settled {
                outcome: ExecutionOutcome::Cancelled,
            }),
        }),
    );
    let projected = original.clone().withheld();
    assert_eq!(projected.header.metadata.position, position);
    assert!(projected.header.metadata.request.is_none());
    assert!(projected.message.execution().is_none());
    assert!(!projected.message.is_terminal());
    assert!(original.message.is_terminal());
    assert_eq!(
        serde_json::to_value(projected.message)?,
        json!({"type":"event.withheld","payload":{}})
    );
    assert!(serde_json::from_value::<Event>(
        json!({"type":"event.withheld","payload":{"reason":"secret"}})
    )
    .is_err());
    Ok(())
}
