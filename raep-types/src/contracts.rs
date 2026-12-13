use crate::*;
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
    let response = json!({"header":{"version":"2.0","timestamp":1,"id":"a","metadata":null},"message":{"type":"response.accepted","payload":{"execution":"e"}}});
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
