//! Presentation and schema proofs with two distinct domain vocabularies.
use super::*;
use raep_reference::ReferenceDomain;
use raep_server::operations::OperationError;

#[test]
fn presentation_vocabulary_validation_is_mandatory_and_operations_check_registry() {
    let limits = PresentationLimits::default();
    assert!(matches!(
        ValidatedView::<ServiceDomain>::new(
            view(
                ServiceWidget::Gauge {
                    label: "bad".into(),
                    percent: 101
                },
                None
            ),
            &limits
        ),
        Err(PresentationError::Invalid { .. })
    ));
    assert!(matches!(
        ValidatedView::<ServiceDomain>::new(
            view(
                ServiceWidget::Banner { text: "ok".into() },
                Some(ServiceWidget::Gauge {
                    label: "bad".into(),
                    percent: 200
                })
            ),
            &limits
        ),
        Err(PresentationError::Invalid { .. })
    ));
    assert!(matches!(
        ValidatedView::<ServiceDomain>::new(
            view(ServiceWidget::Banner { text: "ok".into() }, None),
            &PresentationLimits {
                max_bytes: 1,
                ..limits
            }
        ),
        Err(PresentationError::TooLarge { .. })
    ));

    let unknown = ServiceWidget::Command {
        operation: OperationContractId {
            name: ExtensionName::new("service.unknown").unwrap(),
            version: ContractVersion::new("1").unwrap(),
        },
        caption: "Unknown".into(),
        resource: None,
    };
    let valid = ValidatedView::<ServiceDomain>::new(view(unknown, None), &limits).unwrap();
    let registry = build_registry().unwrap();
    let negotiated: CapabilitySet = [StandardCapability::Presentation].into_iter().collect();
    assert!(matches!(
        registry.validate_view(&valid, &negotiated),
        Err(OperationError::Unknown)
    ));

    let wrong_resource = View {
        resource: ResourceRef::Session(SessionId::generate()),
        ..view(
            ServiceWidget::Command {
                operation: inspect_contract(),
                caption: "Inspect".into(),
                resource: None,
            },
            None,
        )
    };
    let validated = ValidatedView::<ServiceDomain>::new(wrong_resource, &limits).unwrap();
    assert!(matches!(
        registry.validate_view(&validated, &negotiated),
        Err(OperationError::Resource)
    ));

    let duplicated = View {
        resource: service_resource(),
        ..view(
            ServiceWidget::Rack {
                title: "duplicate".into(),
                slots: vec![
                    RackSlot {
                        name: "a".into(),
                        widget: Box::new(ServiceWidget::Command {
                            operation: inspect_contract(),
                            caption: "A".into(),
                            resource: None,
                        }),
                    },
                    RackSlot {
                        name: "b".into(),
                        widget: Box::new(ServiceWidget::Command {
                            operation: inspect_contract(),
                            caption: "B".into(),
                            resource: None,
                        }),
                    },
                ],
            },
            None,
        )
    };
    let validated = ValidatedView::<ServiceDomain>::new(duplicated, &limits).unwrap();
    assert_eq!(validated.operations().len(), 2);
    assert!(registry.validate_view(&validated, &negotiated).is_ok());

    let explicit_target = ResourceRef::Session(SessionId::generate());
    let targeted = View {
        resource: service_resource(),
        ..view(
            ServiceWidget::Command {
                operation: inspect_contract(),
                caption: "Inspect another resource".into(),
                resource: Some(explicit_target.clone()),
            },
            None,
        )
    };
    let validated = ValidatedView::<ServiceDomain>::new(targeted, &limits).unwrap();
    let reference = validated.operations().first().unwrap();
    assert_eq!(reference.contract, inspect_contract());
    assert_eq!(reference.resource, explicit_target);
    assert!(matches!(
        registry.validate_view(&validated, &negotiated),
        Err(OperationError::Resource)
    ));
}

#[test]
fn two_domains_have_different_schemas_and_reject_each_others_views() {
    let service_schema = serde_json::to_value(schemars::schema_for!(Frame<ServiceDomain>)).unwrap();
    let reference_schema =
        serde_json::to_value(schemars::schema_for!(raep_reference::Frame)).unwrap();
    assert_ne!(service_schema, reference_schema);
    assert!(service_schema.to_string().contains("widget"));
    assert!(service_schema.to_string().contains("gauge"));
    assert!(reference_schema.to_string().contains("markdown"));

    let service_frame = Frame::<ServiceDomain>::Response(Envelope::new(
        FrameId::generate(),
        1,
        Correlation {
            request: FrameId::generate(),
        },
        Response::Presentation(view(ServiceWidget::Banner { text: "ok".into() }, None)),
    ));
    let service_json = serde_json::to_value(&service_frame).unwrap();
    assert!(serde_json::from_value::<Frame<ServiceDomain>>(service_json.clone()).is_ok());
    assert!(serde_json::from_value::<Frame<ReferenceDomain>>(service_json).is_err());

    let reference_frame = raep_reference::Frame::Response(Envelope::new(
        FrameId::generate(),
        1,
        Correlation {
            request: FrameId::generate(),
        },
        raep_reference::Response::Presentation(raep_reference::View {
            id: ViewId::generate(),
            resource: raep_reference::ResourceRef::Server,
            revision: 1,
            title: None,
            accessible_label: None,
            root: raep_reference::Component::Text {
                text: "hello".into(),
            },
            metadata: Default::default(),
            fallback: None,
        }),
    ));
    let reference_json = serde_json::to_value(&reference_frame).unwrap();
    assert!(serde_json::from_value::<raep_reference::Frame>(reference_json.clone()).is_ok());
    assert!(serde_json::from_value::<Frame<ServiceDomain>>(reference_json).is_err());
}

#[test]
fn domain_identity_is_negotiated_before_reference_payloads() {
    let old_agent =
        serde_json::json!({"id":"demo","name":"Demo","description":null,"resources":[]});
    assert!(serde_json::from_value::<raep_reference::AgentDescriptor>(old_agent).is_err());
    let old_scoped = serde_json::json!({"scoped_create":{"agent":"agent","evidence":[0]}});
    assert!(serde_json::from_value::<raep_reference::SessionTarget>(old_scoped).is_err());
    let old_negotiation = serde_json::json!({
        "header":{"version":"2.0","id":"n","timestamp":1,"metadata":null},
        "message":{"type":"control.negotiate","payload":{"client":"old","capabilities":[]}}
    });
    assert!(serde_json::from_value::<raep_reference::Frame>(old_negotiation).is_err());
    let negotiation = serde_json::json!({
        "header":{"version":"2.0","id":"n","timestamp":1,"metadata":null},
        "message":{"type":"control.negotiate","payload":{"client":"old",
            "domain":{"name":"raep.reference.agent","version":"1"},"capabilities":[]}}
    });
    assert!(serde_json::from_value::<raep_reference::Frame>(negotiation).is_ok());
}
