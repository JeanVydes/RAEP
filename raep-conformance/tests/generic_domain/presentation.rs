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
            },
            None,
        )
    };
    let validated = ValidatedView::<ServiceDomain>::new(wrong_resource, &limits).unwrap();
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
fn domain_values_keep_mechanisms_typed_for_the_second_domain() {
    let challenge = ServiceChallenge {
        action: "confirm".into(),
        detail: "now".into(),
    };
    assert!(challenge.accepts(&ServiceDecision {
        action: "confirm".into(),
        accept: false,
    }));
    assert!(!challenge.accepts(&ServiceDecision {
        action: "other".into(),
        accept: true,
    }));

    let mut activities = ActivitySet::<ServiceActivity>::default();
    let reading = ServiceActivity {
        label: "reading".into(),
    };
    let writing = ServiceActivity {
        label: "writing".into(),
    };
    activities.start(reading.clone());
    activities.start(reading.clone());
    activities.start(writing.clone());
    assert_eq!(activities.active.len(), 2);
    assert!(activities.contains(&reading));
    activities.finish(&writing);
    assert_eq!(activities.active, vec![reading]);

    let tool =
        ToolObservation::<String, ServiceJob, ServiceJobProgress, ServiceJobResult>::Progress {
            id: "job-1".into(),
            detail: ServiceJobProgress {
                stage: "drain".into(),
            },
        };
    let encoded = serde_json::to_value(&tool).unwrap();
    assert_eq!(encoded["progress"]["detail"]["stage"], "drain");

    let event = Event::<ServiceDomain>::Reasoning(Observed {
        execution: ExecutionId::generate(),
        value: ServiceNote {
            text: "note".into(),
        },
    });
    assert_eq!(
        serde_json::to_value(&event).unwrap()["type"],
        "event.reasoning"
    );

    let usage = Event::<ServiceDomain>::Usage(Observed {
        execution: ExecutionId::generate(),
        value: ServiceMeter { operations: 3 },
    });
    assert_eq!(
        serde_json::to_value(&usage).unwrap()["payload"]["value"]["operations"],
        3
    );

    let ledger = raep_ports::InteractionLedger::<ServiceDomain>::default();
    assert_eq!(ledger.unresolved_count(), 0);
}

#[test]
fn every_observation_kind_round_trips_with_the_service_domain() {
    let execution = ExecutionId::generate();
    let settled = ExecutionLifecycle::Settled {
        outcome: ExecutionOutcome::Completed { stop_reason: None },
    };
    let events = vec![
        Event::<ServiceDomain>::Withheld(Withheld {}),
        Event::Execution(ExecutionObservationPayload {
            execution_id: execution.clone(),
            observation: ExecutionObservation::Lifecycle(ExecutionLifecycle::Active),
        }),
        Event::Execution(ExecutionObservationPayload {
            execution_id: execution.clone(),
            observation: ExecutionObservation::Activities(ActivitySet {
                active: vec![ServiceActivity {
                    label: "reading".into(),
                }],
            }),
        }),
        Event::Execution(ExecutionObservationPayload {
            execution_id: execution.clone(),
            observation: ExecutionObservation::Lifecycle(settled.clone()),
        }),
        Event::Message(Observed {
            execution: execution.clone(),
            value: ServiceProgress {
                label: "progress".into(),
                percent: 50,
            },
        }),
        Event::Tool(Observed {
            execution: execution.clone(),
            value: ToolObservation::Requested(ServiceJob {
                id: "job".into(),
                name: "drain".into(),
            }),
        }),
        Event::Tool(Observed {
            execution: execution.clone(),
            value: ToolObservation::Started("job".into()),
        }),
        Event::Tool(Observed {
            execution: execution.clone(),
            value: ToolObservation::Progress {
                id: "job".into(),
                detail: ServiceJobProgress {
                    stage: "drain".into(),
                },
            },
        }),
        Event::Tool(Observed {
            execution: execution.clone(),
            value: ToolObservation::Settled {
                id: "job".into(),
                result: ServiceJobResult {
                    ok: true,
                    summary: "drained".into(),
                },
            },
        }),
        Event::Reasoning(Observed {
            execution: execution.clone(),
            value: ServiceNote {
                text: "note".into(),
            },
        }),
        Event::Usage(Observed {
            execution: execution.clone(),
            value: ServiceMeter { operations: 1 },
        }),
        Event::OperationResult(Observed {
            execution: execution.clone(),
            value: OperationOutput {
                contract: inspect_contract(),
                output: serde_json::json!(1),
            },
        }),
        Event::Steering(SteeringUpdate {
            execution: execution.clone(),
            invocation: InvocationId::generate(),
            state: SteeringState::Accepted,
        }),
        Event::Presentation(view(ServiceWidget::Banner { text: "ok".into() }, None)),
        Event::Extension(ExtensionEvent {
            name: ExtensionName::new("service.progress").unwrap(),
            resource: ResourceRef::Session(SessionId::generate()),
            payload: serde_json::json!({"ok": true}),
        }),
    ];
    for event in events {
        let encoded = serde_json::to_value(&event).unwrap();
        let decoded: Event<ServiceDomain> = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, event);
    }
    assert!(
        !ExecutionObservation::<ServiceActivity>::Activities(ActivitySet {
            active: vec![ServiceActivity {
                label: "reading".into(),
            }],
        })
        .is_terminal()
    );
}
