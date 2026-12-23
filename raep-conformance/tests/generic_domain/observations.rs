//! Observation and interaction route proofs for the second domain.
use super::*;

#[test]
fn domain_values_keep_mechanisms_typed_for_the_second_domain() {
    let challenge = ServiceChallenge {
        action: "confirm".into(),
        detail: "now".into(),
        client_tools: false,
    };
    assert!(challenge.accepts(&ServiceDecision {
        action: "confirm".into(),
        accept: false,
        client_tools: false,
        resource: None,
    }));
    assert!(!challenge.accepts(&ServiceDecision {
        action: "other".into(),
        accept: true,
        client_tools: false,
        resource: None,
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

#[test]
fn interaction_route_is_bound_to_the_original_challenge_and_is_atomic() {
    use raep_core::OperationKey;
    use raep_ports::{InteractionDenial, InteractionLedger};

    let execution = ExecutionId::generate();
    let id = InteractionId::generate();
    let challenge = ServiceChallenge {
        action: "confirm".into(),
        detail: "now".into(),
        client_tools: false,
    };
    let open = Event::<ServiceDomain>::Interaction(Observed {
        execution: execution.clone(),
        value: InteractionEvent::Opened(InteractionOpened {
            id: id.clone(),
            expires_at_ms: 100,
            request: challenge.clone(),
        }),
    });
    let key = OperationKey::<ServiceResource>::new(
        Principal {
            subject: SubjectId::new("alice").unwrap(),
            tenant: None,
        },
        service_resource(),
        InvocationId::generate(),
    );
    let decision = |action: &str, client_tools: bool| ServiceDecision {
        action: action.into(),
        accept: true,
        client_tools,
        resource: None,
    };

    let mut ledger = InteractionLedger::<ServiceDomain>::default();
    ledger.observe(&open, 4).unwrap();
    // A matching action with a different route is still rejected and leaves
    // the original challenge open.
    assert_eq!(
        ledger.claim(&key, &id, &decision("confirm", true), 50),
        Err(InteractionDenial::InvalidPrecondition)
    );
    assert_eq!(ledger.unresolved_count(), 1);
    assert_eq!(
        ledger.claim(&key, &id, &decision("other", false), 50),
        Err(InteractionDenial::InvalidPrecondition)
    );
    assert_eq!(ledger.unresolved_count(), 1);
    // The deadline is exclusive.
    assert_eq!(
        ledger.claim(&key, &id, &decision("confirm", false), 100),
        Err(InteractionDenial::InvalidPrecondition)
    );
    assert_eq!(
        ledger.claim(&key, &id, &decision("confirm", false), 99),
        Ok(())
    );
    assert_eq!(
        ledger.claim(&key, &id, &decision("confirm", false), 99),
        Err(InteractionDenial::Conflict)
    );

    // Cancellation removes the challenge; a racing or late answer is NotFound.
    let mut cancelled = InteractionLedger::<ServiceDomain>::default();
    cancelled.observe(&open, 4).unwrap();
    cancelled
        .observe(
            &Event::<ServiceDomain>::Interaction(Observed {
                execution,
                value: InteractionEvent::Cancelled(id.clone()),
            }),
            4,
        )
        .unwrap();
    assert_eq!(
        cancelled.claim(&key, &id, &decision("confirm", false), 50),
        Err(InteractionDenial::NotFound)
    );
}
