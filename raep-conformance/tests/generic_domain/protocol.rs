//! End-to-end service-domain test over the real HTTP router.
use super::*;
use http_peer::ServicePeer;

#[tokio::test]
async fn second_domain_runs_without_agents_and_with_its_own_presentation() {
    let host = ServiceHost::new();
    let peer = ServicePeer::start(&host).await;
    let session = peer.binding.session.clone();
    let attachment = peer.binding.attachment.clone();

    let Response::Discovery(catalog) = peer.call(Request::Discover(DiscoverRequest {})).await
    else {
        panic!("discovery failed")
    };
    assert!(
        catalog.agents.is_empty(),
        "service domain needs no AI agent"
    );
    assert!(catalog
        .operations
        .iter()
        .any(|op| op.id == inspect_contract()));

    let Response::Presentation(presented) = peer
        .call(Request::Presentation(ResourceRequest {
            attachment: attachment.clone(),
            resource: service_resource(),
        }))
        .await
    else {
        panic!("presentation failed")
    };
    assert_eq!(presented.resource, service_resource());
    let validated =
        ValidatedView::<ServiceDomain>::new(presented.clone(), &PresentationLimits::default())
            .unwrap();
    assert_eq!(
        validated.operations(),
        vec![OperationReference {
            contract: inspect_contract(),
            resource: service_resource(),
        }]
    );
    let ServiceWidget::Rack { slots, .. } = &presented.root else {
        panic!("expected a widget rack")
    };
    assert!(matches!(
        slots.first().map(|slot| slot.widget.as_ref()),
        Some(ServiceWidget::Gauge { percent: 87, .. })
    ));
    assert!(matches!(
        slots.get(1).map(|slot| slot.widget.as_ref()),
        Some(ServiceWidget::Command { operation, .. }) if *operation == inspect_contract()
    ));
    assert!(peer
        .policy
        .checks
        .lock()
        .unwrap()
        .iter()
        .any(
            |check| check.operation.as_ref() == Some(&inspect_contract())
                && check.resource == service_resource()
        ));

    let Response::Invoked(InvocationOutcome::Returned(value)) = peer
        .call(Request::Invoke(InvokeRequest {
            attachment: attachment.clone(),
            invocation: InvocationId::generate(),
            contract: inspect_contract(),
            resource: service_resource(),
            input: serde_json::json!({"service": "diagnostics"}),
        }))
        .await
    else {
        panic!("invoke failed")
    };
    assert_eq!(value, serde_json::json!({"healthy": true}));

    let Response::Resource(resolved) = peer
        .call(Request::Resource(ResourceRequest {
            attachment: attachment.clone(),
            resource: ResourceRef::Session(session.clone()),
        }))
        .await
    else {
        panic!("resource read failed")
    };
    assert_eq!(resolved.content.fragments[0].text, "diagnostics online");

    let ticket = ResourceRef::Domain(ServiceResource::Ticket("t-1".into()));
    let (status, reply) = peer
        .exchange(Request::Resource(ResourceRequest {
            attachment: attachment.clone(),
            resource: ticket.clone(),
        }))
        .await;
    assert_eq!(status, axum::http::StatusCode::NOT_FOUND);
    assert!(matches!(
        reply,
        Response::Rejected(error)
            if error.code == ErrorCode::Standard(StandardErrorCode::NotFound)
    ));

    let denied = Request::Submit(SubmitRequest {
        attachment: attachment.clone(),
        invocation: InvocationId::generate(),
        message: ServiceMessage {
            id: "svc-denied".into(),
            fragments: vec![ServiceFragment {
                text: "ticket".into(),
                reference: Some(ticket.clone()),
            }],
        },
    });
    let (status, reply) = peer.exchange(denied).await;
    assert_eq!(status, axum::http::StatusCode::NOT_FOUND);
    assert!(matches!(reply, Response::Rejected(_)));

    let execution = peer
        .submit(ServiceMessage {
            id: "svc-1".into(),
            fragments: vec![ServiceFragment {
                text: "check".into(),
                reference: None,
            }],
        })
        .await;
    let events = peer
        .wait_events(|events| {
            events.iter().any(|event| {
                matches!(
                    &event.message,
                    Event::Interaction(Observed {
                        value: InteractionEvent::Opened(_),
                        ..
                    })
                )
            })
        })
        .await;
    assert!(events.iter().any(|event| matches!(
        &event.message,
        Event::Message(Observed { value: ServiceProgress { label, percent }, .. })
            if label == "service-started" && *percent == 25
    )));
    let opened = events
        .iter()
        .find_map(|event| match &event.message {
            Event::Interaction(Observed {
                value: InteractionEvent::Opened(opened),
                ..
            }) => Some(opened.clone()),
            _ => None,
        })
        .unwrap();
    assert_eq!(opened.request.action, "confirm");
    assert_eq!(opened.request.detail, "svc-1");

    let (status, reply) = peer
        .exchange(Request::StreamInput(StreamInputRequest {
            attachment: attachment.clone(),
            invocation: InvocationId::generate(),
            message: "svc-1".into(),
            index: 0,
            chunk: InputChunk::Part(ServiceFragment {
                text: "late".into(),
                reference: Some(ticket.clone()),
            }),
        }))
        .await;
    assert_eq!(status, axum::http::StatusCode::NOT_FOUND);
    assert!(matches!(reply, Response::Rejected(_)));

    let (status, reply) = peer
        .exchange(Request::Steer(SteerRequest {
            attachment: attachment.clone(),
            invocation: InvocationId::generate(),
            execution: execution.clone(),
            content: ServiceDocument {
                fragments: vec![ServiceFragment {
                    text: "change".into(),
                    reference: Some(ticket.clone()),
                }],
            },
        }))
        .await;
    assert_eq!(status, axum::http::StatusCode::NOT_FOUND);
    assert!(matches!(reply, Response::Rejected(_)));

    let (status, rejected) = peer
        .exchange(Request::RespondInteraction(InteractionResponse {
            attachment: attachment.clone(),
            invocation: InvocationId::generate(),
            interaction: opened.id.clone(),
            answer: ServiceDecision {
                action: "confirm".into(),
                accept: true,
                client_tools: true,
                resource: None,
            },
        }))
        .await;
    assert_eq!(status, axum::http::StatusCode::UNPROCESSABLE_ENTITY);
    assert!(matches!(
        rejected,
        Response::Rejected(error)
            if error.code == ErrorCode::Standard(StandardErrorCode::CapabilityRequired)
    ));

    let (status, rejected) = peer
        .exchange(Request::RespondInteraction(InteractionResponse {
            attachment: attachment.clone(),
            invocation: InvocationId::generate(),
            interaction: opened.id.clone(),
            answer: ServiceDecision {
                action: "confirm".into(),
                accept: true,
                client_tools: false,
                resource: Some(ticket.clone()),
            },
        }))
        .await;
    assert_eq!(status, axum::http::StatusCode::NOT_FOUND);
    assert!(matches!(rejected, Response::Rejected(_)));

    let (status, rejected) = peer
        .exchange(Request::RespondInteraction(InteractionResponse {
            attachment: attachment.clone(),
            invocation: InvocationId::generate(),
            interaction: opened.id.clone(),
            answer: ServiceDecision {
                action: "different".into(),
                accept: true,
                client_tools: false,
                resource: None,
            },
        }))
        .await;
    assert_eq!(status, axum::http::StatusCode::PRECONDITION_FAILED);
    assert!(matches!(
        rejected,
        Response::Rejected(error)
            if error.code == ErrorCode::Standard(StandardErrorCode::InvalidPrecondition)
    ));

    let accepted = peer
        .call(Request::RespondInteraction(InteractionResponse {
            attachment,
            invocation: InvocationId::generate(),
            interaction: opened.id.clone(),
            answer: ServiceDecision {
                action: "confirm".into(),
                accept: true,
                client_tools: false,
                resource: Some(service_resource()),
            },
        }))
        .await;
    assert_eq!(accepted, Response::InteractionReceived(opened.id));
    let tail = peer
        .wait_events(|events| {
            events.iter().any(|event| {
                matches!(
                    &event.message,
                    Event::Execution(payload) if payload.observation.is_terminal()
                )
            })
        })
        .await;
    assert!(tail.iter().any(|event| matches!(
        &event.message,
        Event::Interaction(Observed {
            value: InteractionEvent::Resolved(_),
            ..
        })
    )));
    assert!(tail.iter().any(|event| matches!(
        &event.message,
        Event::Execution(ExecutionObservationPayload {
            execution_id,
            observation: ExecutionObservation::Lifecycle(ExecutionLifecycle::Settled {
                outcome: ExecutionOutcome::Completed { .. }
            }),
        }) if execution_id == &execution
    )));
}
