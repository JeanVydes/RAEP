//! Full ServiceDomain journey: real client, real WebSocket transport, real
//! protocol server, admission, execution, observations, interaction, reconnect
//! replay and authorized settlement.
use super::*;
use http_peer::RecordingPolicy;
use raep_client::{Client, Correlated, Delivery};
use raep_net::Endpoint;
use raep_server::{ProtocolServer, RuntimeBinding, ServerConfig};
use std::sync::Arc;
mod support;
use support::*;

#[tokio::test]
async fn full_service_domain_journey_over_real_websocket_with_reconnect_replay_and_settlement() {
    let host = ServiceHost::new();
    let host_arc = Arc::new(host.clone());
    let runtime = RuntimeBinding::<ServiceDomain>::new(
        host_arc.clone(),
        host_arc.clone(),
        host_arc.clone(),
        host_arc.clone(),
        host_arc.clone(),
        host_arc.clone(),
        build_registry().unwrap(),
    )
    .with_presentation(Arc::new(ServiceDashboard {
        contract: inspect_contract(),
    }))
    .with_steering(host_arc.clone())
    .with_streaming_input(host_arc.clone());
    let server =
        ProtocolServer::<ServiceDomain>::with_runtime(ServerConfig::default(), runtime).unwrap();
    let policy = RecordingPolicy::default();
    let state = raep_http::shared_state(server, policy.clone(), auth::Authenticator, 8).unwrap();
    let app = raep_http::router(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut tasks = tokio::task::JoinSet::new();
    tasks.spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let endpoint = Endpoint::new(&format!("http://{addr}"), "alice").unwrap();
    let carrier = endpoint.websocket::<ServiceDomain>().await.unwrap();
    let mut client = Client::<ServiceDomain, _>::connect(carrier, offer(), 16)
        .await
        .unwrap();

    let attach = WireRequest::Attach(AttachRequest {
        target: SessionTarget::Create(ServiceRequest {
            service: "diagnostics".into(),
            channel: "ops".into(),
        }),
        access: AttachAccess::AcquireController,
        after: None,
        invocation: InvocationId::generate(),
    });
    let id = client
        .send(Envelope::new(FrameId::generate(), 0, (), attach))
        .await
        .unwrap();
    let (attached, events) = wait_answer(&mut client, &id).await;
    let Response::Attached(mut binding) = attached else {
        panic!("attachment failed")
    };
    assert!(events.is_empty());

    // Presentation through the real client and transport.
    let id = client
        .send(Envelope::new(
            FrameId::generate(),
            0,
            (),
            WireRequest::Presentation(ResourceRequest {
                attachment: binding.attachment.clone(),
                resource: service_resource(),
            }),
        ))
        .await
        .unwrap();
    let (presented, events) = wait_answer(&mut client, &id).await;
    let Response::Presentation(view) = presented else {
        panic!("presentation failed")
    };
    let validated =
        ValidatedView::<ServiceDomain>::new(view, &PresentationLimits::default()).unwrap();
    assert_eq!(validated.operations().len(), 1);
    assert_eq!(validated.operations()[0].contract, inspect_contract());
    assert_eq!(validated.operations()[0].resource, service_resource());
    assert!(events.is_empty());

    // Typed operation through the same client.
    let id = client
        .send(Envelope::new(
            FrameId::generate(),
            0,
            (),
            WireRequest::Invoke(InvokeRequest {
                attachment: binding.attachment.clone(),
                invocation: InvocationId::generate(),
                contract: inspect_contract(),
                resource: service_resource(),
                input: serde_json::json!({"service": "diagnostics"}),
            }),
        ))
        .await
        .unwrap();
    let (invoked, events) = wait_answer(&mut client, &id).await;
    assert_eq!(
        invoked,
        Response::Invoked(InvocationOutcome::Returned(
            serde_json::json!({"healthy": true})
        ))
    );
    assert!(events.is_empty());

    // Submit; confirm only sequence 1, leave sequence 2 unconfirmed so it must replay.
    let id = client
        .send(Envelope::new(
            FrameId::generate(),
            0,
            (),
            WireRequest::Submit(SubmitRequest {
                attachment: binding.attachment.clone(),
                invocation: InvocationId::generate(),
                message: ServiceMessage {
                    id: "svc-replay".into(),
                    fragments: vec![ServiceFragment {
                        text: "check".into(),
                        reference: None,
                    }],
                },
            }),
        ))
        .await
        .unwrap();
    let mut execution = None;
    let mut confirmed_first = false;
    while execution.is_none() || !confirmed_first {
        let item = client.receive().await.unwrap().unwrap();
        match &item.frame {
            Frame::Response(answer) if answer.header.metadata.request == id => {
                assert_eq!(
                    item.correlation,
                    Correlated::Answer {
                        request: id.clone(),
                        answer: answer.header.id.clone(),
                    }
                );
                let Response::Accepted(accepted) = &answer.message else {
                    panic!("submission was not accepted")
                };
                execution = Some(accepted.execution.clone());
            }
            Frame::Event(_) => {
                if !confirmed_first {
                    assert_eq!(item.delivery, Delivery::Deliver { sequence: 1 });
                    client.confirm_processed(&item).unwrap();
                    confirmed_first = true;
                }
                // Later unconfirmed events may arrive before the receipt;
                // leaving them unconfirmed makes them eligible for replay.
            }
            _ => panic!("unexpected frame during submission"),
        }
    }
    let execution = execution.unwrap();
    assert_eq!(client.cursor().unwrap().sequence.get(), 1);

    // Disconnect: replace the attachment on a fresh WebSocket. The client sends
    // the confirmed cursor (1), so sequence 2 is replayed before new events.
    let replacement = endpoint.websocket::<ServiceDomain>().await.unwrap();
    let attach = AttachRequest {
        target: SessionTarget::Existing(binding.session.clone()),
        access: AttachAccess::AcquireController,
        after: None,
        invocation: InvocationId::generate(),
    };
    let reconnect_id = client.reconnect(replacement, attach, 0).await.unwrap();
    let (reattached, mut buffered) = wait_answer(&mut client, &reconnect_id).await;
    let Response::Attached(rebound) = reattached else {
        panic!("reattachment failed")
    };
    assert_ne!(binding.attachment, rebound.attachment);
    binding = rebound;
    assert_eq!(client.cursor().unwrap().sequence.get(), 1);

    let replayed_second = next_deliverable(&mut client, &mut buffered, 2).await;
    assert!(matches!(
        replayed_second,
        Event::Execution(ExecutionObservationPayload {
            observation: ExecutionObservation::Lifecycle(ExecutionLifecycle::Active),
            ..
        })
    ));
    let active = next_deliverable(&mut client, &mut buffered, 3).await;
    assert!(matches!(
        active,
        Event::Execution(ExecutionObservationPayload {
            observation: ExecutionObservation::Activities(ActivitySet { active }),
            ..
        }) if active == vec![ServiceActivity { label: "awaiting-decision".into() }]
    ));
    let progress = next_deliverable(&mut client, &mut buffered, 4).await;
    assert!(matches!(
        progress,
        Event::Message(Observed { value: ServiceProgress { label, percent }, .. })
            if label == "service-started" && percent == 25
    ));
    let opened = next_deliverable(&mut client, &mut buffered, 5).await;
    let Event::Interaction(Observed {
        value: InteractionEvent::Opened(opened),
        ..
    }) = opened
    else {
        panic!("expected interaction opened")
    };
    assert_eq!(opened.request.action, "confirm");

    // Authorized settlement via the domain interaction answer.
    let id = client
        .send(Envelope::new(
            FrameId::generate(),
            0,
            (),
            WireRequest::RespondInteraction(InteractionResponse {
                attachment: binding.attachment.clone(),
                invocation: InvocationId::generate(),
                interaction: opened.id.clone(),
                answer: ServiceDecision {
                    action: "confirm".into(),
                    accept: true,
                    client_tools: false,
                    resource: Some(service_resource()),
                },
            }),
        ))
        .await
        .unwrap();
    let mut receipt = false;
    let mut terminal = false;
    let mut expected = 6;
    while !receipt || !terminal {
        let item = next_processed(&mut client, &mut buffered).await;
        match &item.frame {
            Frame::Response(answer) if answer.header.metadata.request == id => {
                assert_eq!(
                    answer.message,
                    Response::InteractionReceived(opened.id.clone())
                );
                receipt = true;
            }
            Frame::Event(envelope) => {
                assert_eq!(item.delivery, Delivery::Deliver { sequence: expected });
                if expected == 6 {
                    assert!(matches!(
                        envelope.message,
                        Event::Interaction(Observed {
                            value: InteractionEvent::Resolved(_),
                            ..
                        })
                    ));
                } else {
                    assert!(matches!(
                        envelope.message,
                        Event::Execution(ExecutionObservationPayload {
                            observation: ExecutionObservation::Lifecycle(
                                ExecutionLifecycle::Settled {
                                    outcome: ExecutionOutcome::Completed { .. }
                                }
                            ),
                            ..
                        })
                    ));
                    terminal = true;
                }
                client.confirm_processed(&item).unwrap();
                expected += 1;
            }
            _ => panic!("unexpected settlement frame"),
        }
    }
    assert_eq!(expected, 8);
    assert!(host.is_settled(&execution));
    assert!(client.acknowledge_confirmed(0).await.unwrap().is_some());
    client.shutdown().await.unwrap();
    tasks.abort_all();
}
