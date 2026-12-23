//! Timed interval: after authenticated attachment, before client shutdown.
//! Each iteration uses a fresh host, so retained receipts and the host's
//! execution bound never cause later samples to measure a rejection path.
use super::{auth, carrier::WebSocketCarrier, measured, runtime};
use criterion::Criterion;
use futures_util::future::join_all;
use raep_client::{Client, Delivery, Processed};
use raep_conformance::reference_runtime::ReferenceRuntime;
use raep_reference::*;
use raep_server::{ProtocolServer, ServerConfig};
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::time::{Duration, Instant};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

type Peer = Client<ReferenceDomain, WebSocketCarrier>;

async fn receive(peer: &mut Peer) -> Processed<ReferenceDomain> {
    measured(measured(peer.receive().await).ok_or("connection closed"))
}

async fn request(peer: &mut Peer, request: Request) -> Response {
    let id = measured(
        peer.send(Envelope::new(FrameId::generate(), 1, (), request))
            .await,
    );
    let frame = receive(peer).await.frame;
    let Frame::Response(reply) = frame else {
        return measured(Err(frame));
    };
    assert_eq!(reply.header.metadata.request, id);
    reply.message
}

async fn connect(address: SocketAddr) -> Peer {
    let mut upgrade = measured(format!("ws://{address}/raep/v2/ws").into_client_request());
    upgrade
        .headers_mut()
        .insert("Sec-WebSocket-Protocol", measured("raep.v2".parse()));
    upgrade.headers_mut().insert(
        "Authorization",
        measured(format!("Bearer {}", auth::TOKEN).parse()),
    );
    let (socket, response) = measured(tokio_tungstenite::connect_async(upgrade).await);
    assert_eq!(
        response
            .headers()
            .get("Sec-WebSocket-Protocol")
            .and_then(|v| v.to_str().ok()),
        Some("raep.v2")
    );
    let offer = Negotiate {
        client: ClientId::generate(),
        domain: measured(ReferenceDomain::identity()),
        capabilities: vec![],
    };
    measured(Client::connect(WebSocketCarrier(socket), offer, 32).await)
}

async fn attach(peer: &mut Peer, target: SessionTarget, access: AttachAccess) -> Attachment {
    let reply = request(
        peer,
        Request::Attach(AttachRequest {
            target,
            access,
            invocation: InvocationId::generate(),
            after: None,
        }),
    )
    .await;
    let Response::Attached(bound) = reply else {
        return measured(Err(reply));
    };
    assert!(bound.high_water.is_none());
    bound
}

struct Audience {
    controller: Peer,
    attachment: Attachment,
    observers: Vec<Peer>,
}

impl Audience {
    async fn new(address: SocketAddr, readers: usize) -> Self {
        let mut controller = connect(address).await;
        let attachment = attach(
            &mut controller,
            SessionTarget::Create(measured(AgentId::new("demo"))),
            AttachAccess::AcquireController,
        )
        .await;
        let mut observers = Vec::with_capacity(readers);
        for _ in 0..readers {
            let mut peer = connect(address).await;
            let target = SessionTarget::Existing(attachment.session.clone());
            let observer = attach(&mut peer, target, AttachAccess::Observe).await;
            assert_eq!(observer.stream, attachment.stream);
            observers.push(peer);
        }
        Self {
            controller,
            attachment,
            observers,
        }
    }

    async fn run(&mut self) {
        let submit = Request::Submit(SubmitRequest {
            invocation: InvocationId::generate(),
            attachment: self.attachment.attachment.clone(),
            message: Message {
                id: MessageId::generate(),
                content: measured(Content::new(vec![ContentPart::Text("loopback".into())])),
            },
        });
        let id = measured(
            self.controller
                .send(Envelope::new(FrameId::generate(), 2, (), submit))
                .await,
        );
        let controller = consume(&mut self.controller, Some(id));
        let observers = join_all(self.observers.iter_mut().map(|peer| consume(peer, None)));
        let (execution, received) = tokio::join!(controller, observers);
        assert!(received.iter().all(|id| id == &execution));
    }

    async fn close(&mut self) {
        for peer in &mut self.observers {
            measured(peer.shutdown().await);
        }
        measured(self.controller.shutdown().await);
    }
}

// Conversation fixture: admitted, active, four message events, completed.
// A receipt may race events. A control ACK has no positive response.
async fn consume(peer: &mut Peer, request: Option<FrameId>) -> ExecutionId {
    let mut execution: Option<ExecutionId> = None;
    let mut receipt = None;
    let mut events = 0u64;
    let frames = if request.is_some() { 8 } else { 7 };
    for _ in 0..frames {
        let processed = receive(peer).await;
        match &processed.frame {
            Frame::Response(reply) if request.as_ref() == Some(&reply.header.metadata.request) => {
                let Response::Accepted(result) = &reply.message else {
                    return measured(Err(reply));
                };
                assert!(receipt.replace(result.execution.clone()).is_none());
            }
            Frame::Event(event) => {
                let id = measured(event.message.execution().ok_or("unbound event"));
                assert_eq!(&*execution.get_or_insert_with(|| id.clone()), id);
                events = measured(events.checked_add(1).ok_or("event count overflow"));
                assert_eq!(processed.delivery, Delivery::Deliver { sequence: events });
                if events == 5 {
                    assert!(matches!(
                        &event.message,
                        Event::Message(Observed {
                            value: MessageEvent::PartDelta(_),
                            ..
                        })
                    ));
                }
                if events == 7 {
                    assert!(matches!(
                        &event.message,
                        Event::Execution(ExecutionObservationPayload {
                            observation: ExecutionObservation::Lifecycle(
                                ExecutionLifecycle::Settled {
                                    outcome: ExecutionOutcome::Completed { .. }
                                }
                            ),
                            ..
                        })
                    ));
                }
                measured(peer.confirm_processed(&processed));
            }
            other => return measured(Err(other)),
        }
    }
    assert_eq!(events, 7);
    if request.is_some() {
        assert_eq!(receipt, execution);
    }
    assert!(measured(peer.acknowledge_confirmed(3).await).is_some());
    measured(execution.ok_or("missing execution"))
}

#[derive(Clone, Copy)]
enum Case {
    Discover,
    Stream { sessions: usize, observers: usize },
}

async fn sample(case: Case) -> Duration {
    let host = ReferenceRuntime::new();
    let mut config = ServerConfig::default();
    config.connection.attachments_per_session = measured(NonZeroUsize::new(32).ok_or("limit"));
    let server = measured(ProtocolServer::with_runtime(config, host.binding()));
    let state = measured(raep_http::shared_state(
        server,
        auth::AllowAlice,
        auth::Authenticator,
        32,
    ));
    let app = raep_http::router(state);
    let listener = measured(tokio::net::TcpListener::bind("127.0.0.1:0").await);
    let address = measured(listener.local_addr());
    let (stop, shutdown) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                measured(shutdown.await);
            })
            .await
    });
    let elapsed = match case {
        Case::Discover => {
            let mut peer = connect(address).await;
            let start = Instant::now();
            let response = request(&mut peer, Request::Discover(DiscoverRequest {})).await;
            let elapsed = start.elapsed();
            assert!(matches!(response,Response::Discovery(d) if !d.agents.is_empty()));
            measured(peer.shutdown().await);
            elapsed
        }
        Case::Stream {
            sessions,
            observers,
        } => stream(address, sessions, observers).await,
    };
    measured(stop.send(()));
    measured(measured(task.await));
    elapsed
}

async fn stream(address: SocketAddr, sessions: usize, observers: usize) -> Duration {
    let mut groups = Vec::with_capacity(sessions);
    for _ in 0..sessions {
        groups.push(Audience::new(address, observers).await);
    }
    let start = Instant::now();
    join_all(groups.iter_mut().map(Audience::run)).await;
    let elapsed = start.elapsed();
    for group in &mut groups {
        group.close().await;
    }
    elapsed
}

pub(super) fn workloads(c: &mut Criterion) {
    let rt = runtime();
    let mut group = c.benchmark_group("v2/websocket_loopback");
    let audience = |observers| Case::Stream {
        sessions: 1,
        observers,
    };
    for (name, case) in [
        ("discover_round_trip", Case::Discover),
        ("submit_stream_ack", audience(0)),
        ("fanout_1_observer", audience(1)),
        ("fanout_4_observers", audience(4)),
        ("fanout_16_observers", audience(16)),
        (
            "concurrent_8_sessions",
            Case::Stream {
                sessions: 8,
                observers: 0,
            },
        ),
    ] {
        group.bench_function(name, |b| {
            b.iter_custom(|iterations| {
                rt.block_on(async {
                    let mut elapsed = Duration::ZERO;
                    for _ in 0..iterations {
                        let time = measured(
                            tokio::time::timeout(Duration::from_secs(15), sample(case)).await,
                        );
                        elapsed = measured(elapsed.checked_add(time).ok_or("duration overflow"));
                    }
                    elapsed
                })
            })
        });
    }
}
