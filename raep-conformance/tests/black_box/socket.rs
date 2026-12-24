use super::*;
use futures_util::SinkExt;
use std::net::SocketAddr;
use tokio::{
    net::{TcpListener, TcpStream},
    sync::Semaphore,
    task::JoinSet,
};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{client::IntoClientRequest, Error, Message as Ws},
    MaybeTlsStream, WebSocketStream,
};

#[path = "interruption.rs"]
mod interruption;
#[path = "order.rs"]
mod order;
type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
async fn serve(router: Router) -> (SocketAddr, JoinSet<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let mut tasks = JoinSet::new();
    tasks.spawn(async move { axum::serve(listener, router).await.unwrap() });
    (address, tasks)
}
async fn upgrade(addr: SocketAddr, token: &str) -> Result<Socket, Error> {
    let mut request = format!("ws://{addr}/raep/v3/ws")
        .into_client_request()
        .unwrap();
    request
        .headers_mut()
        .insert("sec-websocket-protocol", "raep.v3".parse().unwrap());
    request
        .headers_mut()
        .insert("authorization", format!("Bearer {token}").parse().unwrap());
    connect_async(request).await.map(|(socket, _)| socket)
}
async fn send(socket: &mut Socket, frame: Frame) {
    socket
        .send(Ws::Text(serde_json::to_string(&frame).unwrap().into()))
        .await
        .unwrap();
}
async fn read(socket: &mut Socket) -> Ws {
    timeout(Duration::from_secs(5), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
}
async fn next(socket: &mut Socket) -> Frame {
    let Ws::Text(raw) = read(socket).await else {
        panic!("expected RAEP text")
    };
    serde_json::from_str(&raw).unwrap()
}
async fn connect(addr: SocketAddr) -> Socket {
    let mut socket = upgrade(addr, "alice").await.unwrap();
    assert!(matches!(
        next(&mut socket).await,
        Frame::Control(Envelope {
            message: Control::Hello(_),
            ..
        })
    ));
    send(&mut socket, negotiation()).await;
    assert!(matches!(
        next(&mut socket).await,
        Frame::Control(Envelope {
            message: Control::Welcome(_),
            ..
        })
    ));
    socket
}
async fn attach(socket: &mut Socket, req: Request) -> Attachment {
    send(socket, request(req)).await;
    let Frame::Response(Envelope {
        message: Response::Attached(binding),
        ..
    }) = next(socket).await
    else {
        panic!("no attachment")
    };
    binding
}

#[tokio::test]
async fn invalid_credentials_are_rejected_before_upgrade_and_http_errors_are_typed() {
    for (expiry, token) in [(None, "invalid"), (Some(0), "alice")] {
        let host = ReferenceRuntime::new();
        let (addr, _tasks) = serve(app(
            host.binding(),
            auth::AllowAlice,
            Policy {
                expiry,
                ..Policy::default()
            },
        ))
        .await;
        assert!(
            matches!(upgrade(addr,token).await,Err(Error::Http(r)) if r.status()==StatusCode::UNAUTHORIZED)
        );
        let response = reqwest::Client::new()
            .get(format!("http://{addr}/raep/v3/info"))
            .bearer_auth(token)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        let error: ProtocolError =
            serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
        assert_eq!(
            error.code,
            ErrorCode::Standard(StandardErrorCode::Unauthorized)
        );
        assert_eq!(host.session_count(), 0);
    }
}

#[tokio::test]
async fn slow_reader_receives_five_thousand_ordered_observations_without_loss() {
    let host = ReferenceRuntime::streaming();
    let (addr, _tasks) = serve(app(host.binding(), auth::AllowAlice, Policy::default())).await;
    let mut socket = connect(addr).await;
    let binding = attach(&mut socket, create()).await;
    send(
        &mut socket,
        request(Request::Submit(submit(&binding, "stream"))),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut accepted = None;
    let mut count = 0_u64;
    while count < 5000 || accepted.is_none() {
        match next(&mut socket).await {
            Frame::Response(Envelope {
                message: Response::Accepted(reply),
                ..
            }) => assert!(accepted.replace(reply.execution).is_none()),
            Frame::Event(observation) => {
                count = count.checked_add(1).unwrap();
                assert_eq!(observation.header.metadata.position.sequence.get(), count);
                assert_eq!(observation.header.metadata.position.stream, binding.stream);
                assert_eq!(observation.message.is_terminal(), count == 5000);
            }
            other => panic!("unexpected frame {other:?}"),
        }
    }
    assert_eq!(count, 5000);
    assert_eq!(host.execution_count(), 1);
}

#[derive(Clone)]
struct Gate {
    scope: StandardScope,
    armed: Arc<AtomicBool>,
    entered: Arc<Semaphore>,
    release: Arc<Semaphore>,
    policy: Policy,
}
impl Gate {
    fn new(scope: StandardScope) -> Self {
        Self {
            scope,
            armed: Arc::new(AtomicBool::new(false)),
            entered: Arc::new(Semaphore::new(0)),
            release: Arc::new(Semaphore::new(0)),
            policy: Policy::default(),
        }
    }
    async fn blocked(&self) {
        timeout(Duration::from_secs(5), self.entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
    }
}
impl Authorizer<ReferenceResource> for Gate {
    type Error = std::convert::Infallible;
    fn authorize<'a>(
        &'a self,
        p: &'a Principal,
        check: &'a ScopeCheck<ReferenceResource>,
    ) -> BoxFuture<'a, Result<Authorization, Self::Error>> {
        Box::pin(async move {
            if check.scope == Scope::Standard(self.scope.clone())
                && self.armed.swap(false, Ordering::SeqCst)
            {
                self.entered.add_permits(1);
                self.release.acquire().await.unwrap().forget();
            }
            self.policy.authorize(p, check).await
        })
    }
}

async fn queued(expiry: Option<i64>) -> (Socket, Gate, JoinSet<()>) {
    let gate = Gate::new(StandardScope::Observe);
    let host = ReferenceRuntime::streaming();
    let (addr, tasks) = serve(app(
        host.binding(),
        gate.clone(),
        Policy {
            expiry,
            ..Policy::default()
        },
    ))
    .await;
    let mut socket = connect(addr).await;
    let binding = attach(&mut socket, create()).await;
    send(
        &mut socket,
        request(Request::Submit(submit(&binding, "stream"))),
    )
    .await;
    loop {
        if let Frame::Event(event) = next(&mut socket).await {
            assert_eq!(event.header.metadata.position.sequence.get(), 1);
            break;
        }
    }
    gate.armed.store(true, Ordering::SeqCst);
    gate.blocked().await;
    (socket, gate, tasks)
}
#[tokio::test]
async fn expired_socket_closes_with_4001_while_delivery_is_backlogged() {
    let (mut socket, _gate, _tasks) = queued(Some(now().saturating_add(1500))).await;
    loop {
        match read(&mut socket).await {
            Ws::Text(raw) => {
                if let Frame::Event(e) = serde_json::from_str(&raw).unwrap() {
                    assert!(!e.message.is_terminal())
                }
            }
            Ws::Close(Some(reason)) => {
                assert_eq!(u16::from(reason.code), 4001);
                break;
            }
            other => panic!("unexpected {other:?}"),
        }
    }
}
#[tokio::test]
async fn revocation_interrupts_pending_delivery_at_the_authorization_boundary() {
    let (mut socket, gate, _tasks) = queued(None).await;
    gate.policy.deny_read.store(true, Ordering::SeqCst);
    gate.release.add_permits(1);
    loop {
        match next(&mut socket).await {
            Frame::Event(e) => assert!(!e.message.is_terminal()),
            Frame::Response(Envelope {
                message: Response::Accepted(_),
                ..
            }) => {}
            Frame::Control(Envelope {
                message: Control::DeliveryInterrupted(interruption),
                ..
            }) => {
                assert_eq!(
                    interruption.error.code,
                    ErrorCode::Standard(StandardErrorCode::Forbidden)
                );
                break;
            }
            other => panic!("unexpected {other:?}"),
        }
    }
}
