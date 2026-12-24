//! Only loopback traffic. Exercise the portable client against the public router.
#![cfg(test)]
use raep_client::{Carrier, Client, Delivery};
use raep_conformance::reference_runtime::ReferenceRuntime;
use raep_http::auth::{AllowAll, AuthError};
use raep_net::{Endpoint, Limits, NetworkCarrier, NetworkError};
use raep_ports::{Authentication, Authenticator, BoxFuture};
use raep_reference::*;
use raep_server::{ProtocolServer, ServerConfig};
use std::time::Duration;
use tokio::{net::TcpListener, task::JoinSet, time::timeout};

struct Token;
impl Authenticator for Token {
    type Error = AuthError;
    fn authenticate<'a>(
        &'a self,
        token: &'a str,
    ) -> BoxFuture<'a, Result<Authentication, AuthError>> {
        Box::pin(async move {
            if token != "alice" {
                return Err(AuthError::Invalid);
            }
            Ok(Authentication {
                principal: Principal {
                    subject: SubjectId::new("alice").unwrap(),
                    tenant: None,
                },
                expires_at_millis: None,
            })
        })
    }
    fn refresh<'a>(&'a self, token: &'a str) -> BoxFuture<'a, Result<Authentication, AuthError>> {
        self.authenticate(token)
    }
}

async fn host() -> (String, ReferenceRuntime, JoinSet<()>) {
    let host = ReferenceRuntime::new();
    let server = ProtocolServer::with_runtime(ServerConfig::default(), host.binding()).unwrap();
    let app = raep_http::router(raep_http::shared_state(server, AllowAll, Token, 4).unwrap());
    let (origin, tasks) = serve(app).await;
    (origin, host, tasks)
}
async fn serve(app: axum::Router) -> (String, JoinSet<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let mut tasks = JoinSet::new();
    tasks.spawn(async move { axum::serve(listener, app).await.unwrap() });
    (origin, tasks)
}

fn offer() -> Negotiate {
    Negotiate {
        client: ClientId::generate(),
        domain: ReferenceDomain::identity().unwrap(),
        capabilities: vec![],
    }
}

fn frame(request: Request) -> Envelope<Request> {
    Envelope::new(FrameId::generate(), 0, (), request)
}

fn attach(target: SessionTarget) -> AttachRequest {
    AttachRequest {
        target,
        invocation: InvocationId::generate(),
        access: AttachAccess::AcquireController,
        after: None,
    }
}

async fn connect(
    carrier: NetworkCarrier<ReferenceDomain>,
) -> Client<ReferenceDomain, NetworkCarrier<ReferenceDomain>> {
    let mut client = Client::connect(carrier, offer(), 8).await.unwrap();
    client
        .send(frame(Request::Attach(attach(SessionTarget::Create(
            AgentId::new("demo").unwrap(),
        )))))
        .await
        .unwrap();
    let attached = client.receive().await.unwrap().unwrap();
    assert!(matches!(
        attached.frame,
        Frame::Response(Envelope {
            message: Response::Attached(_),
            ..
        })
    ));
    client
}

async fn exercise(ws_first: bool) {
    let (origin, runtime, _tasks) = host().await;
    let ep = Endpoint::new(&origin, "alice").unwrap();
    let ws = ep.websocket::<ReferenceDomain>().await.unwrap();
    let http = ep.http_sse::<ReferenceDomain>().await.unwrap();
    let (first, second) = if ws_first { (ws, http) } else { (http, ws) };
    let mut client = connect(first).await;
    let binding = client.attachment().unwrap().clone();
    // No control success response: the next frame must belong to submit.
    client.replay(0).await.unwrap();
    let id = client
        .send(frame(Request::Submit(SubmitRequest {
            attachment: binding.attachment,
            invocation: InvocationId::generate(),
            message: Message {
                id: MessageId::generate(),
                content: Content::new(vec![ContentPart::Text("bounded".into())]).unwrap(),
            },
        })))
        .await
        .unwrap();
    let mut receipt = false;
    let mut received = 0_u64;
    while !receipt || received < 2 {
        let item = client.receive().await.unwrap().unwrap();
        match &item.frame {
            Frame::Response(answer) => {
                assert_eq!(answer.header.metadata.request, id);
                assert!(matches!(answer.message, Response::Accepted(_)));
                receipt = true;
            }
            Frame::Event(_) => {
                received = received.checked_add(1).unwrap();
                assert_eq!(item.delivery, Delivery::Deliver { sequence: received });
                if received == 1 {
                    client.confirm_processed(&item).unwrap();
                }
            }
            _ => panic!("unexpected control"),
        }
    }
    assert!(client.acknowledge_confirmed(0).await.unwrap().is_some());
    assert_eq!(client.cursor().unwrap().sequence.get(), 1);
    client
        .reconnect(second, attach(SessionTarget::Existing(binding.session)), 0)
        .await
        .unwrap();
    let response = client.receive().await.unwrap().unwrap();
    assert!(matches!(
        response.frame,
        Frame::Response(Envelope {
            message: Response::Attached(_),
            ..
        })
    ));
    assert_eq!(client.attachment().unwrap().stream, binding.stream);
    for sequence in 2..=7 {
        let item = client.receive().await.unwrap().unwrap();
        assert_eq!(item.delivery, Delivery::Deliver { sequence });
        let Frame::Event(event) = &item.frame else {
            panic!("expected observation")
        };
        assert_eq!(event.message.is_terminal(), sequence == 7);
        client.confirm_processed(&item).unwrap();
    }
    client.acknowledge_confirmed(0).await.unwrap();
    client.shutdown().await.unwrap();
    assert_eq!(runtime.execution_count(), 1);
}

#[tokio::test]
async fn reconnect_both_directions_preserves_only_confirmed_progress() {
    for ws_first in [false, true] {
        timeout(Duration::from_secs(10), exercise(ws_first))
            .await
            .unwrap();
    }
}

#[test]
fn origin_and_token_are_never_inferred_or_forwarded() {
    for origin in [
        "http://example.com",
        "http://localhost",
        "https://user:pw@example.com",
        "https://example.com/p",
        "https://example.com/p/..",
        "https://example.com?x=1",
        "https://example.com/#frag",
        "ws://127.0.0.1",
    ] {
        assert!(Endpoint::new(origin, "alice").is_err());
    }
    assert!(Endpoint::new("https://example.com/", "ok").is_ok());
    assert!(Endpoint::new("http://[::1]:1234", "ok").is_ok());
    for token in ["", "Bearer token", "alice\r\nother"] {
        assert!(Endpoint::new("http://127.0.0.1", token).is_err());
    }
}

#[tokio::test]
async fn cancelled_ws_read_resumes_and_shutdown_remains_idempotent() {
    let (origin, _, _tasks) = host().await;
    let mut carrier = Endpoint::new(&origin, "alice")
        .unwrap()
        .websocket::<ReferenceDomain>()
        .await
        .unwrap();
    assert!(carrier.recv().await.unwrap().is_some());
    carrier
        .send(Frame::Control(Envelope::new(
            FrameId::generate(),
            0,
            (),
            Control::Negotiate(offer()),
        )))
        .await
        .unwrap();
    assert!(carrier.recv().await.unwrap().is_some());
    assert!(timeout(Duration::from_millis(25), carrier.recv())
        .await
        .is_err());
    let request = frame(Request::Attach(attach(SessionTarget::Create(
        AgentId::new("demo").unwrap(),
    ))));
    let id = request.header.id.clone();
    carrier.send(Frame::Request(request)).await.unwrap();
    let Some(Frame::Response(answer)) = carrier.recv().await.unwrap() else {
        panic!("expected attach reply")
    };
    assert_eq!(answer.header.metadata.request, id);
    assert!(matches!(answer.message, Response::Attached(_)));
    carrier.shutdown().await.unwrap();
    carrier.shutdown().await.unwrap();
}

#[tokio::test]
async fn auth_deadline_and_frame_caps_fail_closed_without_disclosing_tokens() {
    let (origin, _, _tasks) = host().await;
    let wrong = Endpoint::new(&origin, "private").unwrap();
    for result in [
        wrong.http_sse::<ReferenceDomain>().await,
        wrong.websocket::<ReferenceDomain>().await,
    ] {
        let Err(error) = result else {
            panic!("bad credentials accepted")
        };
        assert!(!format!("{error:?}").contains("private"));
    }
    let small = Endpoint::new(&origin, "alice")
        .unwrap()
        .with_limits(Limits {
            frame_bytes: 8,
            ..Default::default()
        })
        .unwrap();
    assert!(matches!(
        small.http_sse::<ReferenceDomain>().await,
        Err(NetworkError::Capacity)
    ));
    let mut socket = small.websocket::<ReferenceDomain>().await.unwrap();
    assert!(matches!(socket.recv().await, Err(NetworkError::Capacity)));
    let short = Endpoint::new(&origin, "alice")
        .unwrap()
        .with_limits(Limits {
            io_timeout: Duration::from_millis(50),
            ..Default::default()
        })
        .unwrap();
    let mut client = connect(short.http_sse::<ReferenceDomain>().await.unwrap()).await;
    assert!(client.receive().await.is_err());
    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn redirects_are_not_followed() {
    let app = axum::Router::new()
        .route(
            "/raep/v3/info",
            axum::routing::get(|| async { axum::response::Redirect::temporary("/other") }),
        )
        .route(
            "/other",
            axum::routing::get(|| async { axum::http::StatusCode::IM_A_TEAPOT }),
        );
    let (origin, _tasks) = serve(app).await;
    let endpoint = Endpoint::new(&origin, "alice").unwrap();
    assert!(matches!(
        endpoint.http_sse::<ReferenceDomain>().await,
        Err(NetworkError::Status(307))
    ));
}

#[path = "network/recovery.rs"]
mod recovery;

#[path = "network/interactive.rs"]
mod interactive;

#[path = "network/scoped_create.rs"]
mod scoped_create;
