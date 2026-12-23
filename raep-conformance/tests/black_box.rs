//! Complete carrier paths, using the public router and real runtime ports.
//! Pull SSE bodies explicitly so a revocation test cannot race kernel buffering.
#![cfg(test)]
use axum::{
    body::{to_bytes, Body},
    http::{Request as Http, StatusCode},
    response::Response as HttpReply,
    Router,
};
use futures_util::StreamExt;
use raep_conformance::reference_runtime::ReferenceRuntime;
use raep_ports::{
    Authentication, Authenticator as AuthPort, Authorization, Authorizer, BoxFuture, ScopeCheck,
};
use raep_reference::*;
use raep_server::{ProtocolServer, RuntimeBinding, ServerConfig};
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::time::timeout;
use tower::ServiceExt;
#[path = "support/auth.rs"]
mod auth;
#[path = "black_box/http.rs"]
mod http;
#[path = "black_box/socket.rs"]
mod socket;

fn now() -> i64 {
    i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}

#[derive(Clone, Default)]
struct Policy {
    deny_read: Arc<AtomicBool>,
    expiry: Option<i64>,
}
impl AuthPort for Policy {
    type Error = raep_http::auth::AuthError;
    fn authenticate<'a>(
        &'a self,
        credential: &'a str,
    ) -> BoxFuture<'a, Result<Authentication, Self::Error>> {
        Box::pin(async move {
            let mut identity = auth::Authenticator.authenticate(credential).await?;
            identity.expires_at_millis = self.expiry;
            Ok(identity)
        })
    }
    fn refresh<'a>(&'a self, c: &'a str) -> BoxFuture<'a, Result<Authentication, Self::Error>> {
        self.authenticate(c)
    }
}
impl Authorizer<ReferenceResource> for Policy {
    type Error = std::convert::Infallible;
    fn authorize<'a>(
        &'a self,
        p: &'a Principal,
        check: &'a ScopeCheck<ReferenceResource>,
    ) -> BoxFuture<'a, Result<Authorization, Self::Error>> {
        Box::pin(async move {
            if self.deny_read.load(Ordering::SeqCst)
                && check.scope == Scope::Standard(StandardScope::Observe)
            {
                return Ok(Authorization::Denied {
                    reason: "grant withdrawn".into(),
                });
            }
            auth::AllowAlice.authorize(p, check).await
        })
    }
}
fn app<A: Authorizer<ReferenceResource> + Send + Sync + 'static>(
    host: RuntimeBinding<ReferenceDomain>,
    policy: A,
    identity: Policy,
) -> Router {
    let server =
        ProtocolServer::<ReferenceDomain>::with_runtime(ServerConfig::default(), host).unwrap();
    raep_http::router(raep_http::shared_state(server, policy, identity, 8).unwrap())
}
fn negotiation() -> Frame {
    Envelope::new(
        FrameId::generate(),
        now(),
        (),
        Control::Negotiate(Negotiate {
            client: ClientId::generate(),
            domain: ReferenceDomain::identity().unwrap(),
            capabilities: vec![],
        }),
    )
    .into()
}
fn request(body: Request) -> Frame {
    Envelope::new(FrameId::generate(), now(), (), body).into()
}
fn create() -> Request {
    Request::Attach(AttachRequest {
        target: SessionTarget::Create(AgentId::new("demo").unwrap()),
        access: AttachAccess::AcquireController,
        invocation: InvocationId::generate(),
        after: None,
    })
}
fn submit(attachment: &Attachment, text: &str) -> SubmitRequest {
    SubmitRequest {
        attachment: attachment.attachment.clone(),
        invocation: InvocationId::generate(),
        message: Message {
            id: MessageId::generate(),
            content: Content::new(vec![ContentPart::Text(text.into())]).unwrap(),
        },
    }
}

async fn body(response: HttpReply) -> Vec<u8> {
    to_bytes(response.into_body(), 1_048_576)
        .await
        .unwrap()
        .to_vec()
}
struct HttpPeer {
    router: Router,
    connection: ConnectionId,
    binding: Attachment,
}

impl HttpPeer {
    async fn start(host: &ReferenceRuntime, policy: Policy) -> Self {
        let router = app(host.binding(), policy.clone(), policy);
        let info = Http::get("/raep/v2/info")
            .header("authorization", "Bearer alice")
            .body(Body::empty())
            .unwrap();
        let response = router.clone().oneshot(info).await.unwrap();
        assert!(matches!(
            serde_json::from_slice::<Frame>(&body(response).await).unwrap(),
            Frame::Control(Envelope {
                message: Control::Hello(_),
                ..
            })
        ));
        let response = Self::post(&router, None, negotiation()).await;
        let Frame::Control(Envelope {
            message: Control::Welcome(w),
            ..
        }) = serde_json::from_slice(&body(response).await).unwrap()
        else {
            panic!("negotiation failed")
        };
        let id = w.connection;
        let Response::Attached(binding) = Self::send(&router, &id, create(), StatusCode::OK).await
        else {
            panic!("attachment failed")
        };
        Self {
            router,
            connection: id,
            binding,
        }
    }
    async fn post(router: &Router, connection: Option<&ConnectionId>, frame: Frame) -> HttpReply {
        let mut req = Http::post("/raep/v2/commands")
            .header("authorization", "Bearer alice")
            .header("content-type", "application/json");
        if let Some(id) = connection {
            req = req.header("x-raep-connection-id", id.as_str())
        }
        router
            .clone()
            .oneshot(
                req.body(Body::from(serde_json::to_vec(&frame).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap()
    }
    async fn send(
        router: &Router,
        id: &ConnectionId,
        command: Request,
        status: StatusCode,
    ) -> Response {
        let frame = request(command);
        let correlation = frame.id().clone();
        let response = Self::post(router, Some(id), frame).await;
        let code = response.status();
        let bytes = body(response).await;
        assert_eq!(code, status, "{}", String::from_utf8_lossy(&bytes));
        let Frame::Response(reply) = serde_json::from_slice(&bytes).unwrap() else {
            panic!("expected response")
        };
        assert_eq!(reply.header.metadata.request, correlation);
        reply.message
    }
    async fn call(&self, command: Request, status: StatusCode) -> Response {
        Self::send(&self.router, &self.connection, command, status).await
    }
    async fn subscribe(&self, after: Option<&str>) -> HttpReply {
        let mut req = Http::get(format!("/raep/v2/sessions/{}/events", self.binding.session))
            .header("authorization", "Bearer alice")
            .header("x-raep-attachment-id", self.binding.attachment.as_str())
            .header("x-raep-connection-id", self.connection.as_str());
        if let Some(value) = after {
            req = req.header("last-event-id", value)
        }
        self.router
            .clone()
            .oneshot(req.body(Body::empty()).unwrap())
            .await
            .unwrap()
    }
    async fn begin(&self) -> ExecutionId {
        let Response::Accepted(result) = self
            .call(
                Request::Submit(submit(&self.binding, "hello")),
                StatusCode::OK,
            )
            .await
        else {
            panic!("submission denied")
        };
        result.execution
    }
}
