//! HTTP peer specialized to the second domain, using the real Axum router and
//! transport codec.
use super::*;
use axum::{
    body::{to_bytes, Body},
    http::{Request as Http, StatusCode},
    Router,
};
use raep_ports::{Authentication, Authorization, Authorizer, BoxFuture, ScopeCheck};
use raep_server::{ConnectionContext, ProtocolServer, RuntimeBinding, ServerConfig};
use raep_transport::WebSocketCodec;
use std::sync::{Arc, Mutex};
use tower::ServiceExt;

/// Authorizer that records every check and allows it.
#[derive(Clone, Default)]
pub struct RecordingPolicy {
    pub checks: Arc<Mutex<Vec<ScopeCheck<ServiceResource>>>>,
}

impl Authorizer<ServiceResource> for RecordingPolicy {
    type Error = std::convert::Infallible;

    fn authorize<'a>(
        &'a self,
        _principal: &'a Principal,
        check: &'a ScopeCheck<ServiceResource>,
    ) -> BoxFuture<'a, Result<Authorization, Self::Error>> {
        self.checks.lock().unwrap().push(check.clone());
        Box::pin(async { Ok(Authorization::Allowed) })
    }
}

/// Shared HTTP state for the service domain.
pub type State = raep_http::Shared<ServiceDomain, RecordingPolicy, auth::Authenticator>;

/// One negotiated, attached HTTP peer.
pub struct ServicePeer {
    pub state: State,
    pub router: Router,
    pub connection: ConnectionId,
    pub context: ConnectionContext,
    pub policy: RecordingPolicy,
    pub binding: Attachment,
}

fn now() -> i64 {
    i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}

async fn post(
    router: &Router,
    connection: Option<&ConnectionId>,
    frame: &Frame<ServiceDomain>,
) -> (StatusCode, Option<Frame<ServiceDomain>>) {
    let bytes = WebSocketCodec::new(1_048_576).encode(frame).unwrap();
    let mut request = Http::post("/raep/v2/commands")
        .header("authorization", "Bearer alice")
        .header("content-type", "application/json");
    if let Some(id) = connection {
        request = request.header("x-raep-connection-id", id.as_str());
    }
    let response = router
        .clone()
        .oneshot(request.body(Body::from(bytes)).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), 1_048_576).await.unwrap();
    let decoded = if body.is_empty() {
        None
    } else {
        Some(
            WebSocketCodec::new(1_048_576)
                .decode_text::<ServiceDomain>(&body)
                .unwrap(),
        )
    };
    (status, decoded)
}

impl ServicePeer {
    /// Starts a real router with the service-domain runtime and presentation.
    pub async fn start(host: &ServiceHost) -> Self {
        Self::start_with_presentation(
            host,
            Arc::new(ServiceDashboard {
                contract: inspect_contract(),
            }),
        )
        .await
    }

    /// Starts a real router with a caller-supplied domain presentation provider.
    pub async fn start_with_presentation(
        host: &ServiceHost,
        presentation: Arc<dyn raep_ports::Presentation<ServiceDomain>>,
    ) -> Self {
        let host = Arc::new(host.clone());
        let runtime = RuntimeBinding::<ServiceDomain>::new(
            host.clone(),
            host.clone(),
            host.clone(),
            host.clone(),
            host.clone(),
            host.clone(),
            build_registry().unwrap(),
        )
        .with_presentation(presentation)
        .with_steering(host.clone())
        .with_streaming_input(host.clone());
        let server =
            ProtocolServer::<ServiceDomain>::with_runtime(ServerConfig::default(), runtime)
                .unwrap();
        let policy = RecordingPolicy::default();
        let state =
            raep_http::shared_state(server, policy.clone(), auth::Authenticator, 8).unwrap();
        let router = raep_http::router(state.clone());
        let negotiation = Frame::Control(Envelope::new(
            FrameId::generate(),
            now(),
            (),
            Control::Negotiate(Negotiate {
                client: ClientId::generate(),
                domain: ServiceDomain::identity().unwrap(),
                capabilities: vec![
                    AdvertisedCapability::Known(StandardCapability::Presentation),
                    AdvertisedCapability::Known(StandardCapability::Steering),
                    AdvertisedCapability::Known(StandardCapability::StreamingInput),
                ],
            }),
        ));
        let (status, reply) = post(&router, None, &negotiation).await;
        assert_eq!(status, StatusCode::OK);
        let Some(Frame::Control(Envelope {
            message: Control::Welcome(welcome),
            ..
        })) = reply
        else {
            panic!("negotiation failed")
        };
        let connection = welcome.connection;
        let context = state
            .server()
            .connection(
                &connection,
                &Authentication {
                    principal: Principal {
                        subject: SubjectId::new("alice").unwrap(),
                        tenant: None,
                    },
                    expires_at_millis: None,
                },
                now(),
            )
            .unwrap();
        let attach = Request::Attach(AttachRequest {
            target: SessionTarget::Create(ServiceRequest {
                service: "diagnostics".into(),
                channel: "ops".into(),
            }),
            access: AttachAccess::AcquireController,
            after: None,
            invocation: InvocationId::generate(),
        });
        let (status, reply) = post(
            &router,
            Some(&connection),
            &Envelope::new(FrameId::generate(), now(), (), attach).into(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let Some(Frame::Response(Envelope {
            message: Response::Attached(binding),
            ..
        })) = reply
        else {
            panic!("attachment failed")
        };
        Self {
            state,
            router,
            connection,
            context,
            policy,
            binding,
        }
    }

    /// Sends one request through HTTP and returns the HTTP status and response.
    pub async fn exchange(
        &self,
        request: Request<ServiceDomain>,
    ) -> (StatusCode, Response<ServiceDomain>) {
        let frame: Frame<ServiceDomain> =
            Envelope::new(FrameId::generate(), now(), (), request).into();
        let expected = frame.id().clone();
        let (status, reply) = post(&self.router, Some(&self.connection), &frame).await;
        let Some(Frame::Response(envelope)) = reply else {
            panic!("missing response frame")
        };
        assert_eq!(envelope.header.metadata.request, expected);
        (status, envelope.message)
    }

    /// Sends one request and requires an accepted HTTP 200 response.
    pub async fn call(&self, request: Request<ServiceDomain>) -> Response<ServiceDomain> {
        let (status, response) = self.exchange(request).await;
        assert_eq!(status, StatusCode::OK, "{response:?}");
        response
    }

    /// Reads events through the production delivery path until `done` holds,
    /// advancing the emitted ceiling after each event.
    pub async fn wait_events(
        &self,
        mut done: impl FnMut(&[Envelope<Event<ServiceDomain>>]) -> bool,
    ) -> Vec<Envelope<Event<ServiceDomain>>> {
        let mut events = Vec::new();
        while !done(&events) {
            let batch = tokio::time::timeout(
                std::time::Duration::from_secs(3),
                self.state.server().next_events(
                    &self.context,
                    &self.binding.attachment,
                    &self.policy,
                    16,
                ),
            )
            .await
            .expect("timed out waiting for service-domain events")
            .unwrap();
            for event in batch {
                self.state
                    .server()
                    .record_emitted(
                        &self.context,
                        &self.binding.attachment,
                        &event.header.metadata.position,
                    )
                    .unwrap();
                events.push(event);
            }
        }
        events
    }

    /// Starts a submission and returns its execution identity.
    pub async fn submit(&self, message: ServiceMessage) -> ExecutionId {
        let response = self
            .call(Request::Submit(SubmitRequest {
                attachment: self.binding.attachment.clone(),
                invocation: InvocationId::generate(),
                message,
            }))
            .await;
        let Response::Accepted(accepted) = response else {
            panic!("submission failed: {response:?}")
        };
        accepted.execution
    }
}
