//! Public client boundaries against typed independent carrier scripts.
#![cfg(test)]
use raep_client::*;
use raep_reference::*;
use std::{
    collections::VecDeque,
    future::Future,
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
};

#[path = "client/interruption.rs"]
mod interruption;
#[path = "client/recovery.rs"]
mod recovery;
#[path = "client/selectable.rs"]
mod selectable;
#[path = "client/stream.rs"]
mod stream;

fn run<F: Future>(future: F) -> F::Output {
    let mut cx = Context::from_waker(Waker::noop());
    let mut future = std::pin::pin!(future);
    match future.as_mut().poll(&mut cx) {
        Poll::Ready(result) => result,
        Poll::Pending => panic!("script unexpectedly blocked"),
    }
}
#[derive(Default, Clone)]
struct Script {
    inbound: Arc<Mutex<VecDeque<Frame>>>,
    outbound: Arc<Mutex<Vec<Frame>>>,
    fault: Arc<Mutex<Option<Fault>>>,
}
#[derive(Clone, Copy, Debug)]
enum Fault {
    ReadWait,
    ReadError,
    Write,
    Stall,
    Close,
}
impl Script {
    fn push(&self, frame: Frame) {
        self.inbound.lock().unwrap().push_back(frame)
    }
    fn ready() -> Self {
        let s = Self::default();
        s.push(control(Control::Hello(Hello {
            server_version: "peer".into(),
            domain: ReferenceDomain::identity().unwrap(),
            capabilities: vec![],
            limits: HelloLimits {
                max_frame_bytes: 65536,
                replay_buffer_events: 16,
            },
        })));
        s.push(control(Control::Welcome(Welcome {
            connection: ConnectionId::generate(),
            domain: ReferenceDomain::identity().unwrap(),
            capabilities: CapabilitySet::new(),
        })));
        s
    }
    fn answer(&self, id: FrameId, body: Response) {
        self.push(Envelope::new(FrameId::generate(), 1, Correlation { request: id }, body).into());
    }
    fn last(&self) -> Frame {
        self.outbound.lock().unwrap().last().unwrap().clone()
    }
}
impl CancelSafeRead<ReferenceDomain> for Script {}
impl Carrier<ReferenceDomain> for Script {
    type Error = std::io::Error;
    async fn send(&mut self, frame: Frame) -> Result<(), Self::Error> {
        self.outbound.lock().unwrap().push(frame);
        let fault = self.fault.lock().unwrap().take();
        match fault {
            Some(Fault::Write) => Err(std::io::Error::other("disconnected after write")),
            Some(Fault::Stall) => std::future::pending().await,
            _ => Ok(()),
        }
    }
    async fn recv(&mut self) -> Result<Option<Frame>, Self::Error> {
        let fault = self.fault.lock().unwrap().take();
        match fault {
            Some(Fault::ReadWait) => std::future::pending().await,
            Some(Fault::ReadError) => Err(std::io::Error::other("read failed")),
            _ => Ok(self.inbound.lock().unwrap().pop_front()),
        }
    }
    async fn shutdown(&mut self) -> Result<(), Self::Error> {
        let fault = self.fault.lock().unwrap().take();
        if matches!(fault, Some(Fault::Close)) {
            std::future::pending().await
        } else {
            Ok(())
        }
    }
}
fn control(body: Control) -> Frame {
    Envelope::new(FrameId::generate(), 1, (), body).into()
}
fn offer() -> Negotiate {
    Negotiate {
        client: ClientId::generate(),
        domain: ReferenceDomain::identity().unwrap(),
        capabilities: vec![],
    }
}
fn request(body: Request) -> Envelope<Request> {
    Envelope::new(FrameId::generate(), 1, (), body)
}
fn discover() -> Envelope<Request> {
    request(Request::Discover(DiscoverRequest {}))
}
fn session() -> SessionId {
    SessionId::new("s").unwrap()
}
fn stream_id() -> StreamId {
    StreamId::new("stream").unwrap()
}
fn attach() -> AttachRequest {
    AttachRequest {
        target: SessionTarget::Existing(session()),
        access: AttachAccess::AcquireController,
        invocation: InvocationId::generate(),
        after: None,
    }
}
fn binding() -> Attachment {
    Attachment {
        session: session(),
        stream: stream_id(),
        mode: AttachMode::Controller,
        attachment: AttachmentId::generate(),
        high_water: Sequence::new(8),
    }
}
fn connected(capacity: usize) -> (Client<ReferenceDomain, Script>, Script) {
    let script = Script::ready();
    let mut client = run(Client::connect(script.clone(), offer(), capacity)).unwrap();
    let id = run(client.send(request(Request::Attach(attach())))).unwrap();
    script.answer(id, Response::Attached(binding()));
    let processed = run(client.receive()).unwrap().unwrap();
    assert!(matches!(processed.correlation, Correlated::Answer { .. }));
    (client, script)
}
fn event(seq: u64) -> Envelope<Event> {
    Envelope::new(
        FrameId::generate(),
        1,
        EventPosition {
            session: session(),
            position: StreamPosition {
                stream: stream_id(),
                sequence: Sequence::new(seq).unwrap(),
            },
            request: None,
        },
        Event::Execution(ExecutionObservationPayload {
            execution_id: ExecutionId::new("opaque+/ execution").unwrap(),
            observation: ExecutionObservation::Lifecycle(ExecutionLifecycle::Active),
        }),
    )
}
#[test]
fn negotiation_requires_hello_and_valid_intersection() {
    assert!(matches!(
        run(Client::connect(Script::default(), offer(), 8)),
        Err(ConnectError::Negotiation)
    ));
    let script = Script::ready();
    script.inbound.lock().unwrap().pop_back();
    script.push(control(Control::Welcome(Welcome {
        connection: ConnectionId::generate(),
        domain: ReferenceDomain::identity().unwrap(),
        capabilities: [StandardCapability::Presentation].into_iter().collect(),
    })));
    assert!(matches!(
        run(Client::connect(script, offer(), 8)),
        Err(ConnectError::Negotiation)
    ));
    assert!(matches!(
        run(Client::connect(Script::ready(), offer(), 0)),
        Err(ConnectError::Client(ClientError::InvalidCapacity))
    ));
    let mut hello = serde_json::to_value(control(Control::Heartbeat(Heartbeat {}))).unwrap();
    hello["header"]["version"] = "1.0".into();
    assert!(serde_json::from_value::<Frame>(hello).is_err());
}
#[test]
fn pending_request_survives_related_observations_and_unsequenced_control() {
    let (mut c, s) = connected(4);
    let id = run(c.send(discover())).unwrap();
    let mut related = event(1);
    related.header.metadata.request = Some(id.clone());
    s.push(related.into());
    s.push(control(Control::Heartbeat(Heartbeat {})));
    s.answer(
        id.clone(),
        Response::Discovery(DiscoveryResult {
            agents: vec![],
            operations: vec![],
        }),
    );
    assert!(
        matches!(run(c.receive()).unwrap().unwrap().correlation,Correlated::RelatedEvent{request,..} if request==id)
    );
    assert_eq!(
        run(c.receive()).unwrap().unwrap().delivery,
        Delivery::Unsequenced
    );
    assert_eq!(c.pending(), 1);
    assert!(
        matches!(run(c.receive()).unwrap().unwrap().correlation,Correlated::Answer{request,..} if request==id)
    );
    assert_eq!(c.pending(), 0);
}
#[test]
fn full_correlation_does_not_evict_or_send_and_forget_releases() {
    let (mut c, s) = connected(1);
    let req = discover();
    let id = run(c.send(req.clone())).unwrap();
    let last = s.last();
    assert!(matches!(
        run(c.send(req)),
        Err(SendError::Client(ClientError::DuplicateRequest))
    ));
    assert!(matches!(
        run(c.send(discover())),
        Err(SendError::Client(ClientError::CorrelationFull { .. }))
    ));
    assert_eq!(s.last(), last);
    assert!(c.forget(&id));
    assert!(!c.forget(&id));
    let second = run(c.send(discover())).unwrap();
    s.answer(
        id,
        Response::Discovery(DiscoveryResult {
            agents: vec![],
            operations: vec![],
        }),
    );
    assert!(matches!(
        run(c.receive()).unwrap().unwrap().correlation,
        Correlated::UnknownReference { .. }
    ));
    assert!(c.forget(&second));
}
#[test]
fn cancel_preserves_opaque_identity_and_correlates_only_the_actual_execution() {
    let (mut c, s) = connected(2);
    let execution = ExecutionId::new("opaque+τ/1").unwrap();
    let cancel = CancelRequest {
        execution,
        attachment: c.attachment().unwrap().attachment.clone(),
        invocation: InvocationId::generate(),
    };
    let id = run(c.send(request(Request::Cancel(cancel.clone())))).unwrap();
    assert!(matches!(s.last(),Frame::Request(frame) if frame.message==Request::Cancel(cancel)));
    s.answer(id, Response::CancellationRequested(ExecutionId::generate()));
    assert!(matches!(
        run(c.receive()),
        Err(NextError::Client(ClientError::Protocol))
    ));
    assert_eq!(c.take_unresolved_requests().len(), 1);
}

#[test]
fn unselected_scoped_create_writes_no_frame() {
    let scripted = Script::ready();
    let mut options = offer();
    options.capabilities.push(AdvertisedCapability::Known(
        StandardCapability::ScopedCreate,
    ));
    let mut client = run(Client::connect(scripted.clone(), options, 8)).unwrap();
    let before = scripted.outbound.lock().unwrap().len();
    let scope = AttachRequest {
        target: SessionTarget::ScopedCreate {
            target: AgentId::new("agent").unwrap(),
            evidence: AdmissionEvidence::new(vec![11, 37]).unwrap(),
        },
        ..attach()
    };
    assert!(matches!(
        run(client.send(request(Request::Attach(scope)))),
        Err(SendError::Client(ClientError::CapabilityRequired))
    ));
    assert_eq!(scripted.outbound.lock().unwrap().len(), before);
    assert_eq!(client.pending(), 0);
    run(client.send(discover())).unwrap();
}
