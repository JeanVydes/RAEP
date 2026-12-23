//! This crate depends only on `raep-client` and its concrete domain crate.
//! It builds requests, interprets responses and observations, and validates
//! a presentation without importing `raep-types`, `raep-ports` or the server.
use raep_client::types::*;
use raep_client::{Carrier, Client, Correlated, Delivery};
use service_domain::{Panel, ServiceDomain};
use std::collections::VecDeque;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

#[derive(Clone, Default)]
struct Script {
    inbound: Arc<Mutex<VecDeque<Frame<ServiceDomain>>>>,
    outbound: Arc<Mutex<Vec<Frame<ServiceDomain>>>>,
}

impl Script {
    fn push(&self, frame: Frame<ServiceDomain>) {
        self.inbound.lock().unwrap().push_back(frame);
    }
    fn control(message: Control) -> Frame<ServiceDomain> {
        Frame::Control(Envelope::new(FrameId::generate(), 0, (), message))
    }
}

impl Carrier<ServiceDomain> for Script {
    type Error = std::io::Error;
    async fn send(&mut self, frame: Frame<ServiceDomain>) -> Result<(), Self::Error> {
        self.outbound.lock().unwrap().push(frame);
        Ok(())
    }
    async fn recv(&mut self) -> Result<Option<Frame<ServiceDomain>>, Self::Error> {
        Ok(self.inbound.lock().unwrap().pop_front())
    }
}

fn block_on<F: Future>(future: F) -> F::Output {
    let mut context = Context::from_waker(Waker::noop());
    let mut future = Box::pin(future);
    loop {
        if let Poll::Ready(value) = future.as_mut().poll(&mut context) {
            return value;
        }
        std::thread::yield_now();
    }
}

#[test]
fn external_consumer_builds_requests_and_interprets_responses() {
    let script = Script::default();
    script.push(Script::control(Control::Hello(Hello {
        server_version: "external-peer".into(),
        domain: ServiceDomain::identity().unwrap(),
        capabilities: vec![AdvertisedCapability::Known(StandardCapability::Presentation)],
        limits: HelloLimits {
            max_frame_bytes: 65_536,
            replay_buffer_events: 8,
        },
    })));
    script.push(Script::control(Control::Welcome(Welcome {
        connection: ConnectionId::generate(),
        domain: ServiceDomain::identity().unwrap(),
        capabilities: [StandardCapability::Presentation].into_iter().collect(),
    })));
    let offer = Negotiate {
        client: ClientId::generate(),
        domain: ServiceDomain::identity().unwrap(),
        capabilities: vec![AdvertisedCapability::Known(StandardCapability::Presentation)],
    };
    let mut client = block_on(Client::<ServiceDomain, Script>::connect(
        script.clone(),
        offer,
        8,
    ))
    .unwrap();
    assert!(client
        .handshake()
        .welcome
        .capabilities
        .contains(StandardCapability::Presentation));

    let attach_id = block_on(client.send(Envelope::new(
        FrameId::generate(),
        0,
        (),
        Request::Attach(AttachRequest {
            target: SessionTarget::Create("diagnostics".into()),
            access: AttachAccess::AcquireController,
            after: None,
            invocation: InvocationId::generate(),
        }),
    )))
    .unwrap();
    let binding = Attachment {
        session: SessionId::generate(),
        stream: StreamId::generate(),
        attachment: AttachmentId::generate(),
        mode: AttachMode::Controller,
        high_water: None,
    };
    script.push(Frame::Response(Envelope::new(
        FrameId::generate(),
        0,
        Correlation { request: attach_id },
        Response::Attached(binding.clone()),
    )));
    let attached = block_on(client.receive()).unwrap().unwrap();
    assert!(matches!(attached.correlation, Correlated::Answer { .. }));

    let presentation_id = block_on(client.send(Envelope::new(
        FrameId::generate(),
        0,
        (),
        Request::Presentation(ResourceRequest {
            attachment: binding.attachment.clone(),
            resource: ResourceRef::Session(binding.session.clone()),
        }),
    )))
    .unwrap();
    script.push(Frame::Response(Envelope::new(
        FrameId::generate(),
        0,
        Correlation {
            request: presentation_id,
        },
        Response::Presentation(View {
            id: ViewId::generate(),
            resource: ResourceRef::Session(binding.session.clone()),
            revision: 1,
            title: Some("Service".into()),
            accessible_label: None,
            root: Panel {
                title: "Diagnostics".into(),
            },
            metadata: Default::default(),
            fallback: None,
        }),
    )));
    let processed = block_on(client.receive()).unwrap().unwrap();
    let Frame::Response(response) = processed.frame else {
        panic!("expected response")
    };
    let Response::Presentation(view) = response.message else {
        panic!("expected presentation")
    };
    let validated = ValidatedView::<ServiceDomain>::new(view, &PresentationLimits::default()).unwrap();
    assert!(validated.operations().is_empty());

    let submit_id = block_on(client.send(Envelope::new(
        FrameId::generate(),
        0,
        (),
        Request::Submit(SubmitRequest {
            attachment: binding.attachment.clone(),
            invocation: InvocationId::generate(),
            message: "run".into(),
        }),
    )))
    .unwrap();
    let execution = ExecutionId::generate();
    script.push(Frame::Response(Envelope::new(
        FrameId::generate(),
        0,
        Correlation { request: submit_id },
        Response::Accepted(ExecutionAccepted {
            execution: execution.clone(),
        }),
    )));
    script.push(Frame::Event(Envelope::new(
        FrameId::generate(),
        0,
        EventPosition {
            session: binding.session.clone(),
            position: StreamPosition {
                stream: binding.stream,
                sequence: Sequence::new(1).unwrap(),
            },
            request: None,
        },
        Event::Execution(ExecutionObservationPayload {
            execution_id: execution.clone(),
            observation: ExecutionObservation::Lifecycle(ExecutionLifecycle::Settled {
                outcome: ExecutionOutcome::Completed { stop_reason: None },
            }),
        }),
    )));
    let accepted = block_on(client.receive()).unwrap().unwrap();
    assert_eq!(accepted.delivery, Delivery::Unsequenced);
    let observed = block_on(client.receive()).unwrap().unwrap();
    assert_eq!(observed.delivery, Delivery::Deliver { sequence: 1 });
    let Frame::Event(event) = &observed.frame else {
        panic!("expected event")
    };
    assert!(matches!(
        &event.message,
        Event::Execution(payload)
            if payload.execution_id == execution && payload.observation.is_terminal()
    ));
    client.confirm_processed(&observed).unwrap();
    assert!(block_on(client.acknowledge_confirmed(0)).unwrap().is_some());
    assert_eq!(script.outbound.lock().unwrap().len(), 5);
}
