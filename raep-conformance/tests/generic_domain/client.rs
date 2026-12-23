//! `raep-client` consumes a concrete domain without a host implementation.
use super::*;
use raep_client::{Carrier, Client, ConnectError, Correlated, Delivery};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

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

fn binding() -> Attachment {
    Attachment {
        session: SessionId::generate(),
        stream: StreamId::generate(),
        attachment: AttachmentId::generate(),
        mode: AttachMode::Controller,
        high_water: None,
    }
}

#[tokio::test]
async fn client_consumes_service_domain_view_without_host_implementation_dependencies() {
    let script = Script::default();
    let capabilities = vec![AdvertisedCapability::Known(
        StandardCapability::Presentation,
    )];
    script.push(Script::control(Control::Hello(Hello {
        server_version: "service-peer".into(),
        domain: ServiceDomain::identity().unwrap(),
        capabilities: capabilities.clone(),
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
        capabilities,
    };
    let mut client = Client::<ServiceDomain, Script>::connect(script.clone(), offer, 8)
        .await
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
    let id = client
        .send(Envelope::new(FrameId::generate(), 0, (), attach))
        .await
        .unwrap();
    let binding = binding();
    script.push(Frame::Response(Envelope::new(
        FrameId::generate(),
        0,
        Correlation { request: id },
        Response::Attached(binding.clone()),
    )));
    let processed = client.receive().await.unwrap().unwrap();
    assert!(matches!(processed.correlation, Correlated::Answer { .. }));

    let request = Request::Presentation(ResourceRequest {
        attachment: binding.attachment.clone(),
        resource: ResourceRef::Session(binding.session.clone()),
    });
    let id = client
        .send(Envelope::new(FrameId::generate(), 0, (), request))
        .await
        .unwrap();
    let view = View {
        id: ViewId::generate(),
        resource: ResourceRef::Session(binding.session),
        revision: 1,
        title: None,
        accessible_label: None,
        root: ServiceWidget::Banner {
            text: "ready".into(),
        },
        metadata: Default::default(),
        fallback: None,
    };
    script.push(Frame::Response(Envelope::new(
        FrameId::generate(),
        0,
        Correlation { request: id },
        Response::Presentation(view.clone()),
    )));
    let processed = client.receive().await.unwrap().unwrap();
    assert_eq!(processed.delivery, Delivery::Unsequenced);
    let Frame::Response(envelope) = processed.frame else {
        panic!("expected response frame")
    };
    assert_eq!(envelope.message, Response::Presentation(view.clone()));
    let validated =
        ValidatedView::<ServiceDomain>::new(view, &PresentationLimits::default()).unwrap();
    assert_eq!(validated.operations(), Vec::new());
}

#[tokio::test]
async fn client_rejects_incompatible_domain_before_sending_or_after_hello() {
    let hello = |domain| {
        Script::control(Control::Hello(Hello {
            server_version: "service-peer".into(),
            domain,
            capabilities: vec![],
            limits: HelloLimits {
                max_frame_bytes: 65_536,
                replay_buffer_events: 8,
            },
        }))
    };
    let offer = |domain| Negotiate {
        client: ClientId::generate(),
        domain,
        capabilities: vec![],
    };
    let local_offer = offer(ServiceDomain::identity().unwrap());
    let script = Script::default();
    script.push(hello(ServiceDomain::identity().unwrap()));
    assert!(matches!(
        Client::<ServiceDomain, Script>::connect(
            script,
            offer(raep_reference::ReferenceDomain::identity().unwrap()),
            8,
        )
        .await,
        Err(ConnectError::DomainMismatch)
    ));

    let script = Script::default();
    script.push(hello(raep_reference::ReferenceDomain::identity().unwrap()));
    assert!(matches!(
        Client::<ServiceDomain, Script>::connect(script, local_offer, 8).await,
        Err(ConnectError::DomainMismatch)
    ));
}
