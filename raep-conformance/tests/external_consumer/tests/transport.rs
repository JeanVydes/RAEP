//! External consumer over a real WebSocket carrier and a real local server.
//! Consumer dependencies remain only raep-client, raep-net and service-domain;
//! server packages are dev-dependencies used only to host the test endpoint.
#[path = "transport/host.rs"]
mod host;
#[path = "transport/ops.rs"]
mod ops;
use host::ClientType;
use ops::{echo_contract, serve};
use raep_client::types::*;
use raep_client::{Client, Correlated, Delivery};
use raep_net::{Endpoint, NetworkCarrier};
use service_domain::ServiceDomain;
use std::collections::VecDeque;

async fn wait_answer(
    client: &mut ClientType,
) -> (Response<ServiceDomain>, VecDeque<raep_client::Processed<ServiceDomain>>) {
    let mut events = VecDeque::new();
    loop {
        let item = client.receive().await.unwrap().unwrap();
        match &item.frame {
            Frame::Response(answer) => return (answer.message.clone(), events),
            Frame::Event(_) => events.push_back(item),
            _ => panic!("unexpected frame"),
        }
    }
}

#[tokio::test]
async fn external_consumer_uses_real_transport_without_server_or_conformance_dependencies() {
    let (origin, host) = serve().await;
    let endpoint = Endpoint::new(&origin, "alice").unwrap();
    let carrier = endpoint.websocket::<ServiceDomain>().await.unwrap();
    let offer = Negotiate {
        client: ClientId::generate(),
        domain: ServiceDomain::identity().unwrap(),
        capabilities: vec![AdvertisedCapability::Known(StandardCapability::Presentation)],
    };
    let mut client = Client::<ServiceDomain, NetworkCarrier<ServiceDomain>>::connect(carrier, offer, 8)
        .await
        .unwrap();

    let attach = Request::Attach(AttachRequest {
        target: SessionTarget::Create("diagnostics".into()),
        access: AttachAccess::AcquireController,
        after: None,
        invocation: InvocationId::generate(),
    });
    client
        .send(Envelope::new(FrameId::generate(), 0, (), attach))
        .await
        .unwrap();
    let (attached, events) = wait_answer(&mut client).await;
    let Response::Attached(binding) = attached else {
        panic!("attach failed: {attached:?}")
    };
    assert!(events.is_empty());
    assert_eq!(binding.session, host.session);

    let resource = ResourceRef::Session(binding.session.clone());
    let _id = client
        .send(Envelope::new(
            FrameId::generate(),
            0,
            (),
            Request::Invoke(InvokeRequest {
                attachment: binding.attachment.clone(),
                invocation: InvocationId::generate(),
                contract: echo_contract(),
                resource: resource.clone(),
                input: serde_json::json!({"text": "hello"}),
            }),
        ))
        .await
        .unwrap();
    let (invoked, events) = wait_answer(&mut client).await;
    assert_eq!(
        invoked,
        Response::Invoked(InvocationOutcome::Returned(
            serde_json::json!({"text": "hello"})
        ))
    );
    assert!(events.is_empty());

    let _id = client
        .send(Envelope::new(
            FrameId::generate(),
            0,
            (),
            Request::Presentation(ResourceRequest {
                attachment: binding.attachment.clone(),
                resource: resource.clone(),
            }),
        ))
        .await
        .unwrap();
    let (presented, events) = wait_answer(&mut client).await;
    let Response::Presentation(view) = presented else {
        panic!("presentation failed")
    };
    assert_eq!(validated_operations(&view), 0);
    assert!(events.is_empty());

    let id = client
        .send(Envelope::new(
            FrameId::generate(),
            0,
            (),
            Request::Submit(SubmitRequest {
                attachment: binding.attachment.clone(),
                invocation: InvocationId::generate(),
                message: "run".into(),
            }),
        ))
        .await
        .unwrap();
    let mut accepted = false;
    let mut confirmed = false;
    while !accepted || !confirmed {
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
                assert!(matches!(answer.message, Response::Accepted(_)));
                accepted = true;
            }
            Frame::Event(_) if !confirmed => {
                assert_eq!(item.delivery, Delivery::Deliver { sequence: 1 });
                client.confirm_processed(&item).unwrap();
                confirmed = true;
            }
            Frame::Event(_) => {}
            _ => panic!("unexpected frame"),
        }
    }
    assert_eq!(client.cursor().unwrap().sequence.get(), 1);

    let carrier = endpoint.websocket::<ServiceDomain>().await.unwrap();
    let attach = AttachRequest {
        target: SessionTarget::Existing(binding.session.clone()),
        access: AttachAccess::AcquireController,
        after: None,
        invocation: InvocationId::generate(),
    };
    let _reconnect_id = client.reconnect(carrier, attach, 0).await.unwrap();
    let (reattached, mut buffered) = wait_answer(&mut client).await;
    assert!(matches!(reattached, Response::Attached(_)));
    let mut sequences = Vec::new();
    while sequences.last().copied() != Some(4) {
        let item = match buffered.pop_front() {
            Some(item) => item,
            None => client.receive().await.unwrap().unwrap(),
        };
        let Delivery::Deliver { sequence } = item.delivery else {
            panic!("expected ordered delivery")
        };
        assert_ne!(sequence, 1);
        let Frame::Event(envelope) = &item.frame else {
            panic!("expected replay event")
        };
        sequences.push(sequence);
        if sequence == 4 {
            assert!(envelope.message.is_terminal());
        }
        client.confirm_processed(&item).unwrap();
    }
    assert_eq!(sequences, vec![2, 3, 4]);
    assert!(client.acknowledge_confirmed(0).await.unwrap().is_some());
    client.shutdown().await.unwrap();
}

fn validated_operations(view: &View<ServiceDomain>) -> usize {
    ValidatedView::<ServiceDomain>::new(view.clone(), &PresentationLimits::default())
        .unwrap()
        .operations()
        .len()
}
