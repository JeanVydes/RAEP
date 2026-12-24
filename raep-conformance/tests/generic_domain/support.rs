//! Shared scripting helpers for the ServiceDomain real-transport journey.
use crate::*;
use raep_client::{Client, Delivery, Processed};
use raep_net::NetworkCarrier;
use std::collections::VecDeque;

pub(super) type E2eClient = Client<ServiceDomain, NetworkCarrier<ServiceDomain>>;
pub(super) type WireRequest = Request<ServiceDomain>;
pub(super) type ServiceResponse = Response<ServiceDomain>;

pub(super) fn offer() -> Negotiate {
    Negotiate {
        client: ClientId::generate(),
        domain: ServiceDomain::identity().unwrap(),
        capabilities: vec![
            AdvertisedCapability::Known(StandardCapability::Presentation),
            AdvertisedCapability::Known(StandardCapability::Steering),
            AdvertisedCapability::Known(StandardCapability::StreamingInput),
        ],
    }
}

pub(super) async fn next_processed(
    client: &mut E2eClient,
    buffered: &mut VecDeque<Processed<ServiceDomain>>,
) -> Processed<ServiceDomain> {
    match buffered.pop_front() {
        Some(item) => item,
        None => client.receive().await.unwrap().unwrap(),
    }
}

pub(super) async fn wait_answer(
    client: &mut E2eClient,
    expected: &FrameId,
) -> (ServiceResponse, VecDeque<Processed<ServiceDomain>>) {
    let mut events = VecDeque::new();
    loop {
        let item = client.receive().await.unwrap().unwrap();
        match &item.frame {
            Frame::Response(answer) if &answer.header.metadata.request == expected => {
                return (answer.message.clone(), events)
            }
            Frame::Response(_) => panic!("unexpected response correlation"),
            Frame::Event(_) => events.push_back(item),
            other => panic!("unexpected frame while awaiting answer: {other:?}"),
        }
    }
}

pub(super) async fn next_deliverable(
    client: &mut E2eClient,
    buffered: &mut VecDeque<Processed<ServiceDomain>>,
    sequence: u64,
) -> Event<ServiceDomain> {
    let item = next_processed(client, buffered).await;
    assert_eq!(item.delivery, Delivery::Deliver { sequence });
    let Frame::Event(envelope) = &item.frame else {
        panic!("expected event at sequence {sequence}")
    };
    let event = envelope.message.clone();
    client.confirm_processed(&item).unwrap();
    event
}
