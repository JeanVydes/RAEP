//! Shared loopback carrier for independent-peer and scenario tests.
#[path = "carrier.rs"]
mod carrier;
use carrier::WebSocketCarrier;
use raep_client::{Client, Processed};
use raep_reference::*;
use std::{
    collections::VecDeque,
    net::SocketAddr,
    ops::{Deref, DerefMut},
    time::Duration,
};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

pub(crate) async fn connect_carrier(address: SocketAddr) -> WebSocketCarrier {
    let mut request = format!("ws://{address}/raep/v3/ws")
        .into_client_request()
        .expect("valid test WebSocket URL");
    request
        .headers_mut()
        .insert("Sec-WebSocket-Protocol", "raep.v3".parse().expect("header"));
    request
        .headers_mut()
        .insert("Authorization", "Bearer alice".parse().expect("header"));
    let (socket, response) = tokio_tungstenite::connect_async(request)
        .await
        .expect("WebSocket connects");
    assert_eq!(response.headers()["Sec-WebSocket-Protocol"], "raep.v3");
    WebSocketCarrier(socket)
}

pub(crate) struct Connection {
    client: Client<ReferenceDomain, WebSocketCarrier>,
    before_reply: VecDeque<Processed<ReferenceDomain>>,
}

impl From<Client<ReferenceDomain, WebSocketCarrier>> for Connection {
    fn from(client: Client<ReferenceDomain, WebSocketCarrier>) -> Self {
        Self {
            client,
            before_reply: VecDeque::new(),
        }
    }
}

impl Deref for Connection {
    type Target = Client<ReferenceDomain, WebSocketCarrier>;
    fn deref(&self) -> &Self::Target {
        &self.client
    }
}

impl DerefMut for Connection {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.client
    }
}

pub(crate) async fn connect(address: SocketAddr) -> Connection {
    let offer = Negotiate {
        client: ClientId::new("rust").unwrap(),
        domain: ReferenceDomain::identity().unwrap(),
        capabilities: Vec::new(),
    };
    Client::connect(connect_carrier(address).await, offer, 8)
        .await
        .unwrap()
        .into()
}

pub(crate) async fn receive(client: &mut Connection) -> Processed<ReferenceDomain> {
    if let Some(buffered) = client.before_reply.pop_front() {
        return buffered;
    }
    receive_wire(client).await
}

async fn receive_wire(client: &mut Connection) -> Processed<ReferenceDomain> {
    tokio::time::timeout(Duration::from_secs(5), client.receive())
        .await
        .expect("receive stalled")
        .expect("valid frame")
        .expect("connection still open")
}

pub(crate) fn request(message: Request) -> Envelope<Request> {
    Envelope::new(FrameId::generate(), 1, (), message)
}

pub(crate) async fn response(client: &mut Connection, id: FrameId) -> Response {
    // Receipts and observations are independent. Preserve observations that
    // arrive first, in order, without ACK or application confirmation.
    for _ in 0..32 {
        let incoming = receive_wire(client).await;
        match &incoming.frame {
            Frame::Response(envelope) => {
                assert_eq!(envelope.header.metadata.request, id);
                if let Frame::Response(envelope) = incoming.frame {
                    return envelope.message;
                }
            }
            Frame::Event(_) => client.before_reply.push_back(incoming),
            other => panic!("unexpected frame while awaiting a receipt: {other:?}"),
        }
    }
    panic!("the fixture did not receive its correlated response")
}

pub(crate) fn attach(target: SessionTarget) -> AttachRequest {
    AttachRequest {
        target,
        access: AttachAccess::AcquireController,
        invocation: InvocationId::generate(),
        after: None,
    }
}
