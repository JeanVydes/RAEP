//! Shared loopback carrier for independent-peer and scenario tests.
#[path = "carrier.rs"]
mod carrier;
use carrier::WebSocketCarrier;
use raep_client::{Client, Processed};
use raep_types::{
    AttachAccess, AttachRequest, ClientId, Envelope, Frame, FrameId, InvocationId, Negotiate,
    Request, Response, SessionTarget,
};
use std::{net::SocketAddr, time::Duration};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

pub(crate) async fn connect_carrier(address: SocketAddr) -> WebSocketCarrier {
    let mut request = format!("ws://{address}/raep/v2/ws")
        .into_client_request()
        .expect("valid test WebSocket URL");
    request
        .headers_mut()
        .insert("Sec-WebSocket-Protocol", "raep.v2".parse().expect("header"));
    request
        .headers_mut()
        .insert("Authorization", "Bearer alice".parse().expect("header"));
    let (socket, response) = tokio_tungstenite::connect_async(request)
        .await
        .expect("WebSocket connects");
    assert_eq!(response.headers()["Sec-WebSocket-Protocol"], "raep.v2");
    WebSocketCarrier(socket)
}

pub(crate) type Connection = Client<WebSocketCarrier>;

pub(crate) async fn connect(address: SocketAddr) -> Connection {
    let offer = Negotiate {
        client: ClientId::new("rust").unwrap(),
        capabilities: Vec::new(),
    };
    Client::connect(connect_carrier(address).await, offer, 8)
        .await
        .unwrap()
}

pub(crate) async fn receive(client: &mut Connection) -> Processed {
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
    let Frame::Response(envelope) = receive(client).await.frame else {
        panic!("expected response")
    };
    assert_eq!(envelope.header.metadata.request, id);
    envelope.message
}

pub(crate) fn attach(target: SessionTarget) -> AttachRequest {
    AttachRequest {
        target,
        access: AttachAccess::AcquireController,
        invocation: InvocationId::generate(),
        after: None,
    }
}
