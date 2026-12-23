//! A typed client across the real WebSocket carrier. There is no in-process
//! dispatch shortcut. Unexpected frames fail the stage instead of being skipped.
use super::{auth, execution, host, input, session, Stage};
use futures_util::{SinkExt, StreamExt};
use raep_reference::*;
use std::net::SocketAddr;
use tokio_tungstenite::tungstenite::{client::IntoClientRequest, Message as WsMessage};

type Socket =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

pub(super) struct Peer {
    socket: Socket,
    pub(super) binding: Attachment,
}

async fn send(socket: &mut Socket, frame: Frame) {
    let text = serde_json::to_string(&frame).unwrap();
    socket.send(WsMessage::Text(text.into())).await.unwrap();
}

#[track_caller]
fn receive(socket: &mut Socket) -> impl std::future::Future<Output = Frame> + '_ {
    let caller = std::panic::Location::caller();
    async move {
        let packet = tokio::time::timeout(std::time::Duration::from_secs(10), socket.next())
            .await
            .unwrap_or_else(|_| panic!("missing frame at {caller}"))
            .expect("connection ended")
            .expect("valid frame");
        let WsMessage::Text(text) = packet else {
            panic!("not a text frame: {packet:?}")
        };
        serde_json::from_str(&text).unwrap_or_else(|error| panic!("{error} decoding {text}"))
    }
}

async fn negotiate(address: SocketAddr, stage: Stage) -> Socket {
    let mut request = format!("ws://{address}/raep/v2/ws")
        .into_client_request()
        .unwrap();
    request
        .headers_mut()
        .insert("Sec-WebSocket-Protocol", "raep.v2".parse().unwrap());
    request.headers_mut().insert(
        "Authorization",
        format!("Bearer {}", auth::TOKEN).parse().unwrap(),
    );
    let (mut socket, response) = tokio_tungstenite::connect_async(request).await.unwrap();
    assert_eq!(response.headers()["Sec-WebSocket-Protocol"], "raep.v2");
    let Frame::Control(Envelope {
        message: Control::Hello(hello),
        ..
    }) = receive(&mut socket).await
    else {
        panic!("missing hello")
    };
    let durable = AdvertisedCapability::Known(StandardCapability::DurableRecovery);
    assert!(hello.capabilities.contains(&durable));
    // Core attach and replay are available without advertising optional features.
    // Reconciliation must still use the first connection's negotiated set.
    let offered = if stage == Stage::Recover {
        CapabilitySet::new()
    } else {
        host::initial_offer(stage)
    };
    send(
        &mut socket,
        Envelope::new(
            FrameId::generate(),
            1,
            (),
            Control::Negotiate(Negotiate {
                client: ClientId::generate(),
                domain: ReferenceDomain::identity().unwrap(),
                capabilities: offered.advertised(),
            }),
        )
        .into(),
    )
    .await;
    let Frame::Control(Envelope {
        message: Control::Welcome(welcome),
        ..
    }) = receive(&mut socket).await
    else {
        panic!("missing welcome")
    };
    assert_eq!(welcome.capabilities, offered);
    socket
}

fn correlated(frame: Frame, id: &FrameId) -> Response {
    let Frame::Response(envelope) = frame else {
        panic!("expected response to {id:?}, got {frame:?}")
    };
    assert_eq!(&envelope.header.metadata.request, id);
    envelope.message
}

impl Peer {
    pub(super) async fn connect(
        address: SocketAddr,
        stage: Stage,
        after: Option<StreamPosition>,
    ) -> Self {
        let mut socket = negotiate(address, stage).await;
        let id = FrameId::generate();
        let request = Request::Attach(AttachRequest {
            target: SessionTarget::Existing(session()),
            access: AttachAccess::AcquireController,
            invocation: InvocationId::generate(),
            after,
        });
        send(
            &mut socket,
            Envelope::new(id.clone(), 2, (), request).into(),
        )
        .await;
        let response = correlated(receive(&mut socket).await, &id);
        let Response::Attached(binding) = response else {
            panic!("attach failed: {response:?}")
        };
        assert_eq!(binding.session, session());
        assert_eq!(binding.mode, AttachMode::Controller);
        Self { socket, binding }
    }

    pub(super) async fn request(&mut self, request: Request) -> FrameId {
        let id = FrameId::generate();
        send(
            &mut self.socket,
            Envelope::new(id.clone(), 3, (), request).into(),
        )
        .await;
        id
    }

    pub(super) async fn submit(&mut self, text: &str) -> FrameId {
        self.request(Request::Submit(SubmitRequest {
            attachment: self.binding.attachment.clone(),
            invocation: InvocationId::new("stable-submit").unwrap(),
            message: input(text),
        }))
        .await
    }

    pub(super) async fn first_delivery(&mut self, id: &FrameId) -> Envelope<Event> {
        let first = receive(&mut self.socket).await;
        let second = receive(&mut self.socket).await;
        let (event, response) = match (first, second) {
            (Frame::Event(event), reply) | (reply, Frame::Event(event)) => (event, reply),
            frames => panic!("missing event: {frames:?}"),
        };
        assert_eq!(correlated(response, id), accepted());
        self.check_position(&event, 1);
        event
    }

    fn check_position(&self, event: &Envelope<Event>, sequence: u64) {
        let metadata = &event.header.metadata;
        assert_eq!(metadata.session, session());
        assert_eq!(metadata.position.stream, self.binding.stream);
        assert_eq!(metadata.position.sequence.get(), sequence);
    }

    pub(super) async fn event(&mut self, sequence: u64) -> Envelope<Event> {
        let frame = receive(&mut self.socket).await;
        let Frame::Event(event) = frame else {
            panic!("expected event, got {frame:?}")
        };
        self.check_position(&event, sequence);
        event
    }

    pub(super) async fn reply(&mut self, id: &FrameId) -> Response {
        correlated(receive(&mut self.socket).await, id)
    }
    pub(super) async fn cancel(&mut self) {
        let id = self
            .request(Request::Cancel(CancelRequest {
                attachment: self.binding.attachment.clone(),
                invocation: InvocationId::new("cancel").unwrap(),
                execution: execution(),
            }))
            .await;
        assert_eq!(
            correlated(receive(&mut self.socket).await, &id),
            Response::CancellationRequested(execution())
        );
    }

    pub(super) async fn check_unresolved(&mut self) {
        // An automatic lookup has already failed. Neither explicit retry
        // nor a conflicting request may replace the original reservation.
        for (text, code) in [
            (
                "survive process termination",
                StandardErrorCode::Indeterminate,
            ),
            ("changed payload", StandardErrorCode::Conflict),
            (
                "survive process termination",
                StandardErrorCode::Indeterminate,
            ),
        ] {
            let id = self.submit(text).await;
            let Response::Rejected(error) = self.reply(&id).await else {
                panic!("missing receipt became fresh work");
            };
            assert_eq!(error.code, ErrorCode::Standard(code));
        }
    }

    pub(super) async fn check_receipt(&mut self) {
        let id = self.submit("survive process termination").await;
        assert_eq!(correlated(receive(&mut self.socket).await, &id), accepted());
        let changed = self.submit("changed payload").await;
        let result = correlated(receive(&mut self.socket).await, &changed);
        assert!(
            matches!(&result, Response::Rejected(error)
            if error.code == ErrorCode::Standard(StandardErrorCode::Conflict)),
            "{result:?}"
        );
    }

    pub(super) async fn ack(&mut self, event: &Envelope<Event>) {
        let ack = Control::Ack(Ack {
            attachment: self.binding.attachment.clone(),
            position: event.header.metadata.position.clone(),
        });
        send(
            &mut self.socket,
            Envelope::new(FrameId::generate(), 4, (), ack).into(),
        )
        .await;
    }

    pub(super) async fn close(mut self) {
        self.socket.close(None).await.unwrap();
    }
}

fn accepted() -> Response {
    Response::Accepted(ExecutionAccepted {
        execution: execution(),
    })
}
