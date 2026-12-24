use super::*;
use axum::{
    body::Body,
    extract::Request as HttpRequest,
    middleware::{from_fn, Next},
    response::Response as HttpResponse,
};
use futures_util::{stream, StreamExt};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use tokio::sync::Notify;

#[derive(Default)]
struct Gate {
    opens: AtomicUsize,
    headers_ready: Notify,
    allow_headers: Notify,
    prefix_sent: Notify,
    allow_suffix: Notify,
}

async fn fragment(request: HttpRequest, next: Next, gate: Arc<Gate>) -> HttpResponse {
    if !request.uri().path().ends_with("/events") {
        return next.run(request).await;
    }
    gate.opens.fetch_add(1, Ordering::Relaxed);
    let response = next.run(request).await;
    gate.headers_ready.notify_one();
    gate.allow_headers.notified().await;
    let (parts, body) = response.into_parts();
    let mut stream = body.into_data_stream();
    let mut first = stream.next().await.unwrap().unwrap();
    let split = first.len().checked_div(2).unwrap();
    let prefix = first.split_to(split);
    let fragments = stream::once(async move { Ok(prefix) })
        .chain(stream::once(async move {
            gate.prefix_sent.notify_one();
            gate.allow_suffix.notified().await;
            Ok(first)
        }))
        .chain(stream);
    HttpResponse::from_parts(parts, Body::from_stream(fragments))
}

#[tokio::test]
async fn selected_http_resume_preserves_opening_get_and_partial_sse() {
    timeout(Duration::from_secs(5), async {
        let runtime = ReferenceRuntime::new();
        let server =
            ProtocolServer::with_runtime(ServerConfig::default(), runtime.binding()).unwrap();
        let gate = Arc::new(Gate::default());
        let copy = gate.clone();
        let app = raep_http::router(raep_http::shared_state(server, AllowAll, Token, 4).unwrap())
            .layer(from_fn(move |req, next| fragment(req, next, copy.clone())));
        let (origin, _tasks) = serve(app).await;
        let endpoint = Endpoint::new(&origin, "alice").unwrap();
        let mut client = connect(endpoint.http_sse::<ReferenceDomain>().await.unwrap()).await;
        tokio::select! {
            _=gate.headers_ready.notified()=>{},
            result=client.receive_selectable()=>panic!("unexpected GET before headers: {result:?}"),
        }
        let submit = frame(Request::Submit(SubmitRequest {
            attachment: client.attachment().unwrap().attachment.clone(),
            invocation: InvocationId::generate(),
            message: Message {
                id: MessageId::generate(),
                content: Content::new(vec![ContentPart::Text("interleaved".into())]).unwrap(),
            },
        }));
        let id = client.send(submit).await.unwrap();
        let Frame::Response(answer) = client.receive_selectable().await.unwrap().unwrap().frame
        else {
            panic!("expected POST reply")
        };
        assert_eq!(answer.header.metadata.request, id);
        assert!(matches!(answer.message, Response::Accepted(_)));
        gate.allow_headers.notify_one();
        tokio::select! {
            _=gate.prefix_sent.notified()=>{},
            result=client.receive_selectable()=>panic!("unexpected incomplete record: {result:?}"),
        }
        assert!(
            timeout(Duration::from_millis(20), client.receive_selectable())
                .await
                .is_err()
        );
        gate.allow_suffix.notify_one();
        for sequence in 1..=7 {
            let event = client.receive_selectable().await.unwrap().unwrap();
            assert_eq!(event.delivery, Delivery::Deliver { sequence });
            client.confirm_processed(&event).unwrap();
        }
        client.acknowledge_confirmed(0).await.unwrap();
        client.shutdown().await.unwrap();
        assert_eq!(gate.opens.load(Ordering::Relaxed), 1);
        assert_eq!(runtime.execution_count(), 1);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn interrupted_ws_read_flushes_ping_and_preserves_abnormal_close() {
    use axum::extract::ws::{CloseFrame, Message as Ws, WebSocketUpgrade};
    timeout(Duration::from_secs(5), async {
        let pong = Arc::new(Notify::new());
        let close = Arc::new(Notify::new());
        let handler = {
            let pong = pong.clone();
            let close = close.clone();
            move |upgrade: WebSocketUpgrade| async move {
                upgrade
                    .protocols(["raep.v3"])
                    .on_upgrade(move |mut socket| async move {
                        let body = bytes::Bytes::from_static(b"probe");
                        socket.send(Ws::Ping(body.clone())).await.unwrap();
                        assert!(
                            matches!(socket.recv().await,Some(Ok(Ws::Pong(data))) if data == body)
                        );
                        pong.notify_one();
                        close.notified().await;
                        socket
                            .send(Ws::Close(Some(CloseFrame {
                                code: 4001,
                                reason: "expired".into(),
                            })))
                            .await
                            .unwrap();
                        let _ = socket.recv().await;
                    })
            }
        };
        let app = axum::Router::new().route("/raep/v3/ws", axum::routing::get(handler));
        let (origin, _tasks) = serve(app).await;
        let mut raw = Endpoint::new(&origin, "alice")
            .unwrap()
            .websocket::<ReferenceDomain>()
            .await
            .unwrap();
        tokio::select! {
            _ = pong.notified() => {},
            result = raw.recv() => panic!("unexpected read before close: {result:?}"),
        }
        close.notify_one();
        assert!(matches!(raw.recv().await, Err(NetworkError::Interrupted)));
        assert!(matches!(raw.recv().await, Err(NetworkError::Closed)));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cancelling_pending_http_write_still_poisons_the_generation() {
    let (origin, _, _tasks) = host().await;
    let mut raw = Endpoint::new(&origin, "alice")
        .unwrap()
        .http_sse::<ReferenceDomain>()
        .await
        .unwrap();
    raw.recv().await.unwrap().unwrap();
    raw.send(Frame::Control(Envelope::new(
        FrameId::generate(),
        0,
        (),
        Control::Negotiate(offer()),
    )))
    .await
    .unwrap();
    raw.recv().await.unwrap().unwrap();
    let request = frame(Request::Attach(attach(SessionTarget::Create(
        AgentId::new("demo").unwrap(),
    ))));
    // Poll exactly once. The loopback server cannot have returned a response
    // in this poll on the single-threaded test executor.
    tokio::select! {
        biased;
        result = raw.send(Frame::Request(request)) => panic!("unexpected ready write: {result:?}"),
        () = std::future::ready(()) => {},
    }
    assert!(matches!(raw.recv().await, Err(NetworkError::Closed)));
    raw.shutdown().await.unwrap();
}
