#![cfg(test)]
//! Actual Axum router → typed host → observation → SSE → ACK.
mod support;
use axum::{
    body::Body,
    http::{Request as HttpRequest, StatusCode},
};
use futures_util::StreamExt;
use raep_reference::*;
use std::{sync::atomic::Ordering, time::Duration};
use support::*;
use tower::ServiceExt;

#[tokio::test]
async fn hello_is_the_actual_offer_without_granting_a_connection() {
    let (app, _) = deployment();
    let response = app
        .clone()
        .oneshot(
            HttpRequest::get("/raep/v2/info")
                .header("authorization", "Bearer alice")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let frame: Frame = serde_json::from_slice(
        &axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap(),
    )
    .unwrap();
    let Frame::Control(Envelope {
        message: Control::Hello(hello),
        ..
    }) = frame
    else {
        panic!("expected hello")
    };
    assert_eq!(hello.limits.max_frame_bytes, 1 << 20);
    let (status, _) = post(
        &app,
        "alice",
        None,
        request(Request::Discover(DiscoverRequest {})),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn one_effect_replays_with_fresh_correlation_and_sse_ack() {
    let (app, host) = deployment();
    let conn = negotiate(&app).await;
    let binding = attach(&app, &conn, AttachAccess::AcquireController).await;
    for _ in 0..2 {
        let frame = submit(&binding.attachment);
        let id = frame.id().clone();
        let (status, response) = post(&app, "renewed", Some(&conn), frame).await;
        assert_eq!(status, StatusCode::OK, "{response:?}");
        let Some(Frame::Response(answer)) = response else {
            panic!("expected response")
        };
        assert_eq!(answer.header.metadata.request, id);
        assert!(matches!(answer.message, Response::Accepted(_)));
    }
    assert_eq!(host.count.load(Ordering::SeqCst), 1);
    let get = || {
        HttpRequest::get("/raep/v2/sessions/s1/events")
            .header("authorization", "Bearer alice")
            .header("x-raep-connection-id", conn.as_str())
            .header("x-raep-attachment-id", binding.attachment.as_str())
            .body(Body::empty())
            .unwrap()
    };
    let response = app.clone().oneshot(get()).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        app.clone().oneshot(get()).await.unwrap().status(),
        StatusCode::CONFLICT
    );
    let mut stream = response.into_body().into_data_stream();
    let bytes = tokio::time::timeout(Duration::from_secs(3), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let records = raep_transport::SseDecoder::default().feed(&bytes).unwrap();
    let Some(raep_transport::SseRecord::Event(record)) = records.first() else {
        panic!("not an SSE event")
    };
    let event = raep_transport::SseCodec::default()
        .decode::<ReferenceDomain>(record)
        .unwrap();
    assert!(event.message.is_terminal());
    let position = event.header.metadata.position;
    assert_eq!(position.stream, binding.stream);
    assert_eq!(position.sequence.get(), 1);
    let rewind = || {
        Frame::Control(Envelope::new(
            FrameId::generate(),
            0,
            (),
            Control::Replay(Replay {
                attachment: binding.attachment.clone(),
                after: None,
            }),
        ))
    };
    let (status, rejection) = post(&app, "alice", Some(&conn), rewind()).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert!(matches!(
        rejection,
        Some(Frame::Response(Envelope {
            message: Response::Rejected(ProtocolError {
                code: ErrorCode::Standard(StandardErrorCode::Conflict),
                ..
            }),
            ..
        }))
    ));
    drop(stream);
    assert_eq!(
        post(&app, "alice", Some(&conn), rewind()).await.0,
        StatusCode::NO_CONTENT
    );
    let mut resumed = app
        .clone()
        .oneshot(get())
        .await
        .unwrap()
        .into_body()
        .into_data_stream();
    let bytes = tokio::time::timeout(Duration::from_secs(3), resumed.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let records = raep_transport::SseDecoder::default().feed(&bytes).unwrap();
    let Some(raep_transport::SseRecord::Event(record)) = records.first() else {
        panic!("not a replayed SSE event")
    };
    let replayed = raep_transport::SseCodec::default()
        .decode::<ReferenceDomain>(record)
        .unwrap();
    assert_eq!(replayed.header.metadata.position, position);
    assert_eq!(replayed.header.id, event.header.id);
    assert_eq!(host.count.load(Ordering::SeqCst), 1);
    let ack = Ack {
        attachment: binding.attachment,
        position,
    };
    let frame = Frame::Control(Envelope::new(FrameId::generate(), 0, (), Control::Ack(ack)));
    assert_eq!(
        post(&app, "alice", Some(&conn), frame).await.0,
        StatusCode::NO_CONTENT
    );
}

#[tokio::test]
async fn idle_sse_expires_with_the_shorter_request_credential() {
    let (app, _) = deployment();
    let conn = negotiate(&app).await;
    let binding = attach(&app, &conn, AttachAccess::Observe).await;
    let get = |token: &str| {
        HttpRequest::get("/raep/v2/sessions/s1/events")
            .header("authorization", format!("Bearer {token}"))
            .header("x-raep-connection-id", conn.as_str())
            .header("x-raep-attachment-id", binding.attachment.as_str())
            .body(Body::empty())
            .unwrap()
    };
    let response = app.clone().oneshot(get("short")).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = response.into_body().into_data_stream();
    assert!(tokio::time::timeout(Duration::from_secs(3), stream.next())
        .await
        .unwrap()
        .is_none());
    // No new negotiation or reassignment was needed.
    assert_eq!(
        app.oneshot(get("alice")).await.unwrap().status(),
        StatusCode::OK
    );
}
