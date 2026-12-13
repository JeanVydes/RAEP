use super::*;
use axum::body::BodyDataStream;
use raep_transport::{SseCodec, SseDecoder, SseRecord};

async fn event(stream: &mut BodyDataStream) -> Envelope<Event> {
    let bytes = timeout(Duration::from_secs(5), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let mut records = SseDecoder::default().feed(&bytes).unwrap();
    assert_eq!(records.len(), 1);
    let Some(SseRecord::Event(record)) = records.pop() else {
        panic!("missing SSE record")
    };
    SseCodec::default().decode(&record).unwrap()
}

#[tokio::test]
async fn commands_are_correlated_and_idempotent_and_observation_resumes_after_ack() {
    let host = ReferenceRuntime::new();
    let peer = HttpPeer::start(&host, Policy::default()).await;
    let mut command = submit(&peer.binding, "hello");
    let reply = peer
        .call(Request::Submit(command.clone()), StatusCode::OK)
        .await;
    assert_eq!(
        reply,
        peer.call(Request::Submit(command.clone()), StatusCode::OK)
            .await
    );
    let Response::Accepted(receipt) = reply else {
        panic!("missing receipt")
    };
    assert_eq!(
        host.submitted(&receipt.execution),
        Some(command.message.clone())
    );
    let resource = ResourceRef::Execution(receipt.execution);
    let query = Request::Resource(ResourceRequest {
        attachment: peer.binding.attachment.clone(),
        resource: resource.clone(),
    });
    assert_eq!(
        peer.call(query, StatusCode::OK).await,
        Response::Resource(ResourceResult {
            resource,
            content: command.message.content.clone()
        })
    );
    command.message.content = Content::new(vec![ContentPart::Text("changed".into())]).unwrap();
    let conflict = peer
        .call(Request::Submit(command), StatusCode::CONFLICT)
        .await;
    assert!(
        matches!(conflict,Response::Rejected(e) if e.code==ErrorCode::Standard(StandardErrorCode::Conflict))
    );
    assert_eq!(host.execution_count(), 1);
    assert_eq!(
        peer.subscribe(Some("01")).await.status(),
        StatusCode::BAD_REQUEST
    );
    let response = peer.subscribe(None).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["cache-control"], "no-store");
    let mut stream = response.into_body().into_data_stream();
    assert_eq!(peer.subscribe(None).await.status(), StatusCode::CONFLICT);
    let first = event(&mut stream).await;
    assert_eq!(first.header.metadata.position.sequence.get(), 1);
    let second = event(&mut stream).await;
    let ack = Control::Ack(Ack {
        attachment: peer.binding.attachment.clone(),
        position: first.header.metadata.position,
    });
    let frame = Envelope::new(FrameId::generate(), now(), (), ack).into();
    assert_eq!(
        HttpPeer::post(&peer.router, Some(&peer.connection), frame)
            .await
            .status(),
        StatusCode::NO_CONTENT
    );
    drop(stream);
    let mut resumed = peer
        .subscribe(Some("1"))
        .await
        .into_body()
        .into_data_stream();
    assert_eq!(event(&mut resumed).await, second);
    for sequence in 3..=7 {
        let next = event(&mut resumed).await;
        assert_eq!(next.header.metadata.position.sequence.get(), sequence);
        assert_eq!(next.message.is_terminal(), sequence == 7);
    }
}

#[tokio::test]
async fn replacement_revokes_old_binding_before_effect() {
    let host = ReferenceRuntime::new();
    let peer = HttpPeer::start(&host, Policy::default()).await;
    let request = Request::Attach(AttachRequest {
        target: SessionTarget::Existing(peer.binding.session.clone()),
        access: AttachAccess::ReplaceController {
            expected: peer.binding.attachment.clone(),
        },
        invocation: InvocationId::generate(),
        after: None,
    });
    let Response::Attached(current) = peer.call(request, StatusCode::OK).await else {
        panic!("replacement failed")
    };
    assert_ne!(current.attachment, peer.binding.attachment);
    assert!(matches!(
        peer.call(
            Request::Submit(submit(&peer.binding, "stale")),
            StatusCode::FORBIDDEN
        )
        .await,
        Response::Rejected(_)
    ));
    assert_eq!(host.execution_count(), 0);
    assert!(matches!(
        peer.call(Request::Submit(submit(&current, "live")), StatusCode::OK)
            .await,
        Response::Accepted(_)
    ));
    assert_eq!(host.execution_count(), 1);
}

#[tokio::test]
async fn sse_revocation_discards_pending_observations() {
    let policy = Policy::default();
    let peer = HttpPeer::start(&ReferenceRuntime::streaming(), policy.clone()).await;
    peer.begin().await;
    let mut stream = peer.subscribe(None).await.into_body().into_data_stream();
    event(&mut stream).await;
    policy.deny_read.store(true, Ordering::SeqCst);
    assert!(timeout(Duration::from_secs(3), stream.next())
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn sse_expiry_discards_pending_observations() {
    let deadline = now().saturating_add(1500);
    let policy = Policy {
        expiry: Some(deadline),
        ..Policy::default()
    };
    let peer = HttpPeer::start(&ReferenceRuntime::new(), policy).await;
    peer.begin().await;
    let mut stream = peer.subscribe(None).await.into_body().into_data_stream();
    event(&mut stream).await;
    tokio::time::sleep(Duration::from_millis(
        u64::try_from(deadline.saturating_sub(now()))
            .unwrap()
            .saturating_add(1),
    ))
    .await;
    assert!(timeout(Duration::from_secs(3), stream.next())
        .await
        .unwrap()
        .is_none());
}
