use super::*;

#[tokio::test]
async fn rejected_delete_reports_once_and_does_not_brick_reconnect() {
    let host = ReferenceRuntime::new();
    let server = ProtocolServer::with_runtime(ServerConfig::default(), host.binding()).unwrap();
    let state = raep_http::shared_state(server, AllowAll, Token, 4).unwrap();
    let (origin, _tasks) = serve(raep_http::router(state.clone())).await;
    let endpoint = Endpoint::new(&origin, "alice").unwrap();
    let mut client = connect(endpoint.http_sse::<ReferenceDomain>().await.unwrap()).await;
    let old = client.handshake().welcome.connection.clone();
    let target = SessionTarget::Existing(client.attachment().unwrap().session.clone());
    state.server().release_connection(&old);
    let first = client
        .reconnect(
            endpoint.http_sse::<ReferenceDomain>().await.unwrap(),
            attach(target.clone()),
            0,
        )
        .await;
    assert!(matches!(
        first,
        Err(raep_client::ReconnectError::PreviousCarrier(_))
    ));
    client
        .reconnect(
            endpoint.http_sse::<ReferenceDomain>().await.unwrap(),
            attach(target),
            0,
        )
        .await
        .unwrap();
    assert!(matches!(
        client.receive().await.unwrap().unwrap().frame,
        Frame::Response(Envelope {
            message: Response::Attached(_),
            ..
        })
    ));
    assert_ne!(client.handshake().welcome.connection, old);
    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn rejected_rewind_cannot_resume_an_unconfirmed_server_position() {
    let (origin, _, _tasks) = host().await;
    let endpoint = Endpoint::new(&origin, "alice").unwrap();
    let mut client = connect(endpoint.http_sse::<ReferenceDomain>().await.unwrap()).await;
    let binding = client.attachment().unwrap();
    // Deterministically retain the old reader while POST reaches the server.
    let stream = reqwest::Client::builder()
        .no_proxy()
        .build()
        .unwrap()
        .get(format!(
            "{origin}/raep/v3/sessions/{}/events",
            binding.session.as_str()
        ))
        .bearer_auth("alice")
        .header(
            "x-raep-connection-id",
            client.handshake().welcome.connection.as_str(),
        )
        .header("x-raep-attachment-id", binding.attachment.as_str())
        .send()
        .await
        .unwrap();
    assert!(stream.status().is_success());
    let replay = client.replay(0).await.unwrap();
    let response = client.receive().await.unwrap().unwrap();
    let Frame::Response(answer) = response.frame else {
        panic!("expected rejection")
    };
    assert_eq!(answer.header.metadata.request, replay);
    assert!(matches!(
        answer.message,
        Response::Rejected(ProtocolError {
            code: ErrorCode::Standard(StandardErrorCode::Conflict),
            ..
        })
    ));
    assert!(matches!(
        client.receive().await,
        Err(raep_client::NextError::Carrier(NetworkError::Interrupted))
    ));
    drop(stream);
    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn bounded_post_slot_rejects_another_effect_before_network_io() {
    let (origin, runtime, _tasks) = host().await;
    let endpoint = Endpoint::new(&origin, "alice").unwrap();
    let mut client = connect(endpoint.http_sse::<ReferenceDomain>().await.unwrap()).await;
    let attachment = client.attachment().unwrap().attachment.clone();
    let submit = || {
        frame(Request::Submit(SubmitRequest {
            attachment: attachment.clone(),
            invocation: InvocationId::generate(),
            message: Message {
                id: MessageId::generate(),
                content: Content::new(vec![ContentPart::Text("bounded".into())]).unwrap(),
            },
        }))
    };
    client.send(submit()).await.unwrap();
    assert!(matches!(
        client.send(submit()).await,
        Err(raep_client::SendError::Carrier(NetworkError::Capacity))
    ));
    assert_eq!(runtime.execution_count(), 1);
    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn selected_reads_share_one_deadline_across_cancellation() {
    let (origin, _, _tasks) = host().await;
    let endpoint = Endpoint::new(&origin, "alice")
        .unwrap()
        .with_limits(Limits {
            io_timeout: Duration::from_millis(500),
            ..Default::default()
        })
        .unwrap();
    for carrier in [
        endpoint.http_sse::<ReferenceDomain>().await.unwrap(),
        endpoint.websocket::<ReferenceDomain>().await.unwrap(),
    ] {
        let mut client = connect(carrier).await;
        for _ in 0..2 {
            assert!(
                timeout(Duration::from_millis(10), client.receive_selectable())
                    .await
                    .is_err()
            );
        }
        tokio::time::sleep(Duration::from_millis(510)).await;
        let result = timeout(Duration::from_millis(100), client.receive_selectable())
            .await
            .unwrap();
        assert!(matches!(
            result,
            Err(raep_client::NextError::Carrier(NetworkError::Deadline))
        ));
        client.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn cancelling_exclusive_read_still_requires_reconnect() {
    let (origin, _, _tasks) = host().await;
    let endpoint = Endpoint::new(&origin, "alice").unwrap();
    let mut client = connect(endpoint.websocket::<ReferenceDomain>().await.unwrap()).await;
    assert!(timeout(Duration::from_millis(10), client.receive())
        .await
        .is_err());
    assert!(matches!(
        client.receive_selectable().await,
        Err(raep_client::NextError::Client(
            raep_client::ClientError::NotConnected
        ))
    ));
    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn expired_selected_read_prevents_new_effect_even_before_next_receive() {
    let (origin, runtime, _tasks) = host().await;
    let endpoint = Endpoint::new(&origin, "alice")
        .unwrap()
        .with_limits(Limits {
            io_timeout: Duration::from_millis(500),
            ..Default::default()
        })
        .unwrap();
    for carrier in [
        endpoint.http_sse::<ReferenceDomain>().await.unwrap(),
        endpoint.websocket::<ReferenceDomain>().await.unwrap(),
    ] {
        let mut client = connect(carrier).await;
        assert!(
            timeout(Duration::from_millis(10), client.receive_selectable())
                .await
                .is_err()
        );
        tokio::time::sleep(Duration::from_millis(510)).await;
        let submit = frame(Request::Submit(SubmitRequest {
            attachment: client.attachment().unwrap().attachment.clone(),
            invocation: InvocationId::generate(),
            message: Message {
                id: MessageId::generate(),
                content: Content::new(vec![ContentPart::Text("not sent".into())]).unwrap(),
            },
        }));
        assert!(matches!(
            client.send(submit).await,
            Err(raep_client::SendError::Carrier(NetworkError::Deadline))
        ));
        client.shutdown().await.unwrap();
        assert_eq!(runtime.execution_count(), 0);
    }
}

#[path = "recovery/partial.rs"]
mod partial;
