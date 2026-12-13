use super::*;

#[tokio::test]
async fn rejected_delete_reports_once_and_does_not_brick_reconnect() {
    let host = ReferenceRuntime::new();
    let server = ProtocolServer::with_runtime(ServerConfig::default(), host.binding()).unwrap();
    let state = raep_http::shared_state(server, AllowAll, Token, 4).unwrap();
    let (origin, _tasks) = serve(raep_http::router(state.clone())).await;
    let endpoint = Endpoint::new(&origin, "alice").unwrap();
    let mut client = connect(endpoint.http_sse().await.unwrap()).await;
    let old = client.handshake().welcome.connection.clone();
    let target = SessionTarget::Existing(client.attachment().unwrap().session.clone());
    state.server().release_connection(&old);
    let first = client
        .reconnect(
            endpoint.http_sse().await.unwrap(),
            attach(target.clone()),
            0,
        )
        .await;
    assert!(matches!(
        first,
        Err(raep_client::ReconnectError::PreviousCarrier(_))
    ));
    client
        .reconnect(endpoint.http_sse().await.unwrap(), attach(target), 0)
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
