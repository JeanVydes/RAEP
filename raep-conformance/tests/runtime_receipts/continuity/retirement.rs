use super::*;

async fn create_then_retire(peer: &mut Peer, request: Request) -> SessionId {
    let Response::Attached(binding) = peer.send(request).await else {
        panic!("creation failed")
    };
    grant(peer, &binding);
    let close = Request::Close(CloseRequest {
        attachment: binding.attachment.clone(),
        invocation: InvocationId::generate(),
    });
    assert_eq!(
        peer.send(close).await,
        Response::Closed(binding.session.clone())
    );
    let detach = Request::Detach(DetachRequest {
        attachment: binding.attachment.clone(),
    });
    assert_eq!(
        peer.send(detach).await,
        Response::Detached(binding.attachment)
    );
    binding.session
}

#[tokio::test]
async fn retrying_a_retired_create_cannot_mint_a_binding_to_a_closed_host_session() {
    let host = ReferenceRuntime::new();
    let mut config = ServerConfig::default();
    config.admission.sessions = std::num::NonZeroUsize::MIN;
    let server = ProtocolServer::with_runtime(config, host.binding()).unwrap();
    let mut peer = Peer::connected(server, CapabilitySet::new());
    let original = create();
    let first = create_then_retire(&mut peer, original.clone()).await;
    // Reclaim the only directory slot. The old create receipt still exists.
    let second = create_then_retire(&mut peer, create()).await;
    assert_ne!(first, second);
    assert!(!host
        .exists(peer.connection.principal(), &first)
        .await
        .unwrap());
    let reply = peer.send(original).await;
    assert!(
        matches!(&reply,Response::Rejected(error) if matches!(error.code,ErrorCode::Standard(StandardErrorCode::InvalidPrecondition|StandardErrorCode::NotFound))),
        "retired create was not fenced: {reply:?}"
    );
    assert_eq!(host.session_count(), 2);
}
