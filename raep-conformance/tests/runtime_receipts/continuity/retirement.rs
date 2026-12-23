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
    let server = ProtocolServer::<ReferenceDomain>::with_runtime(config, host.binding()).unwrap();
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

#[tokio::test(flavor = "current_thread")]
async fn scoped_create_keeps_original_waiter_pinned_after_the_worker_settles() {
    use raep_ports::Authentication;
    use raep_server::{CreateScopeError, Retirement};
    let host = Arc::new(PausedHost::default());
    let agent = AgentId::new("demo").unwrap();
    let principal = Principal {
        subject: SubjectId::new("alice").unwrap(),
        tenant: None,
    };
    let (server, lanes) = ProtocolServer::<ReferenceDomain>::with_scoped_creates(
        ServerConfig::default(),
        host.binding(),
        vec![(principal, agent.clone())],
    )
    .unwrap();
    let caps: CapabilitySet = [StandardCapability::ScopedCreate].into_iter().collect();
    let peer = Peer::connected(server, caps.clone());
    let (scope, proof) = lanes[0].issue().unwrap();
    let request = Request::Attach(AttachRequest {
        target: SessionTarget::ScopedCreate {
            target: agent.clone(),
            evidence: proof,
        },
        invocation: InvocationId::generate(),
        access: AttachAccess::AcquireController,
        after: None,
    });

    // Even a different authenticated, authorized principal cannot use the original
    // proof before the actual owner admits it or after the receipt exists.
    let other = Principal {
        subject: SubjectId::new("alice").unwrap(),
        tenant: Some(TenantId::new("other").unwrap()),
    };
    let mut grants = MemoryAuthorizer::<ReferenceResource>::default();
    grants.grant(
        other.clone(),
        ScopeCheck::<ReferenceResource> {
            scope: Scope::Standard(StandardScope::Control),
            resource: ResourceRef::Domain(ReferenceResource::Agent(agent)),
            operation: None,
        },
    );
    let (foreign, _) = peer
        .server
        .negotiate(
            Authentication {
                principal: other,
                expires_at_millis: None,
            },
            Negotiate {
                client: ClientId::generate(),
                domain: ReferenceDomain::identity().unwrap(),
                capabilities: caps.advertised(),
            },
            now(),
        )
        .unwrap();
    let foreign_read = || {
        peer.server.dispatch(
            &foreign,
            Envelope::new(FrameId::generate(), now(), (), request.clone()),
            &grants,
            now(),
        )
    };
    rejected(foreign_read().await.message, StandardErrorCode::Forbidden);
    assert_eq!(host.creates.load(Ordering::SeqCst), 0);
    {
        let awaiting = peer.send(request.clone());
        tokio::pin!(awaiting);
        tokio::select! {
            () = host.entered.notified() => {},
            value = &mut awaiting => panic!("unexpected early settlement: {value:?}"),
        }
        assert_eq!(lanes[0].retire(scope), Err(CreateScopeError::Busy));
        host.release.notify_one();
        // Do not poll the original waiter any further. The supervised worker
        // still commits the receipt. A separate replay proves it is settled.
        let binding = timeout(Duration::from_secs(3), async {
            loop {
                match peer.send(request.clone()).await {
                    Response::Attached(binding) => break binding,
                    response => rejected(response, StandardErrorCode::Conflict),
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(host.creates.load(Ordering::SeqCst), 1);
        assert_eq!(host.runtime.session_count(), 1);
        let detach = Request::Detach(DetachRequest {
            attachment: binding.attachment.clone(),
        });
        // Create authority over an agent does not grant Observe on its new session.
        rejected(
            peer.send(detach.clone()).await,
            StandardErrorCode::Forbidden,
        );
        let mut session_observer = MemoryAuthorizer::<ReferenceResource>::default();
        session_observer.grant(
            peer.connection.principal().clone(),
            ScopeCheck::<ReferenceResource> {
                scope: Scope::Standard(StandardScope::Observe),
                resource: ResourceRef::Session(binding.session.clone()),
                operation: None,
            },
        );
        let reply = peer
            .server
            .dispatch(
                &peer.connection,
                Envelope::new(FrameId::generate(), now(), (), detach),
                &session_observer,
                now(),
            )
            .await;
        assert_eq!(reply.message, Response::Detached(binding.attachment));
        rejected(foreign_read().await.message, StandardErrorCode::Forbidden);
        // Only the original still-unpolled continuation could subsequently bind.
        assert_eq!(lanes[0].retire(scope), Err(CreateScopeError::Busy));
    }
    // Dropping that waiter releases its pin, not the earlier receipt or host state.
    assert_eq!(lanes[0].retire(scope), Ok(Retirement::Retired));
    rejected(
        peer.send(request.clone()).await,
        StandardErrorCode::Forbidden,
    );
    assert_eq!(host.creates.load(Ordering::SeqCst), 1);

    let new_host = Arc::new(PausedHost::default());
    let (replacement, new_lanes) = ProtocolServer::<ReferenceDomain>::with_scoped_creates(
        ServerConfig::default(),
        new_host.binding(),
        vec![(
            peer.connection.principal().clone(),
            AgentId::new("demo").unwrap(),
        )],
    )
    .unwrap();
    let (new_scope, _) = new_lanes[0].issue().unwrap();
    let new_peer = Peer::connected(replacement, caps);
    assert_ne!(new_scope, scope);
    assert_eq!(
        new_lanes[0].retire(scope),
        Err(CreateScopeError::WrongLifetime)
    );
    rejected(new_peer.send(request).await, StandardErrorCode::Forbidden);
    assert_eq!(new_host.creates.load(Ordering::SeqCst), 0);
}
