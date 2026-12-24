#![cfg(test)]
//! A fresh negotiation can reclaim lost handshakes, never live owners.
use raep_ports::*;
use raep_reference::*;
use raep_server::{
    ConnectionError, OperationRegistry, ProtocolServer, RuntimeBinding, ServerConfig,
};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use tokio::sync::Notify;

#[path = "acceptance/host.rs"]
mod host;

fn server() -> ProtocolServer<ReferenceDomain> {
    let host = Arc::new(host::Host::default());
    let binding = RuntimeBinding::new(
        host.clone(),
        host.clone(),
        host.clone(),
        host.clone(),
        host.clone(),
        host,
        OperationRegistry::<ReferenceDomain>::new(1, 4096, 4096),
    );
    let mut config = ServerConfig::default();
    config.connection.connections = std::num::NonZeroUsize::MIN;
    ProtocolServer::with_runtime(config, binding).unwrap()
}

fn auth(subject: &str, expires_at_millis: Option<i64>) -> Authentication {
    Authentication {
        principal: Principal {
            subject: SubjectId::new(subject).unwrap(),
            tenant: None,
        },
        expires_at_millis,
    }
}

fn offer() -> Negotiate {
    Negotiate {
        client: ClientId::generate(),
        domain: ReferenceDomain::identity().unwrap(),
        capabilities: vec![],
    }
}

#[test]
fn only_an_authenticated_claim_before_the_deadline_can_keep_a_slot() {
    let server = server();
    let identity = auth("alice", None);
    let id = server
        .negotiate_unclaimed(identity.clone(), offer(), 0, 30)
        .unwrap()
        .connection;
    for (presented, error) in [
        (auth("bob", None), ConnectionError::PrincipalMismatch),
        (auth("alice", Some(29)), ConnectionError::Expired),
    ] {
        assert_eq!(server.connection(&id, &presented, 29).unwrap_err(), error);
    }
    assert_eq!(
        server.negotiate(identity.clone(), offer(), 29).unwrap_err(),
        ConnectionError::Capacity
    );
    assert_eq!(
        server.connection(&id, &identity, 30).unwrap_err(),
        ConnectionError::Expired
    );
    let (live, _) = server.negotiate(identity.clone(), offer(), 30).unwrap();
    assert_eq!(
        server.connection(&id, &identity, 30).unwrap_err(),
        ConnectionError::Unknown
    );
    // Socket-owned negotiations do not need a subsequent HTTP claim.
    assert_eq!(
        server.negotiate(identity, offer(), 90_000).unwrap_err(),
        ConnectionError::Capacity
    );
    live.check_live(90_000).unwrap();
}

#[test]
fn first_use_preserves_the_original_credential_ceiling() {
    let server = server();
    let unbounded = auth("alice", None);
    let id = server
        .negotiate_unclaimed(auth("alice", Some(100)), offer(), 0, 30)
        .unwrap()
        .connection;
    let handle = server
        .connection(&id, &auth("alice", Some(41)), 29)
        .unwrap();
    assert_eq!(handle.expires_at_millis(), Some(41));
    assert_eq!(
        server
            .negotiate(unbounded.clone(), offer(), 42)
            .unwrap_err(),
        ConnectionError::Capacity
    );
    let renewed = server.connection(&id, &unbounded, 99).unwrap();
    assert_eq!(renewed.expires_at_millis(), Some(100));
    assert_eq!(
        server.connection(&id, &unbounded, 100).unwrap_err(),
        ConnectionError::Expired
    );
    let stale = server
        .negotiate_unclaimed(auth("alice", Some(110)), offer(), 100, 130)
        .unwrap()
        .connection;
    assert_eq!(renewed.check_live(100), Err(ConnectionError::Revoked));
    assert_eq!(
        server.connection(&stale, &unbounded, 110).unwrap_err(),
        ConnectionError::Expired
    );
    assert!(server.negotiate(unbounded, offer(), 110).is_ok());
}
