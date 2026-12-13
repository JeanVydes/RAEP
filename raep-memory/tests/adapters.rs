use raep_domain::{DomainEvent, DomainEventKind, EntityId, Scope, Session};
use raep_memory::{MemoryArtifactStore, MemoryAuthorizer, MemorySessionStore};
use raep_ports::{ArtifactStore, Authorization, Authorizer, SessionStore};

#[test]
fn memory_store_assigns_session_local_sequences() {
    let id = EntityId::new("session").unwrap();
    let store = MemorySessionStore::default();
    let event = || {
        DomainEvent::new(
            1,
            DomainEventKind::SessionCreated {
                session_id: id.clone(),
            },
        )
    };

    store
        .commit(Session::new(id.clone()), vec![event()])
        .unwrap();
    let events = store
        .commit(Session::new(id.clone()), vec![event()])
        .unwrap();

    assert_eq!(store.events(&id).len(), 2);
    assert_eq!(events[0].sequence(), 2);
    assert_eq!(store.events_after(&id, 1, 10).unwrap().len(), 1);
}

#[test]
fn memory_authorizer_and_artifact_store_are_explicit_adapters() {
    let scope = Scope::new("session:read").unwrap();
    let mut authorizer = MemoryAuthorizer::default();
    authorizer.grant("alice", scope.clone());
    let allowed = futures_lite::future::block_on(authorizer.authorize("alice", &scope)).unwrap();
    assert_eq!(allowed, Authorization::Allowed);

    let mut artifacts = MemoryArtifactStore::default();
    let reference = futures_lite::future::block_on(artifacts.put("text/plain", b"hello")).unwrap();
    let read = futures_lite::future::block_on(artifacts.read(&reference.id, 0, 3))
        .unwrap()
        .unwrap();
    assert_eq!(read.bytes, b"hel".to_vec());
    assert!(read.has_more, "three of five bytes were read");
    let rest = futures_lite::future::block_on(artifacts.read(&reference.id, 3, 1024))
        .unwrap()
        .unwrap();
    assert_eq!(rest.bytes, b"lo".to_vec());
    assert!(!rest.has_more);
    // An offset beyond the artifact is a typed error, not an empty success.
    assert!(futures_lite::future::block_on(artifacts.read(&reference.id, 99, 1)).is_err());
}
