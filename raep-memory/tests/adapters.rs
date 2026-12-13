#![cfg(test)]
use raep_memory::{MemoryArtifactStore, MemoryAuthorizer};
use raep_ports::{ArtifactStore, Authorization, Authorizer, ScopeCheck};

#[test]
fn memory_authorizer_and_artifact_store_are_explicit_adapters() {
    use raep_types::{
        Principal, ResourceRef, Scope, SessionId, StandardScope, SubjectId, TenantId,
    };
    let principal = Principal {
        subject: SubjectId::new("alice").unwrap(),
        tenant: None,
    };
    let scope = ScopeCheck {
        scope: Scope::Standard(StandardScope::Observe),
        resource: ResourceRef::Session(SessionId::new("resource").unwrap()),
        operation: None,
    };
    let mut authorizer = MemoryAuthorizer::default();
    authorizer.grant(principal.clone(), scope.clone());
    let allowed = futures_lite::future::block_on(authorizer.authorize(&principal, &scope)).unwrap();
    assert_eq!(allowed, Authorization::Allowed);

    let other = Principal {
        tenant: Some(TenantId::new("other").unwrap()),
        ..principal.clone()
    };
    assert!(matches!(
        futures_lite::future::block_on(authorizer.authorize(&other, &scope)).unwrap(),
        Authorization::Denied { .. }
    ));
    let elsewhere = ScopeCheck {
        resource: ResourceRef::Session(SessionId::new("elsewhere").unwrap()),
        ..scope
    };
    assert!(matches!(
        futures_lite::future::block_on(authorizer.authorize(&principal, &elsewhere)).unwrap(),
        Authorization::Denied { .. }
    ));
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
