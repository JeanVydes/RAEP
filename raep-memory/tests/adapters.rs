#![cfg(test)]
use raep_memory::{MemoryArtifactStore, MemoryAuthorizer};
use raep_ports::{ArtifactStore, Authorization, Authorizer, ScopeCheck};

#[test]
fn memory_authorizer_and_artifact_store_are_explicit_adapters() {
    use raep_reference::{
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

#[test]
fn exact_close_resettlement_preserves_retention_and_requires_fence() {
    futures_lite::future::block_on(async {
        use raep_core::{Fingerprint, OperationKey};
        use raep_memory::MemoryJournal;
        use raep_ports::{
            CloseSettlement, DurableAdmission, DurableSessionJournal, OperationIntent,
            OperationReservation,
        };
        use raep_reference::{
            InvocationId, Principal, ReferenceDomain, ResourceRef, Response, SessionId, SubjectId,
        };
        let journal = MemoryJournal::<ReferenceDomain>::with_capacity(8.try_into().unwrap());
        let session = SessionId::generate();
        let key = OperationKey::new(
            Principal {
                subject: SubjectId::generate(),
                tenant: None,
            },
            ResourceRef::Session(session.clone()),
            InvocationId::generate(),
        );
        let lease = journal
            .acquire(session.as_str(), "owner", 30_000)
            .await
            .unwrap();
        let fence = lease.fencing_token;
        let fingerprint = Fingerprint::new([1; 32]);
        let mut request = OperationReservation {
            session: session.clone(),
            key: key.clone(),
            fingerprint: fingerprint.clone(),
            now_millis: 10,
            retention_millis: 10,
            intent: OperationIntent::Close,
            retry_with_stable_key: false,
            allow_effect: true,
        };
        let outcome = Response::Closed(session.clone());
        let settle = |at, token| journal.settle_closed(&session, &key, &fingerprint, at, token);
        assert_eq!(
            journal.reserve_operation(&request, fence).await.unwrap(),
            DurableAdmission::Fresh
        );
        assert!(settle(-1, fence).await.is_err());
        assert_eq!(
            journal.reserve_operation(&request, fence).await.unwrap(),
            DurableAdmission::InFlight
        );
        assert_eq!(settle(10, fence).await.unwrap(), CloseSettlement::Confirmed);
        assert_eq!(settle(19, fence).await.unwrap(), CloseSettlement::Confirmed);
        assert!(journal
            .settle_closed(&SessionId::generate(), &key, &fingerprint, 19, fence)
            .await
            .is_err());
        assert!(journal
            .settle_closed(&session, &key, &Fingerprint::new([2; 32]), 19, fence)
            .await
            .is_err());
        let mut wrong_intent = request.clone();
        wrong_intent.intent = OperationIntent::Command;
        wrong_intent.now_millis = 40;
        wrong_intent.retention_millis = 1;
        assert_eq!(
            journal
                .reserve_operation(&wrong_intent, fence)
                .await
                .unwrap(),
            DurableAdmission::Conflict
        );
        let mut malformed_close = request.clone();
        malformed_close.retry_with_stable_key = true;
        assert!(journal
            .reserve_operation(&malformed_close, fence)
            .await
            .is_err());
        request.allow_effect = false;
        request.now_millis = 19;
        request.retention_millis = 1;
        assert!(matches!(
            journal.reserve_operation(&request, fence).await.unwrap(),
            DurableAdmission::Replayed { outcome: replayed } if *replayed == outcome
        ));
        assert_eq!(
            settle(21, fence).await.unwrap(),
            CloseSettlement::RetiredExpired
        );
        request.now_millis = 21;
        request.retention_millis = 100;
        assert_eq!(
            journal.reserve_operation(&request, fence).await.unwrap(),
            DurableAdmission::EffectLimit
        );
        assert!(settle(21, fence).await.is_err());
        journal.release(&lease).await.unwrap();
        let next = journal
            .acquire(session.as_str(), "other", 30_000)
            .await
            .unwrap();
        assert_ne!(fence, next.fencing_token);
        assert!(settle(19, fence).await.is_err());
        assert!(settle(19, next.fencing_token).await.is_err());
        request.now_millis = 19;
        assert_eq!(
            journal
                .reserve_operation(&request, next.fencing_token)
                .await
                .unwrap(),
            DurableAdmission::EffectLimit
        );
        assert!(settle(19, fence).await.is_err());
    });
}
