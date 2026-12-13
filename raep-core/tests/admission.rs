//! Admission lifecycle and capacity tests for [`IdempotencyRegistry`].
//!
//! Each test is written to fail on the pre-lifecycle registry: the abandoned
//! state, the capacity bound and the single-settlement guarantee are all
//! observable through the public API.

use raep_core::{
    Admission, AdmissionState, DeliveryError, Fingerprint, IdempotencyRegistry, OperationKey,
};

use raep_types::{InvocationId, Principal, ResourceRef, SessionId, SubjectId};
fn scoped(subject: &str, session: &str, operation: &str) -> OperationKey {
    OperationKey::new(
        Principal {
            subject: SubjectId::new(subject).unwrap(),
            tenant: None,
        },
        ResourceRef::Session(SessionId::new(session).unwrap()),
        InvocationId::new(operation).unwrap(),
    )
}

fn key(operation: &str) -> OperationKey {
    scoped("principal-a", "s1", operation)
}

fn fingerprint(value: &str) -> Fingerprint {
    let mut bytes = [0; 32];
    for (to, from) in bytes.iter_mut().zip(value.bytes()) {
        *to = from;
    }
    Fingerprint::new(bytes)
}

#[test]
fn a_full_registry_rejects_instead_of_exceeding_capacity() {
    let mut registry = IdempotencyRegistry::<u32>::new(1).unwrap();
    let request = fingerprint("content");
    let Admission::Reserved(first) = registry.admit(&key("first"), &request).unwrap() else {
        panic!("first admission reserves");
    };
    assert_eq!(
        registry.admit(&key("second"), &request).err(),
        Some(DeliveryError::AdmissionSaturated { capacity: 1 })
    );
    assert_eq!(registry.len(), 1);
    assert_eq!(
        registry.admit(&key("first"), &request).unwrap(),
        Admission::InFlight
    );

    // Settling the retained operation makes room again.
    registry.settle(&first, 1, true, 0).unwrap();
    assert!(matches!(
        registry.admit(&key("second"), &request).unwrap(),
        Admission::Reserved(_)
    ));
    assert_eq!(registry.len(), 1);
}

#[test]
fn an_abandoned_operation_is_indeterminate_not_in_flight() {
    let mut registry = IdempotencyRegistry::<u32>::new(4).unwrap();
    let request = fingerprint("content");
    let Admission::Reserved(reservation) = registry.admit(&key("op"), &request).unwrap() else {
        panic!("reserves");
    };
    registry.abandon(reservation);
    assert_eq!(
        registry.admit(&key("op"), &request).unwrap(),
        Admission::Indeterminate
    );
    // Indeterminate is not Completed, Rejected or Unknown.
    assert_ne!(
        registry.admit(&key("op"), &request).unwrap(),
        Admission::Recorded {
            state: AdmissionState::Unknown,
            outcome: &0u32
        }
    );
}

#[test]
fn only_an_explicit_stable_key_retry_reopens_an_indeterminate_operation() {
    let mut registry = IdempotencyRegistry::<u32>::new(4).unwrap();
    let request = fingerprint("content");
    let operation = key("op");
    let Admission::Reserved(first) = registry.admit(&operation, &request).unwrap() else {
        panic!("reserves");
    };
    registry.abandon(first);
    assert_eq!(
        registry.admit(&operation, &request).unwrap(),
        Admission::Indeterminate
    );

    let Admission::Reserved(retry) = registry.retry_indeterminate(&operation, &request).unwrap()
    else {
        panic!("explicit stable-key reconciliation reserves a new generation");
    };
    assert_eq!(registry.settle(&retry, 7, true, 10), Ok(()));
    assert!(matches!(
        registry.admit(&operation, &request).unwrap(),
        Admission::Recorded {
            state: AdmissionState::Completed,
            outcome: 7
        }
    ));
}

#[test]
fn a_dropped_reservation_is_indeterminate_even_under_capacity_pressure() {
    let mut registry = IdempotencyRegistry::<u32>::new(1).unwrap();
    let request = fingerprint("content");
    let Admission::Reserved(reservation) = registry.admit(&key("first"), &request).unwrap() else {
        panic!("reserves");
    };
    drop(reservation);
    assert_eq!(
        registry.admit(&key("first"), &request).unwrap(),
        Admission::Indeterminate
    );
    assert_eq!(
        registry.admit(&key("second"), &request).err(),
        Some(DeliveryError::AdmissionSaturated { capacity: 1 })
    );
    assert_eq!(
        registry.admit(&key("first"), &request).unwrap(),
        Admission::Indeterminate
    );
}

#[test]
fn active_receipts_are_not_forgotten_by_age_or_capacity() {
    let mut registry = IdempotencyRegistry::retaining(1).unwrap();
    let first = key("first");
    let other = key("other");
    let digest = fingerprint("data");
    let Admission::Reserved(token) = registry.admit(&first, &digest).unwrap() else {
        panic!("missing reservation")
    };
    registry.settle(&token, 123, true, 10).unwrap();
    registry.expire_unless(20, |k, v| k == &first && *v == 123);
    assert_eq!(
        registry.admit(&other, &digest).err(),
        Some(DeliveryError::AdmissionSaturated { capacity: 1 })
    );
    assert!(matches!(
        registry.admit(&first, &digest).unwrap(),
        Admission::Recorded { outcome: &123, .. }
    ));
    registry.expire(20);
    assert!(matches!(
        registry.admit(&other, &digest).unwrap(),
        Admission::Reserved(_)
    ));
}

#[test]
fn a_reservation_cannot_settle_twice() {
    let mut registry = IdempotencyRegistry::<u32>::new(4).unwrap();
    let request = fingerprint("content");
    let Admission::Reserved(reservation) = registry.admit(&key("op"), &request).unwrap() else {
        panic!("reserves");
    };
    let token = reservation.clone();
    registry.settle(&reservation, 1, true, 0).unwrap();
    assert!(registry.settle(&token, 2, true, 0).is_err());
    assert_eq!(
        registry.admit(&key("op"), &request).unwrap(),
        Admission::Recorded {
            state: AdmissionState::Completed,
            outcome: &1
        }
    );
}

#[test]
fn a_second_token_abandons_only_after_the_last_is_dropped() {
    let mut registry = IdempotencyRegistry::<u32>::new(4).unwrap();
    let request = fingerprint("content");
    let Admission::Reserved(reservation) = registry.admit(&key("op"), &request).unwrap() else {
        panic!("reserves");
    };
    let token = reservation.clone();
    drop(reservation);
    assert_eq!(
        registry.admit(&key("op"), &request).unwrap(),
        Admission::InFlight
    );
    drop(token);
    assert_eq!(
        registry.admit(&key("op"), &request).unwrap(),
        Admission::Indeterminate
    );
}

#[test]
fn an_abandoned_reservation_cannot_settle() {
    let mut registry = IdempotencyRegistry::<u32>::new(4).unwrap();
    let request = fingerprint("content");
    let Admission::Reserved(reservation) = registry.admit(&key("op"), &request).unwrap() else {
        panic!("reserves");
    };
    let token = reservation.clone();
    registry.abandon(reservation);
    assert!(registry.settle(&token, 1, true, 0).is_err());
    assert_eq!(
        registry.admit(&key("op"), &request).unwrap(),
        Admission::Indeterminate
    );
}

#[test]
fn duplicate_settled_outcome_is_not_replaced() {
    let mut registry = IdempotencyRegistry::<&str>::new(4).unwrap();
    let request = fingerprint("content");
    let Admission::Reserved(reservation) = registry.admit(&key("op-1"), &request).unwrap() else {
        panic!("first admission reserves");
    };
    registry.settle(&reservation, "done", true, 10).unwrap();
    assert!(registry.settle(&reservation, "other", true, 11).is_err());
    assert_eq!(
        registry.admit(&key("op-1"), &request).unwrap(),
        Admission::Recorded {
            state: AdmissionState::Completed,
            outcome: &"done"
        }
    );
}

#[test]
fn concurrent_duplicates_are_admitted_once() {
    let mut registry = IdempotencyRegistry::<&str>::new(4).unwrap();
    let request = fingerprint("same-content");
    let Admission::Reserved(first) = registry.admit(&key("op-1"), &request).unwrap() else {
        panic!("first admission reserves");
    };
    assert_eq!(
        registry.admit(&key("op-1"), &request).unwrap(),
        Admission::InFlight
    );
    assert_eq!(
        registry.admit(&key("op-1"), &request).unwrap(),
        Admission::InFlight
    );
    assert_eq!(registry.len(), 1);

    registry.settle(&first, "done", true, 10).unwrap();
    assert_eq!(
        registry.admit(&key("op-1"), &request).unwrap(),
        Admission::Recorded {
            state: AdmissionState::Completed,
            outcome: &"done"
        }
    );
}

#[test]
fn the_same_identifier_with_different_content_is_a_conflict() {
    let mut registry = IdempotencyRegistry::<&str>::new(4).unwrap();
    let _ = registry.admit(&key("op-1"), &fingerprint("first")).unwrap();
    assert_eq!(
        registry
            .admit(&key("op-1"), &fingerprint("second"))
            .unwrap(),
        Admission::Conflict
    );
}

#[test]
fn principals_and_resources_are_part_of_the_operation_identity() {
    let mut registry = IdempotencyRegistry::<&str>::new(4).unwrap();
    let request = fingerprint("content");
    let _ = registry
        .admit(&scoped("principal-a", "s1", "op-1"), &request)
        .unwrap();
    let other_principal = registry
        .admit(&scoped("principal-b", "s1", "op-1"), &request)
        .unwrap();
    assert!(matches!(other_principal, Admission::Reserved(_)));
    let other_resource = registry
        .admit(&scoped("principal-a", "s2", "op-1"), &request)
        .unwrap();
    assert!(matches!(other_resource, Admission::Reserved(_)));
}

#[test]
fn eviction_keeps_an_in_flight_operation_and_evicts_settled_fifo() {
    let mut registry = IdempotencyRegistry::<u32>::new(2).unwrap();
    let request = fingerprint("content");

    // An in-flight operation is never evicted, even when it is the oldest.
    let Admission::Reserved(running) = registry.admit(&key("running"), &request).unwrap() else {
        panic!("reserves");
    };
    let Admission::Reserved(first) = registry.admit(&key("first"), &request).unwrap() else {
        panic!("reserves");
    };
    registry.settle(&first, 1, true, 0).unwrap();

    // Capacity holds one in-flight and one settled entry: the settled entry
    // makes room for the next operation instead of the running one.
    let Admission::Reserved(second) = registry.admit(&key("second"), &request).unwrap() else {
        panic!("reserves");
    };
    registry.settle(&second, 2, true, 0).unwrap();
    assert_eq!(
        registry.admit(&key("running"), &request).unwrap(),
        Admission::InFlight
    );
    assert_eq!(
        registry.admit(&key("second"), &request).unwrap(),
        Admission::Recorded {
            state: AdmissionState::Completed,
            outcome: &2
        }
    );

    // `first` was the oldest settled outcome, so it was evicted before
    // `second`: a changed fingerprint reserves anew instead of conflicting.
    assert!(matches!(
        registry
            .admit(&key("first"), &fingerprint("other"))
            .unwrap(),
        Admission::Reserved(_)
    ));
    drop(running);
}

#[test]
fn a_rejected_outcome_is_distinguishable_from_a_completed_one() {
    let mut registry = IdempotencyRegistry::<u32>::new(4).unwrap();
    let request = fingerprint("content");
    let Admission::Reserved(reservation) = registry.admit(&key("op"), &request).unwrap() else {
        panic!("reserves");
    };
    registry.settle(&reservation, 7, false, 0).unwrap();
    assert_eq!(
        registry.admit(&key("op"), &request).unwrap(),
        Admission::Recorded {
            state: AdmissionState::Rejected,
            outcome: &7
        }
    );
    assert_ne!(
        registry.admit(&key("op"), &request).unwrap(),
        Admission::Recorded {
            state: AdmissionState::Completed,
            outcome: &7
        }
    );
}

#[test]
fn retention_expiry_drops_only_settled_entries() {
    let mut registry = IdempotencyRegistry::<u32>::new(4).unwrap();
    let request = fingerprint("content");
    let Admission::Reserved(reservation) = registry.admit(&key("settled"), &request).unwrap()
    else {
        panic!("reserves");
    };
    registry.settle(&reservation, 1, true, 100).unwrap();
    let _ = registry.admit(&key("running"), &request).unwrap();
    registry.expire(101);
    assert_eq!(registry.len(), 1);
    assert!(matches!(
        registry.admit(&key("settled"), &request).unwrap(),
        Admission::Reserved(_)
    ));
}

#[test]
fn an_indeterminate_outcome_survives_retention_expiry() {
    let mut registry = IdempotencyRegistry::<u32>::new(4).unwrap();
    let request = fingerprint("content");
    let Admission::Reserved(reservation) = registry.admit(&key("op"), &request).unwrap() else {
        panic!("reserves");
    };
    registry.abandon(reservation);
    registry.expire(i64::MAX);
    assert_eq!(
        registry.admit(&key("op"), &request).unwrap(),
        Admission::Indeterminate
    );
}

#[test]
fn fingerprints_preserve_every_digest_byte() {
    let bytes = std::array::from_fn(|i| u8::try_from(i).unwrap());
    assert_eq!(Fingerprint::new(bytes).as_bytes(), &bytes);
}
