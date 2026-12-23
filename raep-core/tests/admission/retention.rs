use super::*;
#[test]
fn a_full_registry_rejects_instead_of_exceeding_capacity() {
    let mut registry = IdempotencyRegistry::<u32, ReferenceResource>::new(1).unwrap();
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
fn eviction_keeps_an_in_flight_operation_and_evicts_settled_fifo() {
    let mut registry = IdempotencyRegistry::<u32, ReferenceResource>::new(2).unwrap();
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
fn retention_expiry_drops_only_settled_entries() {
    let mut registry = IdempotencyRegistry::<u32, ReferenceResource>::new(4).unwrap();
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
    let mut registry = IdempotencyRegistry::<u32, ReferenceResource>::new(4).unwrap();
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
