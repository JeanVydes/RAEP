use raep_core::{
    Admission, AdmissionState, DeliveryError, Fingerprint, IdempotencyRegistry, OperationKey,
    ReplayWindow, SequenceExhausted, Sequencer,
};

#[test]
fn sequencer_is_monotonic_and_contiguous() {
    let mut sequencer = Sequencer::default();
    assert_eq!(sequencer.peek(), Some(1));
    assert_eq!(sequencer.allocate(), Ok(1));
    assert_eq!(sequencer.allocate(), Ok(2));
}

#[test]
fn sequencer_reports_exhaustion_instead_of_repeating() {
    let mut sequencer = Sequencer::from_high_water(u64::MAX - 1);
    assert_eq!(sequencer.allocate(), Ok(u64::MAX));
    assert_eq!(sequencer.allocate(), Err(SequenceExhausted));
    assert_eq!(sequencer.allocate(), Err(SequenceExhausted));
    assert!(sequencer.is_exhausted());
}

#[test]
fn sequencer_resumes_after_a_durable_high_water_mark() {
    let mut sequencer = Sequencer::from_high_water(41);
    assert_eq!(sequencer.allocate(), Ok(42));
}

#[test]
fn replay_window_reports_truncation_and_replays() {
    let mut window = ReplayWindow::new(2).unwrap();
    window.append(1, "one").unwrap();
    window.append(2, "two").unwrap();
    window.append(3, "three").unwrap();

    assert_eq!(
        window.replay_after(0),
        Err(DeliveryError::ReplayTruncated {
            requested: 1,
            first: 2
        })
    );
    assert_eq!(
        window.replay_after(1).unwrap(),
        vec![(2, "two"), (3, "three")]
    );
}

#[test]
fn replay_window_rejects_holes_and_duplicates() {
    let mut window = ReplayWindow::resume_at(4, 1).unwrap();
    window.append(2, "two").unwrap();
    assert_eq!(
        window.append(2, "duplicate"),
        Err(DeliveryError::NonContiguous {
            sequence: 2,
            expected: 3
        })
    );
    assert_eq!(
        window.append(4, "hole"),
        Err(DeliveryError::NonContiguous {
            sequence: 4,
            expected: 3
        })
    );
    window.append(3, "three").unwrap();
}

#[test]
fn replay_window_rejects_a_future_cursor() {
    let mut window = ReplayWindow::new(4).unwrap();
    window.append(1, "one").unwrap();
    assert_eq!(
        window.replay_after(9),
        Err(DeliveryError::CursorInFuture {
            requested: 9,
            newest: 1
        })
    );
    assert_eq!(window.replay_after(1).unwrap(), Vec::new());
}

#[test]
fn one_consumer_acknowledgement_does_not_destroy_another_consumers_replay() {
    let mut window = ReplayWindow::new(8).unwrap();
    window.register_consumer("fast").unwrap();
    window.register_consumer("slow").unwrap();
    for sequence in 1..=3 {
        window.append(sequence, sequence).unwrap();
    }
    window.acknowledge("fast", 3).unwrap();
    assert_eq!(window.first_sequence(), Some(1));
    assert_eq!(
        window.replay_for("slow", 0).unwrap(),
        vec![(1, 1), (2, 2), (3, 3)]
    );

    window.acknowledge("slow", 3).unwrap();
    assert_eq!(window.first_sequence(), None);
}

#[test]
fn acknowledgement_is_monotonic_and_bounded() {
    let mut window = ReplayWindow::new(4).unwrap();
    window.register_consumer("c").unwrap();
    window.append(1, ()).unwrap();
    window.append(2, ()).unwrap();
    window.acknowledge("c", 2).unwrap();
    window.acknowledge("c", 1).unwrap();
    assert_eq!(window.consumer_position("c"), Some(2));
    assert_eq!(
        window.acknowledge("c", 5),
        Err(DeliveryError::CursorInFuture {
            requested: 5,
            newest: 2
        })
    );
    assert!(window.acknowledge("unknown", 1).is_err());
}

#[test]
fn replay_window_bounds_registered_consumers() {
    let mut window: ReplayWindow<u8> = ReplayWindow::with_consumer_limit(4, 1).unwrap();
    window.register_consumer("a").unwrap();
    assert_eq!(
        window.register_consumer("b"),
        Err(DeliveryError::ConsumerLimit { max: 1 })
    );
    window.unregister_consumer("a");
    window.register_consumer("b").unwrap();
}

#[test]
fn replay_capacity_must_be_positive() {
    assert_eq!(
        ReplayWindow::<()>::new(0).err(),
        Some(DeliveryError::InvalidCapacity)
    );
    assert_eq!(
        IdempotencyRegistry::<()>::new(0).err(),
        Some(DeliveryError::InvalidCapacity)
    );
}

fn key(operation: &str) -> OperationKey {
    OperationKey::new("principal-a", "session:1", operation).unwrap()
}

fn fingerprint(value: &str) -> Fingerprint {
    Fingerprint::new(value).unwrap()
}

#[test]
fn concurrent_exact_duplicates_are_admitted_once() {
    let mut registry = IdempotencyRegistry::<&str>::new(4).unwrap();
    let request = fingerprint("same-content");
    let Admission::Reserved(first) = registry.admit(&key("op-1"), &request).unwrap() else {
        panic!("first admission reserves");
    };
    assert_eq!(
        registry.admit(&key("op-1"), &request).unwrap(),
        Admission::InFlight
    );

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
fn a_settled_outcome_is_never_replaced() {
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
fn principals_and_resources_are_part_of_the_operation_identity() {
    let mut registry = IdempotencyRegistry::<&str>::new(4).unwrap();
    let request = fingerprint("content");
    let _ = registry
        .admit(
            &OperationKey::new("principal-a", "session:1", "op-1").unwrap(),
            &request,
        )
        .unwrap();
    let other_principal = registry
        .admit(
            &OperationKey::new("principal-b", "session:1", "op-1").unwrap(),
            &request,
        )
        .unwrap();
    assert!(matches!(other_principal, Admission::Reserved(_)));
    let other_resource = registry
        .admit(
            &OperationKey::new("principal-a", "session:2", "op-1").unwrap(),
            &request,
        )
        .unwrap();
    assert!(matches!(other_resource, Admission::Reserved(_)));
}

#[test]
fn eviction_never_drops_an_in_flight_operation() {
    let mut registry = IdempotencyRegistry::<u32>::new(1).unwrap();
    let request = fingerprint("content");
    let _ = registry.admit(&key("running"), &request).unwrap();
    let Admission::Reserved(other) = registry.admit(&key("second"), &request).unwrap() else {
        panic!("a new operation is still admitted");
    };
    registry.settle(&other, 2, true, 0).unwrap();
    assert_eq!(
        registry.admit(&key("running"), &request).unwrap(),
        Admission::InFlight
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
fn fingerprints_reject_unbounded_or_foreign_text() {
    assert!(Fingerprint::new("").is_err());
    assert!(Fingerprint::new("x".repeat(Fingerprint::MAX_LEN + 1)).is_err());
    assert!(Fingerprint::new("has space").is_err());
    assert!(Fingerprint::new("sha256:ab_cd.01").is_ok());
}
