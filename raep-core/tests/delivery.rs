#![cfg(test)]
//! Delivery and replay tests for [`ReplayWindow`], [`Sequencer`] and their
//! error taxonomy.

use raep_core::{DeliveryError, ReplayWindow, SequenceExhausted, Sequencer};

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
fn replay_after_the_newest_sequence_is_empty_not_future() {
    let mut window = ReplayWindow::new(4).unwrap();
    window.append(1, "one").unwrap();
    window.append(2, "two").unwrap();
    assert_eq!(window.replay_after(2), Ok(Vec::new()));

    // The last representable sequence is caught up too, not a future cursor.
    let mut at_max = ReplayWindow::resume_at_with_consumer_limit(4, 4, u64::MAX - 1).unwrap();
    at_max.append(u64::MAX, "last").unwrap();
    at_max.register_consumer_at("c", u64::MAX).unwrap();
    assert_eq!(at_max.replay_after(u64::MAX), Ok(Vec::new()));
    assert_eq!(at_max.replay_for("c", u64::MAX), Ok(Vec::new()));
    assert_eq!(
        at_max.replay_after(u64::MAX - 1).unwrap(),
        vec![(u64::MAX, "last")]
    );
}

#[test]
fn an_exhausted_stream_reports_exhaustion_not_a_hole() {
    let mut window = ReplayWindow::resume_at(4, u64::MAX).unwrap();
    assert_eq!(window.append(0, "x"), Err(DeliveryError::SequenceExhausted));
    assert_ne!(
        window.append(0, "x"),
        Err(DeliveryError::NonContiguous {
            sequence: 0,
            expected: u64::MAX
        })
    );
    assert_eq!(window.high_water(), u64::MAX);
}

#[test]
fn resumed_delivery_preserves_the_consumer_bound() {
    let mut window: ReplayWindow<u8> =
        ReplayWindow::resume_at_with_consumer_limit(4, 1, 10).unwrap();
    assert_eq!(window.consumer_limit(), 1);
    window.register_consumer_at("a", 10).unwrap();
    assert_eq!(
        window.register_consumer_at("b", 10),
        Err(DeliveryError::ConsumerLimit { max: 1 })
    );
    assert_eq!(window.high_water(), 10);

    // The default constructor keeps the documented default bound.
    let default: ReplayWindow<u8> = ReplayWindow::resume_at(4, 10).unwrap();
    assert_eq!(default.consumer_limit(), 64);
}

#[test]
fn bounded_replay_respects_items_and_bytes() {
    let mut window = ReplayWindow::new(8).unwrap();
    for sequence in 1..=5 {
        window.append(sequence, vec![0u8; 10]).unwrap();
    }
    let size = |item: &Vec<u8>| item.len();

    let by_items = window.replay_batch_after(0, 2, 1024, size).unwrap();
    assert_eq!(by_items.len(), 2);
    assert_eq!(by_items.items()[0].0, 1);
    assert_eq!(by_items.items()[1].0, 2);
    assert_eq!(by_items.cursor(), 2);
    assert!(by_items.has_more());

    let by_bytes = window.replay_batch_after(0, 8, 25, size).unwrap();
    assert_eq!(by_bytes.len(), 2);
    assert_eq!(by_bytes.cursor(), 2);
    assert!(by_bytes.has_more());

    let rest = window
        .replay_batch_after(by_bytes.cursor(), 8, 1024, size)
        .unwrap();
    assert_eq!(rest.len(), 3);
    assert_eq!(rest.cursor(), 5);
    assert!(!rest.has_more());

    let caught_up = window.replay_batch_after(5, 8, 1024, size).unwrap();
    assert!(caught_up.is_empty());
    assert_eq!(caught_up.cursor(), 5);
    assert!(!caught_up.has_more());
}

#[test]
fn bounded_replay_rejects_zero_bounds_and_oversized_items() {
    let mut window = ReplayWindow::new(4).unwrap();
    window.append(1, "ten bytes!".to_owned()).unwrap();
    let size = |item: &String| item.len();

    assert_eq!(
        window.replay_batch_after(0, 0, 1024, size).err(),
        Some(DeliveryError::InvalidLimit)
    );
    assert_eq!(
        window.replay_batch_after(0, 1, 0, size).err(),
        Some(DeliveryError::InvalidLimit)
    );
    assert_eq!(
        window.replay_batch_after(0, 1, 4, size).err(),
        Some(DeliveryError::ItemTooLarge {
            sequence: 1,
            bytes: 10,
            limit: 4
        })
    );
}

#[test]
fn bounded_replay_for_requires_a_registered_consumer() {
    let mut window = ReplayWindow::new(4).unwrap();
    window.append(1, ()).unwrap();
    let size = |_: &()| 0;
    assert!(window.replay_batch_for("unknown", 0, 1, 1, size).is_err());
    window.register_consumer("c").unwrap();
    assert_eq!(
        window.replay_batch_for("c", 0, 1, 1, size).unwrap().len(),
        1
    );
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
fn a_disconnected_consumer_is_unregistered_and_stops_retaining() {
    let mut window = ReplayWindow::new(8).unwrap();
    window.register_consumer("stays").unwrap();
    window.register_consumer("leaves").unwrap();
    for sequence in 1..=3 {
        window.append(sequence, sequence).unwrap();
    }
    window.acknowledge("stays", 3).unwrap();
    assert_eq!(window.first_sequence(), Some(1));

    window.unregister_consumer("leaves");
    assert_eq!(window.consumer_position("leaves"), None);
    assert_eq!(window.first_sequence(), None);
    // An unregistered consumer cannot replay or acknowledge any more.
    assert!(window.replay_for("leaves", 0).is_err());
    assert!(window.acknowledge("leaves", 3).is_err());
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
        raep_core::IdempotencyRegistry::<(), ()>::new(0).err(),
        Some(DeliveryError::InvalidCapacity)
    );
}
