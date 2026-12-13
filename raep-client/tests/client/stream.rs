//! Ordered delivery is independent of request correlation.
use super::*;

#[test]
fn independent_session_or_stream_cannot_advance_a_bound_cursor() {
    let (mut c, s) = connected(2);
    let mut wrong = event(1);
    wrong.header.metadata.session = SessionId::generate();
    s.push(wrong.into());
    assert!(matches!(
        run(c.receive()),
        Err(NextError::Client(ClientError::StreamReplaced))
    ));
    assert!(c.cursor().is_none());
    let mut tracker = StreamTracker::new(None, 1).unwrap();
    tracker.accept(&event(1), 0).unwrap();
    let mut other = event(2);
    other.header.metadata.position.stream = StreamId::generate();
    assert_eq!(tracker.accept(&other, 0), Err(ClientError::StreamReplaced));
    assert_eq!(tracker.received_cursor(), 1);
}
#[test]
fn gaps_duplicates_conflicts_expiry_and_generations_are_distinct() {
    let mut tracker = StreamTracker::new(None, 2).unwrap();
    let first = event(1);
    assert_eq!(
        tracker.accept(&first, 0),
        Ok(Delivery::Deliver { sequence: 1 })
    );
    assert_eq!(
        tracker.accept(&first, 0),
        Ok(Delivery::Duplicate { sequence: 1 })
    );
    let mut altered = first.clone();
    altered.message = Event::Execution(ExecutionObservationPayload {
        execution_id: ExecutionId::generate(),
        observation: ExecutionObservation::Lifecycle(ExecutionLifecycle::Admitted),
    });
    assert_eq!(
        tracker.accept(&altered, 0),
        Err(ClientError::ConflictingDuplicate { sequence: 1 })
    );
    assert_eq!(
        tracker.accept(&event(3), 0),
        Ok(Delivery::Gap {
            resume_from: 0,
            next: 3
        })
    );
    tracker.confirm(1).unwrap();
    for seq in 2..=4 {
        tracker.accept(&event(seq), 0).unwrap();
        tracker.confirm(seq).unwrap();
    }
    assert_eq!(tracker.retained(), 2);
    assert_eq!(
        tracker.accept(&first, 0),
        Ok(Delivery::Expired { sequence: 1 })
    );
    tracker.replace_stream().unwrap();
    assert_eq!(
        tracker.accept(&event(5), 0),
        Ok(Delivery::StaleGeneration { generation: 0 })
    );
    assert_eq!(
        tracker.accept(&event(6), 1),
        Ok(Delivery::Gap {
            resume_from: 4,
            next: 6
        })
    );
}
#[test]
fn only_contiguous_application_confirmation_advances_ack_without_consuming_a_slot() {
    let (mut c, s) = connected(2);
    s.push(event(1).into());
    s.push(event(2).into());
    s.push(event(3).into());
    let one = run(c.receive()).unwrap().unwrap();
    let two = run(c.receive()).unwrap().unwrap();
    assert_eq!(
        c.confirm_processed(&two),
        Err(ClientError::ConfirmationGap {
            requested: 2,
            expected: 1
        })
    );
    assert!(run(c.acknowledge_confirmed(1)).unwrap().is_none());
    assert!(matches!(
        run(c.receive()),
        Err(NextError::Client(ClientError::ConfirmationBackpressure))
    ));
    c.confirm_processed(&one).unwrap();
    let ack = run(c.acknowledge_confirmed(2)).unwrap().unwrap();
    let Frame::Control(Envelope {
        header,
        message: Control::Ack(body),
    }) = s.last()
    else {
        panic!("expected ACK")
    };
    assert_eq!(header.id, ack);
    assert_eq!(body.attachment, c.attachment().unwrap().attachment);
    assert_eq!(body.position.sequence.get(), 1);
    assert_eq!(body.position.stream, stream_id());
    assert_eq!(c.pending(), 0);
    assert!(run(c.acknowledge_confirmed(3)).unwrap().is_none());
    assert_eq!(
        run(c.receive()).unwrap().unwrap().delivery,
        Delivery::Deliver { sequence: 3 }
    );
}
#[test]
fn replay_rejects_unconfirmed_tokens_and_preserves_public_gap_bounds() {
    let (mut c, s) = connected(2);
    s.push(event(1).into());
    let one = run(c.receive()).unwrap().unwrap();
    let replay = run(c.replay(2)).unwrap();
    assert!(matches!(
        s.last(),
        Frame::Control(Envelope {
            message: Control::Replay(Replay { after: None, .. }),
            ..
        })
    ));
    assert_eq!(
        c.confirm_processed(&one),
        Err(ClientError::NotPendingConfirmation)
    );
    let gap = ReplayGap {
        stream: stream_id(),
        earliest: Sequence::new(4),
        high_water: Sequence::new(10),
    };
    let error = Response::Rejected(ProtocolError::replay_unavailable("expired", gap));
    s.answer(replay, error.clone());
    let processed = run(c.receive()).unwrap().unwrap();
    assert_eq!(
        processed.delivery,
        Delivery::ReplayExpired { resume_from: 0 }
    );
    assert!(matches!(processed.frame,Frame::Response(r) if r.message==error));
    assert!(c.cursor().is_none());
}
#[test]
fn confirmed_baseline_rejects_regression_and_exhausted_sequence_does_not_wrap() {
    let last = StreamPosition {
        stream: stream_id(),
        sequence: Sequence::MAX,
    };
    let mut tracker = StreamTracker::new(Some(last.clone()), 2).unwrap();
    assert!(matches!(
        tracker.rebuild_at(1),
        Err(ClientError::CursorRegression { .. })
    ));
    assert_eq!(
        tracker.accept(&event(1), 0),
        Ok(Delivery::Expired { sequence: 1 })
    );
    assert_eq!(tracker.cursor(), Some(last));
}
