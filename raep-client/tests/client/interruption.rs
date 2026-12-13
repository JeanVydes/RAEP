use super::*;

fn expired(attachment: AttachmentId, stream: StreamId) -> DeliveryInterrupted {
    DeliveryInterrupted {
        attachment,
        error: ProtocolError::replay_unavailable(
            "expired",
            ReplayGap {
                stream,
                earliest: Sequence::new(6),
                high_water: Sequence::new(12),
            },
        ),
    }
}

#[test]
fn live_gap_invalidates_unconfirmed_delivery_without_answering_or_acknowledging() {
    let (mut client, script) = connected(4);
    let old = client.attachment().unwrap().attachment.clone();
    let pending = run(client.send(discover())).unwrap();
    script.push(event(1).into());
    let one = run(client.receive()).unwrap().unwrap();
    client.confirm_processed(&one).unwrap();
    script.push(event(2).into());
    let two = run(client.receive()).unwrap().unwrap();
    let cursor = client.cursor().unwrap();
    let frame = control(Control::DeliveryInterrupted(expired(
        old.clone(),
        stream_id(),
    )));
    let last = script.last();
    script.push(frame.clone());
    let gap = run(client.receive()).unwrap().unwrap();
    assert_eq!(gap.frame, frame);
    assert_eq!(gap.delivery, Delivery::ReplayExpired { resume_from: 1 });
    assert_eq!(gap.correlation, Correlated::Event);
    assert_eq!(client.pending(), 1);
    assert!(client.delivery_interrupted());
    assert_eq!(client.cursor(), Some(cursor.clone()));
    assert_eq!(
        client.confirm_processed(&two),
        Err(ClientError::NotPendingConfirmation)
    );
    assert!(run(client.acknowledge_confirmed(5)).is_err());
    assert!(run(client.replay(6)).is_err());
    assert_eq!(script.last(), last);
    assert!(client.forget(&pending));

    let cancel = run(client.send(request(Request::Cancel(CancelRequest {
        attachment: old.clone(),
        invocation: InvocationId::generate(),
        execution: ExecutionId::generate(),
    }))))
    .unwrap();
    assert!(client.forget(&cancel));
    let detach = run(client.send(request(Request::Detach(DetachRequest {
        attachment: old.clone(),
    }))))
    .unwrap();
    script.answer(detach, Response::Detached(old));
    run(client.receive()).unwrap();
    assert!(client.attachment().is_none());
    assert_eq!(client.cursor(), Some(cursor));
    // The application explicitly rebuilt through sequence 6, not through
    // the server's high-water mark. The control itself did not choose that.
    let mut next = attach();
    next.after = Some(StreamPosition {
        stream: stream_id(),
        sequence: Sequence::new(6).unwrap(),
    });
    let id = run(client.send(request(Request::Attach(next)))).unwrap();
    script.answer(id, Response::Attached(binding()));
    run(client.receive()).unwrap();
    assert!(!client.delivery_interrupted());
    assert!(run(client.acknowledge_confirmed(7)).unwrap().is_none());
    script.push(event(7).into());
    let seven = run(client.receive()).unwrap().unwrap();
    assert_eq!(seven.delivery, Delivery::Deliver { sequence: 7 });
    client.confirm_processed(&seven).unwrap();
    assert!(run(client.acknowledge_confirmed(8)).unwrap().is_some());
}

#[test]
fn interruption_is_scoped_to_one_active_reader_and_exact_gap_stream() {
    for (wrong_attachment, wrong_stream) in [(true, false), (false, true), (false, false)] {
        let (mut client, script) = connected(4);
        let old = client.attachment().unwrap().attachment.clone();
        let mut notice = expired(
            if wrong_attachment {
                AttachmentId::generate()
            } else {
                old
            },
            if wrong_stream {
                StreamId::generate()
            } else {
                stream_id()
            },
        );
        if !wrong_stream && !wrong_attachment {
            notice.error.replay_gap = None;
        }
        script.push(control(Control::DeliveryInterrupted(notice)));
        let err = run(client.receive()).unwrap_err();
        let expected = if wrong_attachment {
            ClientError::Attachment
        } else if wrong_stream {
            ClientError::StreamReplaced
        } else {
            ClientError::Protocol
        };
        assert!(matches!(err,NextError::Client(e) if e==expected));
        assert!(!client.delivery_interrupted());
        assert!(client.cursor().is_none());
    }
}
#[test]
fn ordinary_interruption_is_not_fabricated_retention_loss() {
    let (mut client, script) = connected(4);
    let old = client.attachment().unwrap().attachment.clone();
    let error = ProtocolError::new(
        ErrorCode::Standard(StandardErrorCode::Forbidden),
        "no access",
    );
    script.push(control(Control::DeliveryInterrupted(DeliveryInterrupted {
        attachment: old,
        error,
    })));
    assert_eq!(
        run(client.receive()).unwrap().unwrap().delivery,
        Delivery::Interrupted
    );
    script.push(event(1).into());
    assert!(matches!(
        run(client.receive()),
        Err(NextError::Client(ClientError::Attachment))
    ));
}

#[test]
fn explicit_replay_cannot_use_another_streams_gap() {
    let (mut client, script) = connected(4);
    let attachment = client.attachment().unwrap().attachment.clone();
    let replay = run(client.replay(1)).unwrap();
    script.answer(
        replay,
        Response::Rejected(expired(attachment, StreamId::generate()).error),
    );
    assert!(matches!(
        run(client.receive()),
        Err(NextError::Client(ClientError::StreamReplaced))
    ));
    assert!(client.cursor().is_none());
}

#[test]
fn close_preserves_late_terminal_and_confirmed_ack_until_explicit_detach() {
    let (mut client, script) = connected(4);
    let attachment = client.attachment().unwrap().attachment.clone();
    let id = run(client.send(request(Request::Close(CloseRequest {
        attachment: attachment.clone(),
        invocation: InvocationId::generate(),
    }))))
    .unwrap();
    script.answer(id, Response::Closed(session()));
    run(client.receive()).unwrap();
    assert_eq!(client.attachment().unwrap().attachment, attachment);
    let submit = SubmitRequest {
        attachment: attachment.clone(),
        invocation: InvocationId::generate(),
        message: Message {
            id: MessageId::generate(),
            content: Content::new(vec![ContentPart::Text("late".into())]).unwrap(),
        },
    };
    assert!(run(client.send(request(Request::Submit(submit)))).is_err());
    let mut terminal = event(1);
    terminal.message = Event::Execution(ExecutionObservationPayload {
        execution_id: ExecutionId::generate(),
        observation: ExecutionObservation::Lifecycle(ExecutionLifecycle::Settled {
            outcome: ExecutionOutcome::Cancelled,
        }),
    });
    script.push(terminal.into());
    let late = run(client.receive()).unwrap().unwrap();
    assert_eq!(late.delivery, Delivery::Deliver { sequence: 1 });
    client.confirm_processed(&late).unwrap();
    assert!(run(client.acknowledge_confirmed(9)).unwrap().is_some());
    assert!(
        matches!(script.last(),Frame::Control(Envelope{message:Control::Ack(ack),..}) if ack.attachment==attachment && ack.position.sequence.get()==1)
    );
    let detach = run(client.send(request(Request::Detach(DetachRequest {
        attachment: attachment.clone(),
    }))))
    .unwrap();
    script.answer(detach, Response::Detached(attachment));
    run(client.receive()).unwrap();
    assert!(client.attachment().is_none());
}
