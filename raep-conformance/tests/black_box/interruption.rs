//! A stalled reader loses its own replay window, not the entire socket.
use super::*;

#[tokio::test]
async fn one_live_gap_interrupts_exactly_one_reader_without_answering_attach_twice() {
    let gate = Gate::new(StandardScope::Observe);
    let host = ReferenceRuntime::new();
    let mut config = ServerConfig::default();
    config.replay.events = std::num::NonZeroUsize::MIN;
    let server = ProtocolServer::<ReferenceDomain>::with_runtime(config, host.binding()).unwrap();
    let state = raep_http::shared_state(server, gate.clone(), Policy::default(), 1).unwrap();
    let (addr, _tasks) = serve(raep_http::router(state.clone())).await;
    let mut socket = upgrade(addr, "alice").await.unwrap();
    assert!(matches!(
        next(&mut socket).await,
        Frame::Control(Envelope {
            message: Control::Hello(_),
            ..
        })
    ));
    send(&mut socket, negotiation()).await;
    let Frame::Control(Envelope {
        message: Control::Welcome(welcome),
        ..
    }) = next(&mut socket).await
    else {
        panic!("expected welcome")
    };
    let identity = auth::Authenticator.authenticate("alice").await.unwrap();
    let context = state
        .server()
        .connection(&welcome.connection, &identity, now())
        .unwrap();
    gate.armed.store(true, Ordering::SeqCst);
    let first = attach(&mut socket, create()).await;
    gate.blocked().await;
    let input = request(Request::Submit(submit(&first, "small")));
    let input_id = input.id().clone();
    send(&mut socket, input).await;
    let Frame::Response(answer) = next(&mut socket).await else {
        panic!("missing submit reply")
    };
    assert_eq!(answer.header.metadata.request, input_id);
    assert!(matches!(answer.message, Response::Accepted(_)));
    // The reference conversation publishes exactly seven observations.
    // Wait for committed progress, not a sleep or an assumed scheduler order.
    timeout(Duration::from_secs(5), async {
        loop {
            let active = state
                .server()
                .attachment(&context, &first.attachment)
                .unwrap();
            if active.high_water == Sequence::new(7) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let after = StreamPosition {
        stream: first.stream.clone(),
        sequence: Sequence::new(6).unwrap(),
    };
    let second = attach(
        &mut socket,
        Request::Attach(AttachRequest {
            target: SessionTarget::Existing(first.session.clone()),
            access: AttachAccess::Observe,
            invocation: InvocationId::generate(),
            after: Some(after.clone()),
        }),
    )
    .await;
    gate.release.add_permits(1);
    let mut terminal = false;
    let mut interrupted = false;
    for _ in 0..2 {
        match next(&mut socket).await {
            Frame::Event(event) => {
                assert!(event.message.is_terminal());
                assert_eq!(event.header.metadata.position.sequence.get(), 7);
                terminal = true;
            }
            Frame::Control(Envelope {
                message: Control::DeliveryInterrupted(info),
                ..
            }) => {
                assert_eq!(info.attachment, first.attachment);
                assert_eq!(
                    info.error.code,
                    ErrorCode::Standard(StandardErrorCode::ReplayUnavailable)
                );
                let gap = info.error.replay_gap.unwrap();
                assert_eq!(gap.stream, first.stream);
                assert_eq!(gap.earliest, Sequence::new(7));
                assert_eq!(gap.high_water, Sequence::new(7));
                interrupted = true;
            }
            other => panic!("unexpected second response or control: {other:?}"),
        }
    }
    assert!(terminal && interrupted);
    let rewind = |id| {
        Frame::Control(Envelope::new(
            FrameId::generate(),
            now(),
            (),
            Control::Replay(Replay {
                attachment: id,
                after: Some(after.clone()),
            }),
        ))
    };
    let invalid = rewind(first.attachment.clone());
    let id = invalid.id().clone();
    send(&mut socket, invalid).await;
    let Frame::Response(rejection) = next(&mut socket).await else {
        panic!("missing rejection")
    };
    assert_eq!(rejection.header.metadata.request, id);
    assert!(matches!(
        rejection.message,
        Response::Rejected(ProtocolError {
            code: ErrorCode::Standard(StandardErrorCode::InvalidPrecondition),
            ..
        })
    ));
    send(&mut socket, rewind(second.attachment)).await;
    let Frame::Event(replayed) = next(&mut socket).await else {
        panic!("sibling reader lost")
    };
    assert_eq!(replayed.header.metadata.position.sequence.get(), 7);
    assert_eq!(host.execution_count(), 1);
}
