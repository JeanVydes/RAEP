//! Exercise cancellation at Poll::Pending, not by dropping an unpolled future.
use super::recovery::cancel_poll;
use super::*;

#[test]
fn pending_read_can_yield_to_a_command_without_losing_a_frame_or_correlation() {
    let (mut client, script) = connected(3);
    let binding = client.attachment().unwrap().clone();
    let connection = client.handshake().welcome.connection.clone();
    let earlier = run(client.send(discover())).unwrap();
    script.push(event(1).into());
    let first = run(client.receive_selectable()).unwrap().unwrap();
    script.push(event(2).into());
    for _ in 0..3 {
        *script.fault.lock().unwrap() = Some(Fault::ReadWait);
        cancel_poll(client.receive_selectable());
        assert_eq!(client.pending(), 1);
        assert_eq!(client.attachment(), Some(&binding));
        assert_eq!(client.handshake().welcome.connection, connection);
        assert!(client.cursor().is_none());
        assert!(client.take_unresolved_requests().is_empty());
    }
    client.confirm_processed(&first).unwrap();
    let execution = ExecutionId::generate();
    let command = run(client.send(request(Request::Cancel(CancelRequest {
        attachment: binding.attachment.clone(),
        invocation: InvocationId::generate(),
        execution: execution.clone(),
    }))))
    .unwrap();
    assert_eq!(client.pending(), 2);
    script.answer(command.clone(), Response::CancellationRequested(execution));
    script.answer(
        earlier.clone(),
        Response::Discovery(DiscoveryResult {
            agents: vec![],
            operations: vec![],
        }),
    );
    let second = run(client.receive_selectable()).unwrap().unwrap();
    assert_eq!(second.delivery, Delivery::Deliver { sequence: 2 });
    assert_eq!(client.cursor().unwrap().sequence.get(), 1);
    assert_eq!(client.pending(), 2);
    for id in [command, earlier] {
        let response = run(client.receive_selectable()).unwrap().unwrap();
        assert!(matches!(response.correlation,Correlated::Answer{request,..} if request==id));
    }
    assert_eq!(client.pending(), 0);
    client.confirm_processed(&second).unwrap();
    assert!(run(client.acknowledge_confirmed(3)).unwrap().is_some());
    assert!(
        matches!(script.last(),Frame::Control(Envelope{message:Control::Ack(ack),..}) if ack.attachment==binding.attachment && ack.position.sequence.get()==2)
    );
    assert_eq!(
        script
            .outbound
            .lock()
            .unwrap()
            .iter()
            .filter(|frame| matches!(
                frame,
                Frame::Request(Envelope {
                    message: Request::Cancel(_),
                    ..
                })
            ))
            .count(),
        1
    );
}

#[test]
fn selectable_read_preserves_backpressure_before_touching_the_carrier() {
    let (mut client, script) = connected(1);
    script.push(event(1).into());
    script.push(event(2).into());
    let first = run(client.receive_selectable()).unwrap().unwrap();
    assert!(matches!(
        run(client.receive_selectable()),
        Err(NextError::Client(ClientError::ConfirmationBackpressure))
    ));
    client.confirm_processed(&first).unwrap();
    assert_eq!(
        run(client.receive()).unwrap().unwrap().delivery,
        Delivery::Deliver { sequence: 2 }
    );
}

#[test]
fn selectable_does_not_relax_eof_read_fault_protocol_or_ordinary_cancellation() {
    for case in ["eof", "error", "invalid", "ordinary"] {
        let (mut client, script) = connected(2);
        let id = run(client.send(discover())).unwrap();
        match case {
            "eof" => assert!(run(client.receive_selectable()).unwrap().is_none()),
            "error" => {
                *script.fault.lock().unwrap() = Some(Fault::ReadError);
                assert!(matches!(
                    run(client.receive_selectable()),
                    Err(NextError::Carrier(_))
                ));
            }
            "invalid" => {
                script.push(discover().into());
                assert!(matches!(
                    run(client.receive_selectable()),
                    Err(NextError::Client(ClientError::Protocol))
                ));
            }
            _ => {
                *script.fault.lock().unwrap() = Some(Fault::ReadWait);
                cancel_poll(client.receive());
            }
        }
        assert!(matches!(
            run(client.send(discover())),
            Err(SendError::Client(ClientError::NotConnected))
        ));
        assert!(matches!(client.take_unresolved_requests().as_slice(),[only] if only.id()==&id));
    }
}
