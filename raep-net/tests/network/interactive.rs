//! No sleeps or scheduler assumptions: a separate producer cannot release
//! each user command until the client has actually polled the quiet stream.
use super::*;
use raep_ports::ControllerLease;
#[path = "interactive/controller.rs"]
mod controller;
use raep_client::{Correlated, Processed};
use raep_ports::{ExecutionControl, InteractionAccess, InvocationContext, RuntimeFuture};
use raep_server::{operations::OperationRegistry, runtime::RuntimeBinding};
use std::{
    future::{poll_fn, Future},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::sync::oneshot;

#[derive(Default)]
struct Calls {
    host: ReferenceRuntime,
    submits: AtomicUsize,
    cancels: AtomicUsize,
    answers: AtomicUsize,
    response: std::sync::OnceLock<ControllerLease>,
}
impl ExecutionControl<ReferenceDomain> for Calls {
    fn submit<'a>(
        &'a self,
        ctx: &'a InvocationContext<ReferenceResource>,
        session: &'a SessionId,
        message: Message,
    ) -> RuntimeFuture<'a, ExecutionId> {
        self.submits.fetch_add(1, Ordering::SeqCst);
        self.host.submit(ctx, session, message)
    }
    fn cancel<'a>(
        &'a self,
        ctx: &'a InvocationContext<ReferenceResource>,
        execution: &'a ExecutionId,
    ) -> RuntimeFuture<'a, ()> {
        self.cancels.fetch_add(1, Ordering::SeqCst);
        self.host.cancel(ctx, execution)
    }
}
type Connection = Client<ReferenceDomain, NetworkCarrier<ReferenceDomain>>;

async fn during_silence(client: &mut Connection, command: Request) -> FrameId {
    let cursor = client.cursor().unwrap();
    let (signal, pending) = oneshot::channel();
    let (ui, input) = oneshot::channel();
    let producer = tokio::spawn(async move {
        pending.await.unwrap();
        ui.send(command).unwrap();
    });
    let command = {
        let mut read = std::pin::pin!(client.receive_selectable());
        let mut signal = Some(signal);
        tokio::select! {
            result = poll_fn(|cx| {
                let state = read.as_mut().poll(cx);
                if state.is_pending() {
                    if let Some(tx) = signal.take() {
                        tx.send(()).unwrap();
                    }
                }
                state
            }) => panic!("host must remain quiet until commanded: {result:?}"),
            input = input => input.unwrap(),
        }
    };
    producer.await.unwrap();
    assert_eq!(client.cursor(), Some(cursor.clone()));
    assert!(!client.delivery_interrupted());
    assert_eq!(client.acknowledge_confirmed(0).await.unwrap(), None);
    let id = client.send(frame(command)).await.unwrap();
    assert_eq!(client.cursor(), Some(cursor));
    id
}

// This is an oracle for a deterministic, public host trace, not a delivery tracker.
async fn trace(
    client: &mut Connection,
    request: FrameId,
    expected: usize,
) -> (Response, Vec<Event>) {
    let start = client.cursor().map_or(0, |p| p.sequence.get());
    let mut reply = None;
    let mut events = Vec::new();
    while reply.is_none() || events.len() < expected {
        let item: Processed<ReferenceDomain> = client.receive_selectable().await.unwrap().unwrap();
        match &item.frame {
            Frame::Response(r) => {
                assert_eq!(r.header.metadata.request, request);
                assert_eq!(
                    item.correlation,
                    Correlated::Answer {
                        request: request.clone(),
                        answer: r.header.id.clone()
                    }
                );
                assert!(reply.replace(r.message.clone()).is_none());
            }
            Frame::Event(event) => {
                events.push(event.message.clone());
                let sequence = start
                    .checked_add(u64::try_from(events.len()).unwrap())
                    .unwrap();
                assert_eq!(item.delivery, Delivery::Deliver { sequence });
                client.confirm_processed(&item).unwrap();
                let position = client.cursor().unwrap();
                assert_eq!(position.sequence.get(), sequence);
                assert_eq!(position.stream, client.attachment().unwrap().stream);
            }
            _ => panic!("unexpected control"),
        }
    }
    assert_eq!(events.len(), expected);
    assert_eq!(client.pending(), 0);
    assert!(client.acknowledge_confirmed(0).await.unwrap().is_some());
    (reply.unwrap(), events)
}

async fn round(client: &mut Connection, approve: bool) {
    let binding = client.attachment().unwrap().clone();
    let id = client
        .send(frame(Request::Submit(SubmitRequest {
            attachment: binding.attachment.clone(),
            invocation: InvocationId::generate(),
            message: Message {
                id: MessageId::generate(),
                content: Content::new(vec![ContentPart::Text("lookup".into())]).unwrap(),
            },
        })))
        .await
        .unwrap();
    let (Response::Accepted(receipt), prefix) = trace(client, id, 6).await else {
        panic!("not admitted")
    };
    let execution = receipt.execution;
    assert!(prefix.iter().all(|e| e.execution() == Some(&execution)));
    let [_, Event::Execution(ExecutionObservationPayload {
        observation: ExecutionObservation::Lifecycle(ExecutionLifecycle::Active),
        ..
    }), _, _, _, Event::Interaction(Observed {
        value:
            InteractionEvent::Opened(InteractionOpened {
                id: interaction,
                request: InteractionRequest::Approval(_),
                ..
            }),
        ..
    })] = prefix.as_slice()
    else {
        panic!("not waiting for user input")
    };

    let invocation = InvocationId::generate();
    let attachment = binding.attachment.clone();
    let (command, receipt, count) = if approve {
        (
            Request::RespondInteraction(InteractionResponse {
                attachment,
                invocation,
                interaction: interaction.clone(),
                answer: InteractionAnswer::Approval(ApprovalDecision::Approve),
            }),
            Response::InteractionReceived(interaction.clone()),
            6,
        )
    } else {
        (
            Request::Cancel(CancelRequest {
                attachment,
                invocation,
                execution: execution.clone(),
            }),
            Response::CancellationRequested(execution.clone()),
            3,
        )
    };
    let id = during_silence(client, command).await;
    let (answer, suffix) = trace(client, id, count).await;
    assert_eq!(answer, receipt);
    assert!(suffix.iter().all(|e| e.execution() == Some(&execution)));
    let expected = if approve {
        InteractionEvent::Resolved(interaction.clone())
    } else {
        InteractionEvent::Cancelled(interaction.clone())
    };
    assert_eq!(
        suffix
            .iter()
            .filter(|e| matches!(e, Event::Interaction(i) if i.value == expected))
            .count(),
        1
    );
    let Some(Event::Execution(ExecutionObservationPayload {
        observation: ExecutionObservation::Lifecycle(ExecutionLifecycle::Settled { outcome }),
        ..
    })) = suffix.last()
    else {
        panic!("no terminal observation")
    };
    assert_eq!(
        outcome,
        &if approve {
            ExecutionOutcome::Completed { stop_reason: None }
        } else {
            ExecutionOutcome::Cancelled
        }
    );
    assert_eq!(client.attachment(), Some(&binding));
}

async fn interactive(ws: bool) {
    let host = Arc::new(ReferenceRuntime::interactive());
    host.advance_to(
        i64::try_from(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_millis(),
        )
        .unwrap(),
    );
    let calls = Arc::new(Calls {
        host: (*host).clone(),
        ..Default::default()
    });
    let binding = RuntimeBinding::new(
        host.clone(),
        host.clone(),
        calls.clone(),
        host.clone(),
        calls.clone(),
        host.clone(),
        OperationRegistry::<ReferenceDomain>::new(8, 16384, 65536),
    );
    let server = ProtocolServer::with_runtime(ServerConfig::default(), binding).unwrap();
    let app = raep_http::router(raep_http::shared_state(server, AllowAll, Token, 4).unwrap());
    let (origin, _tasks) = serve(app).await;
    let ep = Endpoint::new(&origin, "alice").unwrap();
    let mut client = connect(if ws {
        ep.websocket::<ReferenceDomain>().await.unwrap()
    } else {
        ep.http_sse::<ReferenceDomain>().await.unwrap()
    })
    .await;
    let connection = client.handshake().welcome.connection.clone();
    round(&mut client, false).await;
    round(&mut client, true).await;
    assert_eq!(client.handshake().welcome.connection, connection);
    assert_eq!(client.cursor().unwrap().sequence.get(), 21);
    assert_eq!(host.session_count(), 1);
    assert_eq!(host.execution_count(), 2);
    assert_eq!(calls.submits.load(Ordering::SeqCst), 2);
    assert_eq!(calls.cancels.load(Ordering::SeqCst), 1);
    assert_eq!(calls.answers.load(Ordering::SeqCst), 1);
    controller::after_response(&mut client, &ep, calls.response.get().unwrap(), ws).await;
    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn websocket_commands_during_pending_reads() {
    timeout(Duration::from_secs(15), interactive(true))
        .await
        .unwrap();
}

#[tokio::test]
async fn http_sse_commands_during_pending_reads() {
    timeout(Duration::from_secs(15), interactive(false))
        .await
        .unwrap();
}
