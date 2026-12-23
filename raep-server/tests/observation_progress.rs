#![cfg(test)]
//! A slow, cancellation-safe read must complete even when no new host
//! checkpoint was available before the next ownership renewal.
use raep_memory::MemoryJournal;
use raep_ports::*;
use raep_reference::*;
use raep_server::{OperationRegistry, ProtocolServer, RuntimeBinding, ServerConfig};
use std::{
    num::NonZeroUsize,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::sync::Notify;

#[path = "acceptance/host.rs"]
mod host;
use host::Host;

#[derive(Default)]
struct SlowRead(AtomicUsize);

impl ExecutionObservationPort<ReferenceDomain> for SlowRead {
    fn next<'a>(
        &'a self,
        id: &'a ExecutionId,
        after: Option<&'a ObservationCursor>,
    ) -> RuntimeFuture<'a, Option<(ObservationCursor, Event)>> {
        Box::pin(async move {
            assert!(after.is_none());
            // Returning None does not mean settlement; the next call takes
            // longer than two complete lease periods to finish.
            match self.0.fetch_add(1, Ordering::SeqCst) {
                0 => return Ok(None),
                1 => {
                    return Err(RuntimeError::Failed {
                        message: "transient host read".into(),
                        retryable: true,
                    })
                }
                2 => tokio::time::sleep(Duration::from_millis(650)).await,
                _ => {
                    return Err(RuntimeError::Failed {
                        message: "the same host read was restarted".into(),
                        retryable: false,
                    })
                }
            }
            Ok(Some((
                ObservationCursor::new("host-finished".into())?,
                Event::Execution(ExecutionObservationPayload {
                    execution_id: id.clone(),
                    observation: ExecutionObservation::Lifecycle(ExecutionLifecycle::Settled {
                        outcome: ExecutionOutcome::Completed { stop_reason: None },
                    }),
                }),
            )))
        })
    }
}

fn exercise(journal: Option<Arc<MemoryJournal<ReferenceDomain>>>) {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
        .block_on(async {
            tokio::time::timeout(Duration::from_secs(5), deliver(journal))
                .await
                .expect("host read never completed");
        });
}

fn server(
    host: &Arc<Host>,
    read: &Arc<impl ExecutionObservationPort<ReferenceDomain> + 'static>,
) -> ProtocolServer<ReferenceDomain> {
    let binding = RuntimeBinding::new(
        host.clone(),
        host.clone(),
        host.clone(),
        read.clone(),
        host.clone(),
        host.clone(),
        OperationRegistry::<ReferenceDomain>::new(1, 4096, 4096),
    );
    let mut config = ServerConfig::default();
    config.admission.observation_tasks = NonZeroUsize::MIN;
    config.admission.ownership_lease = Duration::from_millis(300);
    ProtocolServer::with_runtime(config, binding).unwrap()
}

async fn deliver(journal: Option<Arc<MemoryJournal<ReferenceDomain>>>) {
    let host = Arc::new(Host::default());
    let read = Arc::new(SlowRead::default());
    let mut server = server(&host, &read);
    if let Some(store) = &journal {
        server = server.with_durable_journal(store.clone());
    }
    let auth = Authentication {
        principal: Principal {
            subject: SubjectId::generate(),
            tenant: None,
        },
        expires_at_millis: None,
    };
    let offer = Negotiate {
        client: ClientId::generate(),
        capabilities: vec![],
    };
    let (connection, _) = server.negotiate(auth, offer, 0).unwrap();
    let send = |request| {
        server.dispatch(
            &connection,
            Envelope::new(FrameId::generate(), 0, (), request),
            host.as_ref(),
            1,
        )
    };
    let attach = send(Request::Attach(AttachRequest {
        target: SessionTarget::Existing(SessionId::new("slow").unwrap()),
        invocation: InvocationId::generate(),
        access: AttachAccess::AcquireController,
        after: None,
    }))
    .await;
    let Response::Attached(binding) = attach.message else {
        panic!("attach: {attach:?}")
    };
    let submit = send(Request::Submit(SubmitRequest {
        attachment: binding.attachment.clone(),
        invocation: InvocationId::generate(),
        message: Message {
            id: MessageId::generate(),
            content: Content::new(vec![ContentPart::Text("wait".into())]).unwrap(),
        },
    }))
    .await;
    let Response::Accepted(accepted) = submit.message else {
        panic!("submit: {submit:?}")
    };
    let events = server
        .next_events(&connection, &binding.attachment, host.as_ref(), 1)
        .await
        .unwrap();
    let [event] = events.as_slice() else {
        panic!("missing terminal")
    };
    assert_eq!(event.message.execution(), Some(&accepted.execution));
    assert!(event.message.is_terminal());
    assert_eq!(read.0.load(Ordering::SeqCst), 3);
    if let Some(store) = journal {
        let persisted = store.entries(binding.session.as_str());
        let [entry] = persisted.as_slice() else {
            panic!("expected one durable terminal")
        };
        assert_eq!(entry.envelope, *event);
        assert_eq!(entry.cursor.as_ref().unwrap().as_str(), "host-finished");
    }
}

#[test]
fn volatile_observation_is_not_timed_out_by_a_storage_setting() {
    exercise(None);
}

#[test]
fn slow_observation_survives_fence_renewals_without_restarting() {
    exercise(Some(Arc::new(
        MemoryJournal::<ReferenceDomain>::with_capacity(NonZeroUsize::new(8).unwrap()),
    )));
}

#[derive(Default)]
struct Gate(Notify);

impl ExecutionObservationPort<ReferenceDomain> for Gate {
    fn next<'a>(
        &'a self,
        id: &'a ExecutionId,
        after: Option<&'a ObservationCursor>,
    ) -> RuntimeFuture<'a, Option<(ObservationCursor, Event)>> {
        Box::pin(async move {
            assert!(after.is_none());
            self.0.notified().await;
            Ok(Some((
                ObservationCursor::new("done".into())?,
                Event::Execution(ExecutionObservationPayload {
                    execution_id: id.clone(),
                    observation: ExecutionObservation::Lifecycle(ExecutionLifecycle::Settled {
                        outcome: ExecutionOutcome::Completed { stop_reason: None },
                    }),
                }),
            )))
        })
    }
}

#[test]
fn one_observer_globally_gates_new_effects_not_replay_and_releases_after_terminal() {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
        .block_on(async {
            for durable in [false, true] {
                tokio::time::timeout(Duration::from_secs(5), check_capacity(durable))
                    .await
                    .unwrap();
            }
        });
}

async fn check_capacity(durable: bool) {
    let host = Arc::new(Host::default());
    let gate = Arc::new(Gate::default());
    let mut server = server(&host, &gate);
    if durable {
        server = server.with_durable_journal(Arc::new(
            MemoryJournal::<ReferenceDomain>::with_capacity(NonZeroUsize::new(8).unwrap()),
        ));
    }
    let auth = Authentication {
        principal: Principal {
            subject: SubjectId::generate(),
            tenant: None,
        },
        expires_at_millis: None,
    };
    let offer = Negotiate {
        client: ClientId::generate(),
        capabilities: vec![],
    };
    let (connection, _) = server.negotiate(auth, offer, 0).unwrap();
    let send = |request| {
        server.dispatch(
            &connection,
            Envelope::new(FrameId::generate(), 0, (), request),
            host.as_ref(),
            1,
        )
    };
    let attach = || {
        send(Request::Attach(AttachRequest {
            target: SessionTarget::Existing(SessionId::generate()),
            invocation: InvocationId::generate(),
            access: AttachAccess::AcquireController,
            after: None,
        }))
    };
    let Response::Attached(a) = attach().await.message else {
        panic!("attach A")
    };
    let Response::Attached(b) = attach().await.message else {
        panic!("attach B")
    };
    let submit = |binding: &Attachment| {
        Request::Submit(SubmitRequest {
            attachment: binding.attachment.clone(),
            invocation: InvocationId::generate(),
            message: Message {
                id: MessageId::generate(),
                content: Content::new(vec![ContentPart::Text("wait".into())]).unwrap(),
            },
        })
    };
    let first = submit(&a);
    let second = submit(&b);
    let receipt = send(first.clone()).await.message;
    assert!(matches!(receipt, Response::Accepted(_)));
    assert_eq!(send(first).await.message, receipt);
    assert!(matches!(
        send(second.clone()).await.message,
        Response::Rejected(ProtocolError {
            code: ErrorCode::Standard(StandardErrorCode::ResourceExhausted),
            ..
        })
    ));
    assert_eq!(host.calls.load(Ordering::SeqCst), 1);
    let finish = |binding| {
        let gate = &gate;
        let server = &server;
        let connection = &connection;
        let host = &host;
        async move {
            gate.0.notify_one();
            let events = server
                .next_events(connection, binding, host.as_ref(), 1)
                .await
                .unwrap();
            assert!(matches!(events.as_slice(), [event] if event.message.is_terminal()));
        }
    };
    finish(&a.attachment).await;
    assert!(matches!(send(second).await.message, Response::Accepted(_)));
    finish(&b.attachment).await;
    assert_eq!(host.calls.load(Ordering::SeqCst), 2);
}
