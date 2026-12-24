use super::*;
use raep_ports::{InvocationContext, OperationHandler, OperationSpec, RuntimeError, RuntimeFuture};
use raep_server::OperationRegistry;

#[tokio::test]
async fn wire_order_selects_the_winner_when_authorization_stalls() {
    let gate = Gate::new(StandardScope::Interact);
    let host = ReferenceRuntime::new();
    let (addr, _tasks) = serve(app(host.binding(), gate.clone(), Policy::default())).await;
    let mut socket = connect(addr).await;
    let binding = attach(&mut socket, create()).await;
    let first = submit(&binding, "first");
    let mut second = submit(&binding, "second");
    second.invocation = first.invocation.clone();
    let a = request(Request::Submit(first.clone()));
    let b = request(Request::Submit(second));
    let (first_id, second_id) = (a.id().clone(), b.id().clone());
    gate.armed.store(true, Ordering::SeqCst);
    send(&mut socket, a).await;
    gate.blocked().await;
    send(&mut socket, b).await;
    assert!(timeout(Duration::from_millis(100), socket.next())
        .await
        .is_err());
    assert_eq!(host.execution_count(), 0);
    gate.release.add_permits(1);
    let mut accepted = false;
    let mut conflict = false;
    while !accepted || !conflict {
        if let Frame::Response(reply) = next(&mut socket).await {
            match reply.message {
                Response::Accepted(receipt) => {
                    assert_eq!(reply.header.metadata.request, first_id);
                    assert_eq!(
                        host.submitted(&receipt.execution),
                        Some(first.message.clone())
                    );
                    accepted = true;
                }
                Response::Rejected(error) => {
                    assert_eq!(reply.header.metadata.request, second_id);
                    assert_eq!(error.code, ErrorCode::Standard(StandardErrorCode::Conflict));
                    conflict = true;
                }
                other => panic!("unexpected reply {other:?}"),
            }
        }
    }
    assert_eq!(host.execution_count(), 1);
}

#[derive(Clone)]
struct Slow {
    entered: Arc<Semaphore>,
    release: Arc<Semaphore>,
    contract: OperationContractId,
}
impl OperationSpec<ReferenceDomain> for Slow {
    type Input = String;
    type Output = String;
    fn descriptor(&self) -> OperationDescriptor {
        OperationDescriptor {
            id: self.contract.clone(),
            scope: Scope::Extension(self.contract.name.clone()),
            title: "Delayed echo".into(),
            description: None,
            input_schema: serde_json::Value::Null,
            output_schema: serde_json::Value::Null,
            resources: vec![ResourceKind::Session],
            requires: CapabilitySet::new(),
            side_effect: SideEffect::ReadOnly,
            mode: InvocationMode::Immediate,
            idempotency: Idempotency::Natural,
        }
    }
}
impl OperationHandler<ReferenceDomain> for Slow {
    fn invoke<'a>(
        &'a self,
        _: &'a InvocationContext<ReferenceResource>,
        _: &'a ResourceRef,
        input: String,
    ) -> RuntimeFuture<'a, InvocationOutcome<String>> {
        Box::pin(async move {
            self.entered.add_permits(1);
            self.release
                .acquire()
                .await
                .map_err(|_| RuntimeError::Unsupported)?
                .forget();
            Ok(InvocationOutcome::Returned(input))
        })
    }
}

#[tokio::test]
async fn cancellation_and_disconnect_do_not_wait_for_a_slow_runtime_operation() {
    let host = ReferenceRuntime::interactive();
    host.advance_to(now());
    let slow = Slow {
        entered: Arc::new(Semaphore::new(0)),
        release: Arc::new(Semaphore::new(0)),
        contract: OperationContractId {
            name: ExtensionName::new("demo.delayed").unwrap(),
            version: ContractVersion::new("1").unwrap(),
        },
    };
    let mut registry = OperationRegistry::<ReferenceDomain>::new(1, 16384, 65536);
    registry.register(slow.clone()).unwrap();
    let (addr, _tasks) = serve(app(
        host.bind_operations(registry),
        auth::AllowAlice,
        Policy::default(),
    ))
    .await;
    let mut socket = connect(addr).await;
    let binding = attach(&mut socket, create()).await;
    send(
        &mut socket,
        request(Request::Submit(submit(&binding, "interactive"))),
    )
    .await;
    let execution = loop {
        if let Frame::Response(reply) = next(&mut socket).await {
            let Response::Accepted(result) = reply.message else {
                panic!("submit failed")
            };
            break result.execution;
        }
    };
    let invoke = Request::Invoke(InvokeRequest {
        attachment: binding.attachment.clone(),
        invocation: InvocationId::generate(),
        contract: slow.contract.clone(),
        resource: ResourceRef::Session(binding.session),
        input: serde_json::json!("echo"),
    });
    send(&mut socket, request(invoke)).await;
    timeout(Duration::from_secs(5), slow.entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let cancel = Request::Cancel(CancelRequest {
        attachment: binding.attachment,
        invocation: InvocationId::generate(),
        execution: execution.clone(),
    });
    send(&mut socket, request(cancel)).await;
    let mut requested = false;
    let mut settled = false;
    while !requested || !settled {
        match next(&mut socket).await {
            Frame::Response(reply) => {
                assert_eq!(
                    reply.message,
                    Response::CancellationRequested(execution.clone())
                );
                requested = true;
            }
            Frame::Event(e) => {
                if e.message.is_terminal() {
                    assert_eq!(e.message.execution(), Some(&execution));
                    settled = true;
                }
            }
            other => panic!("unexpected {other:?}"),
        }
    }
    socket.close(None).await.unwrap();
    let end = timeout(Duration::from_secs(3), socket.next())
        .await
        .unwrap();
    assert!(matches!(&end, Some(Ok(Ws::Close(_)))), "{end:?}");
    slow.release.add_permits(1);
}
