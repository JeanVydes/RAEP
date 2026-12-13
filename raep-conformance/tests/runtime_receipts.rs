//! Exercise authorization, admission and receipt reconciliation at the actual
//! dispatcher boundary. No direct calls to runtime ports or the registry invoker.
use raep_conformance::reference_runtime::ReferenceRuntime;
use raep_memory::MemoryAuthorizer;
use raep_ports::{
    Authentication, InvocationContext, OperationHandler, OperationSpec, RuntimeError,
    RuntimeFuture, ScopeCheck,
};
use raep_server::{operations::OperationRegistry, ConnectionContext, ProtocolServer, ServerConfig};
use raep_types::*;
use serde_json::{json, Value};
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

fn now() -> i64 {
    i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}
struct Peer {
    server: ProtocolServer,
    connection: ConnectionContext,
    grants: MemoryAuthorizer,
}
impl Peer {
    async fn send(&self, request: Request) -> Response {
        let id = FrameId::generate();
        let frame = Envelope::new(id.clone(), now(), (), request);
        let response = self
            .server
            .dispatch(&self.connection, frame, &self.grants, now())
            .await;
        assert_eq!(response.header.metadata.request, id);
        response.message
    }
    fn grant(&mut self, scope: StandardScope, resource: ResourceRef) {
        self.grants.grant(
            self.connection.principal().clone(),
            ScopeCheck {
                scope: Scope::Standard(scope),
                resource,
                operation: None,
            },
        );
    }
    async fn attach(host: &ReferenceRuntime, registry: OperationRegistry) -> (Self, Attachment) {
        let mut config = ServerConfig::default();
        config.admission.observation_tasks = std::num::NonZeroUsize::MIN;
        config.admission.effect_tasks = std::num::NonZeroUsize::MIN;
        let server = ProtocolServer::with_runtime(config, host.bind_operations(registry)).unwrap();
        let principal = Principal {
            subject: SubjectId::new("alice").unwrap(),
            tenant: None,
        };
        let (connection, _) = server
            .negotiate(
                Authentication {
                    principal,
                    expires_at_millis: None,
                },
                Negotiate {
                    client: ClientId::generate(),
                    capabilities: vec![],
                },
                now(),
            )
            .unwrap();
        let mut peer = Self {
            server,
            connection,
            grants: MemoryAuthorizer::default(),
        };
        let agent = AgentId::new("demo").unwrap();
        peer.grant(StandardScope::Control, ResourceRef::Agent(agent.clone()));
        let response = peer
            .send(Request::Attach(AttachRequest {
                target: SessionTarget::Create(agent),
                access: AttachAccess::AcquireController,
                after: None,
                invocation: InvocationId::generate(),
            }))
            .await;
        let Response::Attached(binding) = response else {
            panic!("attachment rejected: {response:?}")
        };
        (peer, binding)
    }
}

// A deliberately non-idempotent host. One request rejects with no effect;
// a second returns a contradictory output after the effect. Neither duplicates.
struct Probe(Arc<AtomicUsize>);
impl OperationSpec for Probe {
    type Input = Value;
    type Output = Value;
    fn descriptor(&self) -> OperationDescriptor {
        let name = ExtensionName::new("demo.receipt").unwrap();
        OperationDescriptor {
            id: OperationContractId {
                name: name.clone(),
                version: ContractVersion::new("1").unwrap(),
            },
            scope: Scope::Extension(name),
            title: "Receipt probe".into(),
            description: None,
            input_schema: json!({"type":"boolean"}),
            output_schema: json!({"type":"integer"}),
            resources: vec![ResourceKind::Session],
            requires: CapabilitySet::new(),
            side_effect: SideEffect::External,
            mode: InvocationMode::Immediate,
            idempotency: Idempotency::None,
        }
    }
}
impl OperationHandler for Probe {
    fn invoke<'a>(
        &'a self,
        _: &'a InvocationContext,
        _: &'a ResourceRef,
        input: Value,
    ) -> RuntimeFuture<'a, InvocationOutcome<Value>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            if input == json!(false) {
                return Err(RuntimeError::Conflict {
                    reason: "precondition failed".into(),
                });
            }
            Ok(InvocationOutcome::Returned(json!("not an integer")))
        })
    }
}
fn rejected(response: Response, expected: StandardErrorCode) {
    let Response::Rejected(error) = response else {
        panic!("no rejection: {response:?}")
    };
    assert_eq!(error.code, ErrorCode::Standard(expected));
}

#[tokio::test]
async fn authorization_precedes_effects_and_failed_or_indeterminate_receipts_never_redispatch() {
    let count = Arc::new(AtomicUsize::new(0));
    let probe = Probe(count.clone());
    let contract = probe.descriptor();
    let mut registry = OperationRegistry::new(1, 4096, 1024);
    registry.register_dynamic(probe).unwrap();
    let (mut peer, binding) = Peer::attach(&ReferenceRuntime::new(), registry).await;
    let address = ResourceRef::Session(binding.session);
    let invoke = |input: Value| {
        Request::Invoke(InvokeRequest {
            attachment: binding.attachment.clone(),
            contract: contract.id.clone(),
            resource: address.clone(),
            invocation: InvocationId::generate(),
            input,
        })
    };
    let denied = invoke(json!(false));
    rejected(
        peer.send(denied.clone()).await,
        StandardErrorCode::Forbidden,
    );
    assert_eq!(count.load(Ordering::SeqCst), 0);
    peer.grants.grant(
        peer.connection.principal().clone(),
        ScopeCheck {
            scope: contract.scope,
            resource: address.clone(),
            operation: Some(contract.id.clone()),
        },
    );
    rejected(
        peer.send(invoke(json!(123))).await,
        StandardErrorCode::MalformedRequest,
    );
    assert_eq!(count.load(Ordering::SeqCst), 0);
    for _ in 0..2 {
        rejected(peer.send(denied.clone()).await, StandardErrorCode::Conflict);
    }
    assert_eq!(count.load(Ordering::SeqCst), 1);
    let uncertain = invoke(json!(true));
    for _ in 0..2 {
        rejected(
            peer.send(uncertain.clone()).await,
            StandardErrorCode::Indeterminate,
        );
    }
    assert_eq!(count.load(Ordering::SeqCst), 2);
    peer.grants = MemoryAuthorizer::default();
    rejected(peer.send(denied).await, StandardErrorCode::Forbidden);
    assert_eq!(count.load(Ordering::SeqCst), 2);
}

async fn until<T>(
    peer: &Peer,
    binding: &Attachment,
    execution: &ExecutionId,
    select: impl Fn(Event) -> Option<T>,
) -> T {
    let wait = async {
        loop {
            let page = peer
                .server
                .next_events(&peer.connection, &binding.attachment, &peer.grants, 1)
                .await
                .unwrap();
            let [item] = page.as_slice() else {
                panic!("expected one observation")
            };
            assert_eq!(item.message.execution(), Some(execution));
            peer.server
                .record_emitted(
                    &peer.connection,
                    &binding.attachment,
                    &item.header.metadata.position,
                )
                .unwrap();
            if let Some(value) = select(item.message.clone()) {
                return value;
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(5), wait)
        .await
        .expect("controller did not progress")
}

async fn waiting() -> (Peer, Attachment, ExecutionId, InteractionId) {
    let host = ReferenceRuntime::interactive();
    host.advance_to(now());
    let (mut peer, binding) = Peer::attach(&host, OperationRegistry::new(1, 4096, 1024)).await;
    for scope in [StandardScope::Interact, StandardScope::Observe] {
        peer.grant(scope, ResourceRef::Session(binding.session.clone()));
    }
    let submit = Request::Submit(SubmitRequest {
        attachment: binding.attachment.clone(),
        invocation: InvocationId::generate(),
        message: Message {
            id: MessageId::generate(),
            content: Content::new(vec![ContentPart::Text("hello".into())]).unwrap(),
        },
    });
    let accepted = peer.send(submit.clone()).await;
    assert_eq!(peer.send(submit).await, accepted);
    assert_eq!(host.execution_count(), 1);
    let Response::Accepted(ExecutionAccepted { execution }) = accepted else {
        panic!("submission rejected: {accepted:?}")
    };

    let interaction = until(&peer, &binding, &execution, |event| match event {
        Event::Interaction(Observed {
            value: InteractionEvent::Opened(opened),
            ..
        }) => Some(opened.id),
        _ => None,
    })
    .await;
    (peer, binding, execution, interaction)
}

async fn terminal(peer: &Peer, binding: &Attachment, execution: &ExecutionId) -> ExecutionOutcome {
    until(peer, binding, execution, |event| match event {
        Event::Execution(ExecutionObservationPayload {
            observation: ExecutionObservation::Lifecycle(ExecutionLifecycle::Settled { outcome }),
            ..
        }) => Some(outcome),
        _ => None,
    })
    .await
}

#[tokio::test]
async fn cancel_receipt_replays_after_terminal_observation_is_published() {
    let (mut peer, binding, execution, _) = waiting().await;
    peer.grant(
        StandardScope::Control,
        ResourceRef::Execution(execution.clone()),
    );
    let cancel = Request::Cancel(CancelRequest {
        attachment: binding.attachment.clone(),
        invocation: InvocationId::generate(),
        execution: execution.clone(),
    });
    let receipt = peer.send(cancel.clone()).await;
    assert_eq!(receipt, Response::CancellationRequested(execution.clone()));
    assert_eq!(
        terminal(&peer, &binding, &execution).await,
        ExecutionOutcome::Cancelled
    );
    assert_eq!(peer.send(cancel).await, receipt);
}

#[tokio::test]
async fn pending_observer_does_not_starve_interaction_in_single_slot_configuration() {
    let (peer, binding, execution, interaction) = waiting().await;
    let respond = Request::RespondInteraction(InteractionResponse {
        attachment: binding.attachment.clone(),
        invocation: InvocationId::generate(),
        interaction: interaction.clone(),
        answer: InteractionAnswer::Approval(ApprovalDecision::Approve),
    });
    let receipt = peer.send(respond.clone()).await;
    assert_eq!(receipt, Response::InteractionReceived(interaction));
    assert!(matches!(
        terminal(&peer, &binding, &execution).await,
        ExecutionOutcome::Completed { .. }
    ));
    assert_eq!(peer.send(respond).await, receipt);
}
