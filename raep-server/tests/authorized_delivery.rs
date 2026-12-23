//! Invocation responses require current authority on initial delivery and replay.
use raep_ports::{
    AgentDiscovery, Authorization, Authorizer, BoxFuture, ExecutionControl,
    ExecutionObservationPort, InteractionAccess, InvocationContext, ObservationCursor,
    OperationHandler, OperationSpec, ResourceAccess, RuntimeError, RuntimeFuture, ScopeCheck,
    SessionAccess,
};
use raep_server::{OperationRegistry, ProtocolServer, RuntimeBinding, ServerConfig};
use raep_types::{
    AgentDescriptor, AgentId, AttachAccess, AttachRequest, CapabilitySet, ClientId,
    ContractVersion, Envelope, Event, ExecutionId, ExtensionName, FrameId, Idempotency,
    InteractionAnswer, InteractionId, InvocationId, InvocationMode, InvocationOutcome,
    InvokeRequest, Message, Negotiate, OperationContractId, OperationDescriptor, Principal,
    Request, ResourceKind, ResourceRef, ResourceResult, Response, Scope, SessionId, SessionTarget,
    SideEffect, SubjectId,
};
use serde_json::{json, Value};
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc,
};
use tokio::sync::Notify;
#[path = "authorized_delivery/host.rs"]
mod host;

struct Grants {
    allowed: Arc<AtomicBool>,
    checks: AtomicUsize,
    deny_all: AtomicBool,
}

impl Authorizer for Grants {
    type Error = std::convert::Infallible;
    fn authorize<'a>(
        &'a self,
        _: &'a Principal,
        check: &'a ScopeCheck,
    ) -> BoxFuture<'a, Result<Authorization, Self::Error>> {
        Box::pin(async move {
            if check.operation.is_some() && self.checks.fetch_add(1, Ordering::SeqCst) == 1 {
                self.allowed.store(false, Ordering::SeqCst);
            }
            if check.operation.is_some()
                && (self.deny_all.load(Ordering::SeqCst) || !self.allowed.load(Ordering::SeqCst))
            {
                Ok(Authorization::Denied {
                    reason: "revoked".into(),
                })
            } else {
                Ok(Authorization::Allowed)
            }
        })
    }
}

struct Work {
    contract: OperationContractId,
    allowed: Arc<AtomicBool>,
    calls: Arc<AtomicUsize>,
    revoke_on_work: Arc<AtomicBool>,
    available: Arc<AtomicBool>,
    reads: Arc<AtomicUsize>,
}

impl OperationSpec for Work {
    type Input = Value;
    type Output = Value;
    fn descriptor(&self) -> OperationDescriptor {
        OperationDescriptor {
            id: self.contract.clone(),
            scope: Scope::Extension(self.contract.name.clone()),
            title: "Read".into(),
            description: None,
            input_schema: json!({}),
            output_schema: json!({}),
            resources: vec![ResourceKind::Session],
            requires: CapabilitySet::default(),
            side_effect: SideEffect::ReadOnly,
            mode: InvocationMode::Immediate,
            idempotency: Idempotency::RequestId,
        }
    }
}

impl OperationHandler for Work {
    fn invoke<'a>(
        &'a self,
        _: &'a InvocationContext,
        _: &'a ResourceRef,
        input: Value,
    ) -> RuntimeFuture<'a, InvocationOutcome<Value>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.revoke_on_work.load(Ordering::SeqCst) {
                self.allowed.store(false, Ordering::SeqCst);
            }
            if input == json!(true) {
                return Err(RuntimeError::Failed {
                    message: "private failure".into(),
                    retryable: false,
                });
            }
            Ok(InvocationOutcome::Returned(json!("private")))
        })
    }

    fn reconcile<'a>(
        &'a self,
        _: &'a InvocationContext,
        _: &'a ResourceRef,
        _: Value,
    ) -> RuntimeFuture<'a, InvocationOutcome<Value>> {
        Box::pin(async move {
            self.reads.fetch_add(1, Ordering::SeqCst);
            if !self.available.load(Ordering::SeqCst) {
                return Err(RuntimeError::NotFound);
            }
            Ok(InvocationOutcome::Returned(json!("private")))
        })
    }
}

#[tokio::test]
async fn revoked_invocation_and_replay_do_not_disclose_the_result() {
    let allowed = Arc::new(AtomicBool::new(true));
    let calls = Arc::new(AtomicUsize::new(0));
    let revoke_on_work = Arc::new(AtomicBool::new(true));
    let available = Arc::new(AtomicBool::new(true));
    let reads = Arc::new(AtomicUsize::new(0));
    let contract = OperationContractId {
        name: ExtensionName::new("demo.read").unwrap(),
        version: ContractVersion::new("1").unwrap(),
    };
    let grants = Grants {
        allowed: allowed.clone(),
        checks: AtomicUsize::new(0),
        deny_all: AtomicBool::new(false),
    };
    let host = Arc::new(host::Host::default());
    let mut operations = OperationRegistry::new(1, 4096, 4096);
    operations
        .register_reconciled(Work {
            contract: contract.clone(),
            allowed: allowed.clone(),
            calls: calls.clone(),
            revoke_on_work: revoke_on_work.clone(),
            available: available.clone(),
            reads: reads.clone(),
        })
        .unwrap();
    let runtime = RuntimeBinding::new(
        host.clone(),
        host.clone(),
        host.clone(),
        host.clone(),
        host.clone(),
        host.clone(),
        operations,
    );
    let server = ProtocolServer::with_runtime(ServerConfig::default(), runtime).unwrap();
    let (connection, _) = server
        .negotiate(
            raep_ports::Authentication {
                principal: Principal {
                    subject: SubjectId::generate(),
                    tenant: None,
                },
                expires_at_millis: None,
            },
            Negotiate {
                client: ClientId::generate(),
                capabilities: vec![],
            },
            0,
        )
        .unwrap();
    let dispatch = |request| {
        let connection = &connection;
        let server = &server;
        let grants = &grants;
        async move {
            server
                .dispatch(
                    connection,
                    Envelope::new(FrameId::generate(), 0, (), request),
                    grants,
                    0,
                )
                .await
                .message
        }
    };
    let Response::Attached(binding) = dispatch(Request::Attach(AttachRequest {
        target: SessionTarget::Existing(SessionId::new("demo").unwrap()),
        access: AttachAccess::AcquireController,
        invocation: InvocationId::generate(),
        after: None,
    }))
    .await
    else {
        panic!("attach failed")
    };
    let request = Request::Invoke(InvokeRequest {
        attachment: binding.attachment,
        invocation: InvocationId::new("same").unwrap(),
        contract,
        resource: ResourceRef::Session(SessionId::new("demo").unwrap()),
        input: json!(null),
    });
    assert!(matches!(
        dispatch(request.clone()).await,
        Response::Rejected(_)
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(grants.checks.load(Ordering::SeqCst), 2);
    // An authorized replay returns the original result without executing again.
    allowed.store(true, Ordering::SeqCst);
    grants.checks.store(10, Ordering::SeqCst);
    assert!(matches!(dispatch(request.clone()).await,
        Response::Invoked(InvocationOutcome::Returned(value)) if value == json!("private")));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(reads.load(Ordering::SeqCst), 1);
    // Expiry at the host must not be bypassed by a protocol-cached body.
    available.store(false, Ordering::SeqCst);
    assert!(matches!(
        dispatch(request.clone()).await,
        Response::Rejected(_)
    ));
    assert_eq!(reads.load(Ordering::SeqCst), 2);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    available.store(true, Ordering::SeqCst);
    // Permit admission, then revoke before delivery on the replay as well.
    allowed.store(true, Ordering::SeqCst);
    grants.checks.store(0, Ordering::SeqCst);
    assert!(matches!(
        dispatch(request.clone()).await,
        Response::Rejected(_)
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(grants.checks.load(Ordering::SeqCst), 2);
    let Request::Invoke(mut failed) = request else {
        panic!("expected invocation")
    };
    failed.invocation = InvocationId::generate();
    failed.input = json!(true);
    allowed.store(true, Ordering::SeqCst);
    grants.checks.store(0, Ordering::SeqCst);
    let (denied, no_delivery) = server
        .dispatch_ordered_with_delivery(
            &connection,
            Envelope::new(FrameId::generate(), 0, (), Request::Invoke(failed.clone())),
            &grants,
            0,
            None,
        )
        .await;
    assert!(no_delivery.is_none());
    assert!(matches!(
        denied.message,
        Response::Rejected(raep_types::ProtocolError {
            code: raep_types::ErrorCode::Standard(raep_types::StandardErrorCode::Forbidden),
            ..
        })
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(grants.checks.load(Ordering::SeqCst), 2);
    grants.deny_all.store(true, Ordering::SeqCst);
    failed.resource = ResourceRef::Execution(ExecutionId::generate());
    assert!(matches!(
        dispatch(Request::Invoke(failed.clone())).await,
        Response::Rejected(raep_types::ProtocolError {
            code: raep_types::ErrorCode::Standard(raep_types::StandardErrorCode::Forbidden),
            ..
        })
    ));
    assert_eq!(host.belongs_calls.load(Ordering::SeqCst), 0);
    // A settled failure also needs a handoff binding, unlike a prior denial.
    grants.deny_all.store(false, Ordering::SeqCst);
    allowed.store(true, Ordering::SeqCst);
    grants.checks.store(10, Ordering::SeqCst);
    revoke_on_work.store(false, Ordering::SeqCst);
    failed.resource = ResourceRef::Session(SessionId::new("demo").unwrap());
    failed.invocation = InvocationId::generate();
    let (response, delivery) = server
        .dispatch_ordered_with_delivery(
            &connection,
            Envelope::new(FrameId::generate(), 0, (), Request::Invoke(failed.clone())),
            &grants,
            0,
            None,
        )
        .await;
    assert!(matches!(response.message, Response::Rejected(_)));
    let reads_before = reads.load(Ordering::SeqCst);
    assert!(matches!(
        dispatch(Request::Invoke(failed)).await,
        Response::Rejected(_)
    ));
    assert_eq!(reads.load(Ordering::SeqCst), reads_before);
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    let delivery = delivery.expect("admitted failure must carry a binding");
    allowed.store(false, Ordering::SeqCst);
    assert!(server
        .check_invocation_delivery(&grants, &connection, &delivery, 0)
        .await
        .is_err());
}
