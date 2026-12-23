use super::*;
use raep_types::{ErrorCode, StandardErrorCode};

#[tokio::test]
async fn pending_reconciled_invocation_reconciles_on_retry_instead_of_caching_rejection() {
    let allowed = Arc::new(AtomicBool::new(true));
    let calls = Arc::new(AtomicUsize::new(0));
    let available = Arc::new(AtomicBool::new(false));
    let reads = Arc::new(AtomicUsize::new(0));
    let contract = OperationContractId {
        name: ExtensionName::new("demo.read").unwrap(),
        version: ContractVersion::new("1").unwrap(),
    };
    let grants = Grants {
        allowed: allowed.clone(),
        checks: AtomicUsize::new(10),
        deny_all: AtomicBool::new(false),
    };
    let host = Arc::new(host::Host::default());
    let mut operations = OperationRegistry::new(1, 4096, 4096);
    operations
        .register_reconciled(Work {
            contract: contract.clone(),
            allowed,
            calls: calls.clone(),
            revoke_on_work: Arc::new(AtomicBool::new(false)),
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
        host,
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
        panic!("attach failed");
    };
    let request = Request::Invoke(InvokeRequest {
        attachment: binding.attachment,
        invocation: InvocationId::new("pending-op").unwrap(),
        contract,
        resource: ResourceRef::Session(SessionId::new("demo").unwrap()),
        input: json!("pending"),
    });
    let first = dispatch(request.clone()).await;
    assert!(
        matches!(
            &first,
            Response::Rejected(err)
                if err.code == ErrorCode::Standard(StandardErrorCode::InvalidPrecondition)
        ),
        "unexpected first response: {first:?}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    available.store(true, Ordering::SeqCst);
    assert!(matches!(
        dispatch(request).await,
        Response::Invoked(InvocationOutcome::Returned(value)) if value == json!("private")
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(reads.load(Ordering::SeqCst), 1);
}
