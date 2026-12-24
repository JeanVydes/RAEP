use super::*;
use raep_memory::MemoryJournal;
use std::num::NonZeroUsize;

#[tokio::test]
async fn reconciled_operation_is_rejected_on_durable_sessions() {
    let allowed = Arc::new(AtomicBool::new(true));
    let calls = Arc::new(AtomicUsize::new(0));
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
    let mut operations = OperationRegistry::<ReferenceDomain>::new(1, 4096, 4096);
    operations
        .register_reconciled(Work {
            contract: contract.clone(),
            allowed,
            calls: calls.clone(),
            revoke_on_work: Arc::new(AtomicBool::new(false)),
            available: Arc::new(AtomicBool::new(true)),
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
    let server = ProtocolServer::<ReferenceDomain>::with_runtime(ServerConfig::default(), runtime)
        .unwrap()
        .with_durable_journal(Arc::new(MemoryJournal::<ReferenceDomain>::with_capacity(
            NonZeroUsize::new(8).unwrap(),
        )));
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
                domain: ReferenceDomain::identity().unwrap(),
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
    let binding = attach(dispatch).await;
    let response = dispatch(Request::Invoke(InvokeRequest {
        attachment: binding.attachment,
        invocation: InvocationId::new("durable-op").unwrap(),
        contract,
        resource: ResourceRef::Session(SessionId::new("demo").unwrap()),
        input: json!(null),
    }))
    .await;
    assert!(matches!(
        response,
        Response::Rejected(ProtocolError {
            code: ErrorCode::Standard(StandardErrorCode::Unsupported),
            ..
        })
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(reads.load(Ordering::SeqCst), 0);
}
