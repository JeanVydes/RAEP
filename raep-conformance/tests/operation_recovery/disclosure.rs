//! Asynchronous results use their exact operation and execution when read.
//! Two reads of the same retained position exercise both decisions without
//! assuming that invoking a contract confers continuing access to its output.
use raep_conformance::reference_runtime::{operations, ReferenceRuntime};
use raep_ports::{Authentication, Authorization, Authorizer, BoxFuture, ScopeCheck};
use raep_reference::*;
use raep_server::{ConnectionContext, ProtocolServer, ServerConfig};
use serde_json::json;

struct Access {
    denied: Option<(ExecutionId, OperationContractId)>,
}

impl Authorizer<ReferenceResource> for Access {
    type Error = std::convert::Infallible;

    fn authorize<'a>(
        &'a self,
        _: &'a Principal,
        check: &'a ScopeCheck<ReferenceResource>,
    ) -> BoxFuture<'a, Result<Authorization, Self::Error>> {
        Box::pin(async move {
            let denied = self.denied.as_ref().is_some_and(|(execution, contract)| {
                check.scope == Scope::Standard(StandardScope::Observe)
                    && matches!(&check.resource, ResourceRef::Execution(id) if id == execution)
                    && check.operation.as_ref() == Some(contract)
            });
            Ok(if denied {
                Authorization::Denied {
                    reason: "private result".into(),
                }
            } else {
                Authorization::Allowed
            })
        })
    }
}

const ALLOW: Access = Access { denied: None };

async fn call(
    server: &ProtocolServer<ReferenceDomain>,
    peer: &ConnectionContext,
    request: Request,
) -> Response {
    let frame = Envelope::new(FrameId::generate(), 1, (), request);
    server.dispatch(peer, frame, &ALLOW, 1).await.message
}

async fn start(
    server: &ProtocolServer<ReferenceDomain>,
    peer: &ConnectionContext,
    contract: &OperationContractId,
) -> (AttachmentId, ExecutionId) {
    let create = Request::Attach(AttachRequest {
        access: AttachAccess::AcquireController,
        target: SessionTarget::Create(AgentId::new("demo").unwrap()),
        after: None,
        invocation: InvocationId::generate(),
    });
    let Response::Attached(binding) = call(server, peer, create).await else {
        panic!("session creation failed")
    };
    let request = Request::Invoke(InvokeRequest {
        attachment: binding.attachment.clone(),
        invocation: InvocationId::generate(),
        contract: contract.clone(),
        resource: ResourceRef::Session(binding.session),
        input: json!({"text":"café"}),
    });
    let Response::Invoked(InvocationOutcome::Started(execution)) =
        call(server, peer, request).await
    else {
        panic!("expected an asynchronous execution")
    };
    (binding.attachment, execution)
}

async fn read_one(
    server: &ProtocolServer<ReferenceDomain>,
    peer: &ConnectionContext,
    id: &AttachmentId,
    access: &Access,
) -> Envelope<Event> {
    let mut events = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        server.next_events(peer, id, access, 1),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(events.len(), 1);
    events.pop().unwrap()
}

#[tokio::test]
async fn exact_result_grant_is_checked_on_every_read_without_mutating_retention() {
    let host = ReferenceRuntime::new();
    let registry = operations::registry(host.clone()).unwrap();
    let contract = registry
        .descriptors()
        .find(|d| d.mode == InvocationMode::Asynchronous)
        .unwrap()
        .id
        .clone();
    let server = ProtocolServer::<ReferenceDomain>::with_runtime(
        ServerConfig::default(),
        host.bind_operations(registry),
    )
    .unwrap();
    let auth = Authentication {
        principal: Principal {
            subject: SubjectId::new("alice").unwrap(),
            tenant: None,
        },
        expires_at_millis: None,
    };
    let (peer, _) = server
        .negotiate(
            auth,
            Negotiate {
                client: ClientId::generate(),
                domain: ReferenceDomain::identity().unwrap(),
                capabilities: vec![],
            },
            1,
        )
        .unwrap();
    let (attachment, execution) = start(&server, &peer, &contract).await;
    let deny_result = Access {
        denied: Some((execution.clone(), contract.clone())),
    };
    let mut results = 0usize;
    for _ in 0..16 {
        let private = read_one(&server, &peer, &attachment, &deny_result).await;
        // No record_emitted yet: the cursor is unchanged. Authorization
        // is different but the underlying retained frame must be identical.
        let visible = read_one(&server, &peer, &attachment, &ALLOW).await;
        assert_eq!(
            private.header.metadata.position,
            visible.header.metadata.position
        );
        if let Event::OperationResult(result) = &visible.message {
            assert_eq!(result.execution, execution);
            assert_eq!(result.value.contract, contract);
            assert_eq!(result.value.output, json!({"characters":4}));
            assert_eq!(private.message, Event::Withheld(Withheld {}));
            assert!(private.header.metadata.request.is_none());
            results = results.checked_add(1).unwrap();
        } else {
            assert_eq!(private, visible, "an unrelated observation was redacted");
        }
        server
            .record_emitted(&peer, &attachment, &private.header.metadata.position)
            .unwrap();
        if private.message.is_terminal() {
            assert_eq!(results, 1);
            assert_eq!(host.execution_count(), 1);
            return;
        }
    }
    panic!("the retained result must be followed by settlement")
}
