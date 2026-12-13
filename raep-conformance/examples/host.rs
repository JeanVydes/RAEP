//! A private, in-process deployment. The host issues the local identity;
//! a network deployment must authenticate at the carrier instead.
use raep_conformance::reference_runtime::ReferenceRuntime;
use raep_ports::{
    Authentication, Authorization, Authorizer, BoxFuture, InvocationContext, OperationHandler,
    OperationSpec, RuntimeFuture, ScopeCheck,
};
use raep_server::{
    operations::{OperationError, OperationRegistry},
    runtime::RuntimeBinding,
    ProtocolServer, ServerConfig,
};
use raep_types::{
    AgentId, AttachAccess, AttachRequest, CapabilitySet, ClientId, ContractVersion,
    DiscoverRequest, Envelope, ExtensionName, FrameId, Idempotency, InvocationId, InvocationMode,
    InvocationOutcome, InvokeRequest, Negotiate, OperationContractId, OperationDescriptor,
    Principal, Request, ResourceKind, ResourceRef, Response, Scope, SessionId, SessionTarget,
    SideEffect, StandardScope, SubjectId,
};
use serde_json::{json, Value};
use std::sync::Arc;

fn descriptor(name: &str, title: &str) -> Result<OperationDescriptor, OperationError> {
    let name = ExtensionName::new(name).map_err(|_| OperationError::InvalidSchema)?;
    Ok(OperationDescriptor {
        id: OperationContractId {
            name: name.clone(),
            version: ContractVersion::new("1").map_err(|_| OperationError::InvalidSchema)?,
        },
        scope: Scope::Extension(name),
        title: title.to_owned(),
        description: None,
        input_schema: Value::Null,
        output_schema: Value::Null,
        resources: vec![ResourceKind::Session],
        requires: CapabilitySet::new(),
        side_effect: SideEffect::ReadOnly,
        mode: InvocationMode::Immediate,
        idempotency: Idempotency::Natural,
    })
}

/// Rust input and output types, not operator-supplied schema strings, define the wire contract.
struct Trim(OperationDescriptor);
impl OperationSpec for Trim {
    type Input = String;
    type Output = String;
    fn descriptor(&self) -> OperationDescriptor {
        self.0.clone()
    }
}
impl OperationHandler for Trim {
    fn invoke<'a>(
        &'a self,
        _: &'a InvocationContext,
        _: &'a ResourceRef,
        text: String,
    ) -> RuntimeFuture<'a, InvocationOutcome<String>> {
        Box::pin(async move { Ok(InvocationOutcome::Returned(text.trim().to_owned())) })
    }
}

/// A host-defined identity transform: the extension, not RAEP, defines the acceptable document.
struct Echo(OperationDescriptor);
impl OperationSpec for Echo {
    type Input = Value;
    type Output = Value;
    fn descriptor(&self) -> OperationDescriptor {
        self.0.clone()
    }
}
impl OperationHandler for Echo {
    fn invoke<'a>(
        &'a self,
        _: &'a InvocationContext,
        _: &'a ResourceRef,
        input: Value,
    ) -> RuntimeFuture<'a, InvocationOutcome<Value>> {
        Box::pin(async move { Ok(InvocationOutcome::Returned(input)) })
    }
}

struct LocalPolicy {
    owner: Principal,
    agent: AgentId,
    session: Option<SessionId>,
    contracts: [OperationContractId; 2],
}

impl Authorizer for LocalPolicy {
    type Error = std::convert::Infallible;

    fn authorize<'a>(
        &'a self,
        principal: &'a Principal,
        check: &'a ScopeCheck,
    ) -> BoxFuture<'a, Result<Authorization, Self::Error>> {
        let permitted = principal == &self.owner
            && match (&check.scope, &check.resource, &check.operation) {
                (Scope::Standard(StandardScope::Discover), ResourceRef::Server, contract) => {
                    contract
                        .as_ref()
                        .is_none_or(|id| self.contracts.contains(id))
                }
                (Scope::Standard(StandardScope::Control), ResourceRef::Agent(agent), None) => {
                    agent == &self.agent
                }
                (Scope::Extension(name), ResourceRef::Session(id), Some(contract)) => {
                    self.session.as_ref() == Some(id)
                        && name == &contract.name
                        && self.contracts.contains(contract)
                }
                _ => false,
            };
        Box::pin(async move {
            Ok(if permitted {
                Authorization::Allowed
            } else {
                Authorization::Denied {
                    reason: "outside the local grant".into(),
                }
            })
        })
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut registry = OperationRegistry::new(2, 16_384, 65_536);
    let trim = descriptor("example.trim", "Trim whitespace")?;
    let trim_id = trim.id.clone();
    registry.register(Trim(trim))?;
    let mut echo = descriptor("example.echo", "Echo a bounded list of labels")?;
    echo.input_schema =
        json!({"type":"array","maxItems":8,"items":{"type":"string","maxLength":80}});
    echo.output_schema = echo.input_schema.clone();
    let echo_id = echo.id.clone();
    registry.register_dynamic(Echo(echo))?;

    // One fixture supplies all six ports. They can equally be independent
    // implementations that agree on session and execution identity.
    let host = Arc::new(ReferenceRuntime::new());
    let binding = RuntimeBinding::new(
        host.clone(), // discovery
        host.clone(), // sessions
        host.clone(), // execution control
        host.clone(), // execution observation
        host.clone(), // interactions
        host,         // resource access
        registry,
    );
    binding
        .operations()
        .validate_output(&echo_id, &json!(["alpha", "β"]))?;
    if !matches!(
        binding
            .operations()
            .validate_output(&echo_id, &json!([false])),
        Err(OperationError::Output)
    ) {
        return Err(OperationError::InvalidSchema.into());
    }

    let server = ProtocolServer::with_runtime(ServerConfig::default(), binding)?;
    let mut policy = LocalPolicy {
        owner: Principal {
            subject: SubjectId::generate(),
            tenant: None,
        },
        agent: AgentId::new("demo")?,
        session: None,
        contracts: [trim_id.clone(), echo_id.clone()],
    };
    let auth = Authentication {
        principal: policy.owner.clone(),
        expires_at_millis: None,
    };
    let offer = Negotiate {
        client: ClientId::generate(),
        capabilities: vec![],
    };
    // No credentials or leases expire in this volatile example. Real carriers
    // supply current Unix milliseconds and verify credentials per binding.
    let now = i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis(),
    )?;
    let (connection, welcome) = server.negotiate(auth, offer, now)?;
    let frame = |request| Envelope::new(FrameId::generate(), now, (), request);
    let discover = frame(Request::Discover(DiscoverRequest {}));
    let correlation = discover.header.id.clone();
    let answer = server.dispatch(&connection, discover, &policy, now).await;
    if answer.header.metadata.request != correlation {
        return Err("uncorrelated discovery".into());
    }
    let Response::Discovery(catalog) = answer.message else {
        return Err("discovery failed".into());
    };
    if !catalog.agents.iter().any(|a| a.id == policy.agent)
        || !policy
            .contracts
            .iter()
            .all(|id| catalog.operations.iter().any(|d| &d.id == id))
    {
        return Err("expected agent or contract unavailable".into());
    }

    let create = frame(Request::Attach(AttachRequest {
        target: SessionTarget::Create(policy.agent.clone()),
        access: AttachAccess::AcquireController,
        invocation: InvocationId::generate(),
        after: None,
    }));
    let Response::Attached(attached) = server
        .dispatch(&connection, create, &policy, now)
        .await
        .message
    else {
        return Err("create failed".into());
    };
    policy.session = Some(attached.session.clone());
    for (contract, input, expected) in [
        (trim_id, json!("  hello  "), json!("hello")),
        (echo_id, json!(["alpha", "β"]), json!(["alpha", "β"])),
    ] {
        let invoke = frame(Request::Invoke(InvokeRequest {
            attachment: attached.attachment.clone(),
            invocation: InvocationId::generate(),
            contract,
            resource: ResourceRef::Session(attached.session.clone()),
            input,
        }));
        let answer = server.dispatch(&connection, invoke, &policy, now).await;
        if answer.message != Response::Invoked(InvocationOutcome::Returned(expected)) {
            return Err("unexpected operation outcome".into());
        }
    }
    server.release_connection(&welcome.connection);
    Ok(())
}
