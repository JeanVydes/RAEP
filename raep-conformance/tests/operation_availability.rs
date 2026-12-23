#![cfg(test)]
//! Host changes under one immutable server, without bypassing authorization or dispatch.
#[path = "runtime_receipts/peer.rs"]
mod peer;
use peer::Peer;
use raep_conformance::reference_runtime::ReferenceRuntime;
use raep_memory::MemoryAuthorizer;
use raep_ports::{
    InvocationContext, OperationHandler, OperationSpec, RuntimeError, RuntimeFuture, ScopeCheck,
};
use raep_reference::*;
use raep_server::operations::OperationRegistry;
use serde_json::{json, Value};
use std::sync::{Arc, RwLock};
use tokio::sync::Notify;

fn contract(name: &str, version: &str) -> OperationContractId {
    OperationContractId {
        name: ExtensionName::new(name).unwrap(),
        version: ContractVersion::new(version).unwrap(),
    }
}
fn available() -> OperationContractId {
    contract("demo.available", "1")
}
fn label(version: &str) -> OperationContractId {
    contract("demo.label", version)
}
fn descriptor(id: OperationContractId) -> OperationDescriptor {
    OperationDescriptor {
        scope: Scope::Extension(id.name.clone()),
        id,
        title: "Read public deployment metadata".into(),
        description: None,
        input_schema: Value::Null,
        output_schema: Value::Null,
        resources: vec![
            ResourceKind::Domain(ReferenceResourceKind::Agent),
            ResourceKind::Session,
        ],
        requires: CapabilitySet::new(),
        side_effect: SideEffect::ReadOnly,
        mode: InvocationMode::Immediate,
        idempotency: Idempotency::Natural,
    }
}

// Host-owned state for one authenticated account. No descriptor copies,
// fallback versions, admission receipts or separate dispatch path.
struct Deployment {
    target: ResourceRef,
    contract: OperationContractId,
    text: &'static str,
    entered: Notify,
    release: Notify,
}
impl Deployment {
    fn new(target: &ResourceRef, version: &str, text: &'static str) -> Arc<Self> {
        Arc::new(Self {
            target: target.clone(),
            contract: label(version),
            text,
            entered: Notify::new(),
            release: Notify::new(),
        })
    }
}
type Installed = Arc<RwLock<Vec<Arc<Deployment>>>>;

struct Label(OperationContractId, Installed);
impl OperationSpec<ReferenceDomain> for Label {
    type Input = ();
    type Output = String;
    fn descriptor(&self) -> OperationDescriptor {
        descriptor(self.0.clone())
    }
}
impl OperationHandler<ReferenceDomain> for Label {
    fn invoke<'a>(
        &'a self,
        _: &'a InvocationContext<ReferenceResource>,
        target: &'a ResourceRef,
        (): (),
    ) -> RuntimeFuture<'a, InvocationOutcome<String>> {
        Box::pin(async move {
            // Recheck and pin in one read. Never hold the lock across host IO.
            let deployment = self
                .1
                .read()
                .unwrap()
                .iter()
                .find(|d| d.contract == self.0 && d.target == *target)
                .cloned()
                .ok_or(RuntimeError::NotFound)?;
            deployment.entered.notify_one();
            deployment.release.notified().await;
            Ok(InvocationOutcome::Returned(deployment.text.into()))
        })
    }
}

// Optional application contract, not a new standard discovery method.
struct Available(Installed);
impl OperationSpec<ReferenceDomain> for Available {
    type Input = ();
    type Output = Vec<OperationContractId>;
    fn descriptor(&self) -> OperationDescriptor {
        descriptor(available())
    }
}
impl OperationHandler<ReferenceDomain> for Available {
    fn invoke<'a>(
        &'a self,
        _: &'a InvocationContext<ReferenceResource>,
        target: &'a ResourceRef,
        (): (),
    ) -> RuntimeFuture<'a, InvocationOutcome<Self::Output>> {
        Box::pin(async move {
            let ids = self
                .0
                .read()
                .unwrap()
                .iter()
                .filter(|d| d.target == *target)
                .map(|d| d.contract.clone())
                .collect();
            Ok(InvocationOutcome::Returned(ids))
        })
    }
}

struct Host {
    peer: Peer,
    binding: Attachment,
    agent: ResourceRef,
    session: ResourceRef,
    installed: Installed,
}
impl Host {
    async fn new() -> Self {
        let installed = Installed::default();
        let mut registry = OperationRegistry::<ReferenceDomain>::new(3, 16384, 65536);
        for version in ["1", "2"] {
            registry
                .register(Label(label(version), installed.clone()))
                .unwrap();
        }
        registry.register(Available(installed.clone())).unwrap();
        let (peer, binding) = Peer::attach(
            ReferenceRuntime::new().bind_operations(registry),
            CapabilitySet::new(),
        )
        .await;
        let session = ResourceRef::Session(binding.session.clone());
        let agent = ResourceRef::Domain(ReferenceResource::Agent(AgentId::new("demo").unwrap()));
        Self {
            peer,
            binding,
            session,
            agent,
            installed,
        }
    }
    fn grants(&self) -> MemoryAuthorizer<ReferenceResource> {
        let mut policy = MemoryAuthorizer::<ReferenceResource>::default();
        let mut grant = |scope, resource, operation| {
            policy.grant(
                self.peer.connection.principal().clone(),
                ScopeCheck::<ReferenceResource> {
                    scope,
                    resource,
                    operation,
                },
            );
        };
        let discover = Scope::Standard(StandardScope::Discover);
        grant(discover.clone(), ResourceRef::Server, None);
        grant(discover.clone(), ResourceRef::Server, Some(available()));
        for target in [&self.agent, &self.session] {
            grant(
                Scope::Extension(available().name),
                target.clone(),
                Some(available()),
            );
        }
        for d in self.installed.read().unwrap().iter() {
            grant(
                discover.clone(),
                ResourceRef::Server,
                Some(d.contract.clone()),
            );
            grant(
                Scope::Extension(d.contract.name.clone()),
                d.target.clone(),
                Some(d.contract.clone()),
            );
        }
        policy
    }
    fn request(&self, target: &ResourceRef, id: OperationContractId) -> Request {
        Request::Invoke(InvokeRequest {
            attachment: self.binding.attachment.clone(),
            invocation: InvocationId::generate(),
            contract: id,
            resource: target.clone(),
            input: Value::Null,
        })
    }
    async fn dispatch(&self, request: Request) -> Response {
        let frame = Envelope::new(FrameId::generate(), peer::now(), (), request);
        self.peer
            .server
            .dispatch(&self.peer.connection, frame, &self.grants(), peer::now())
            .await
            .message
    }
    async fn catalog(&self) -> Vec<OperationContractId> {
        let Response::Discovery(result) =
            self.dispatch(Request::Discover(DiscoverRequest {})).await
        else {
            panic!("discovery refused")
        };
        result.operations.into_iter().map(|op| op.id).collect()
    }
    async fn enabled(&self, target: &ResourceRef) -> Vec<OperationContractId> {
        let Response::Invoked(InvocationOutcome::Returned(ids)) =
            self.dispatch(self.request(target, available())).await
        else {
            panic!("availability refused")
        };
        serde_json::from_value(ids).unwrap()
    }
}

#[tokio::test]
async fn discover_changes_on_one_connection_and_invocation_rechecks_exact_target() {
    let host = Host::new().await;
    assert_eq!(host.catalog().await, vec![available()]);
    let one = Deployment::new(&host.agent, "1", "agent");
    let two = Deployment::new(&host.session, "2", "session");
    *host.installed.write().unwrap() = vec![one, two.clone()];
    assert_eq!(
        host.catalog().await,
        vec![available(), label("1"), label("2")]
    );
    assert_eq!(host.enabled(&host.agent).await, vec![label("1")]);
    assert_eq!(host.enabled(&host.session).await, vec![label("2")]);
    let wrong = host.request(&host.session, label("1"));
    assert!(
        matches!(host.dispatch(wrong).await,Response::Rejected(e) if e.code==ErrorCode::Standard(StandardErrorCode::Forbidden))
    );
    let revoked = host.request(&host.agent, label("1"));
    host.installed
        .write()
        .unwrap()
        .retain(|d| d.contract != label("1"));
    assert_eq!(host.catalog().await, vec![available(), label("2")]);
    assert!(host.enabled(&host.agent).await.is_empty());
    assert!(
        matches!(host.dispatch(revoked).await,Response::Rejected(e) if e.code==ErrorCode::Standard(StandardErrorCode::Forbidden))
    );
    two.release.notify_one();
    let active = host.request(&host.session, label("2"));
    assert_eq!(
        host.dispatch(active).await,
        Response::Invoked(InvocationOutcome::Returned(json!("session")))
    );
}

#[tokio::test]
async fn active_handler_pins_its_generation_while_new_calls_see_the_replacement() {
    let host = Host::new().await;
    let first = Deployment::new(&host.agent, "1", "before");
    host.installed.write().unwrap().push(first.clone());
    let original = host.request(&host.agent, label("1"));
    let replacement = Deployment::new(&host.agent, "1", "after");
    let change = async {
        first.entered.notified().await;
        host.installed.write().unwrap().clear();
        assert_eq!(host.catalog().await, vec![available()]);
        host.installed.write().unwrap().push(replacement.clone());
        first.release.notify_one();
    };
    let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(3), async {
        tokio::join!(host.dispatch(original.clone()), change)
    })
    .await
    .unwrap();
    assert_eq!(
        result,
        Response::Invoked(InvocationOutcome::Returned(json!("before")))
    );
    replacement.release.notify_one();
    assert_eq!(host.dispatch(original).await, result);
    assert_eq!(
        host.dispatch(host.request(&host.agent, label("1"))).await,
        Response::Invoked(InvocationOutcome::Returned(json!("after")))
    );
}
