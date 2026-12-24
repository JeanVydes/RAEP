//! Real local server and typed operation for the external-consumer check.
use super::host::{Host, ServiceResource, Token};
use raep_client::types::*;
use raep_http::auth::AllowAll;
use raep_ports::{
    InvocationContext, OperationHandler, OperationSpec, Presentation, RuntimeFuture,
};
use raep_server::{operations::OperationRegistry, ProtocolServer, RuntimeBinding, ServerConfig};
use service_domain::ServiceDomain;
use std::sync::Arc;

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct EchoInput {
    text: String,
}
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct EchoOutput {
    text: String,
}

struct Echo;
impl OperationSpec<ServiceDomain> for Echo {
    type Input = EchoInput;
    type Output = EchoOutput;
    fn descriptor(&self) -> OperationDescriptor<String> {
        OperationDescriptor {
            id: OperationContractId {
                name: ExtensionName::new("external.echo").unwrap(),
                version: ContractVersion::new("1").unwrap(),
            },
            scope: Scope::Extension(ExtensionName::new("external.echo").unwrap()),
            title: "Echo".into(),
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
impl OperationHandler<ServiceDomain> for Echo {
    fn invoke<'a>(
        &'a self,
        _ctx: &'a InvocationContext<ServiceResource>,
        _resource: &'a ResourceRef<ServiceResource>,
        input: EchoInput,
    ) -> RuntimeFuture<'a, InvocationOutcome<EchoOutput>> {
        Box::pin(async move { Ok(InvocationOutcome::Returned(EchoOutput { text: input.text })) })
    }
}

struct Dashboard;
impl Presentation<ServiceDomain> for Dashboard {
    fn view<'a>(
        &'a self,
        _principal: &'a Principal,
        resource: &'a ResourceRef<ServiceResource>,
    ) -> RuntimeFuture<'a, View<ServiceDomain>> {
        Box::pin(async move {
            Ok(View {
                id: ViewId::new("external-view").unwrap(),
                resource: resource.clone(),
                revision: 1,
                title: Some("External".into()),
                accessible_label: None,
                root: service_domain::Panel {
                    title: "External".into(),
                },
                metadata: Default::default(),
                fallback: None,
            })
        })
    }
}

pub(super) fn echo_contract() -> OperationContractId {
    OperationContractId {
        name: ExtensionName::new("external.echo").unwrap(),
        version: ContractVersion::new("1").unwrap(),
    }
}

pub(super) async fn serve() -> (String, Host) {
    let host = Arc::new(Host::new());
    let mut registry = OperationRegistry::<ServiceDomain>::new(2, 16_384, 16_384);
    registry.register(Echo).unwrap();
    let runtime = RuntimeBinding::<ServiceDomain>::new(
        host.clone(),
        host.clone(),
        host.clone(),
        host.clone(),
        host.clone(),
        host.clone(),
        registry,
    )
    .with_presentation(Arc::new(Dashboard));
    let server = ProtocolServer::<ServiceDomain>::with_runtime(ServerConfig::default(), runtime).unwrap();
    let state = raep_http::shared_state(server, AllowAll, Token, 8).unwrap();
    let app = raep_http::router(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (origin, (*host).clone())
}
