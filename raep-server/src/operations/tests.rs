use super::{DispatchResult, OperationError, OperationRegistry};
use raep_core::{Fingerprint, OperationKey};
use raep_ports::{InvocationContext, OperationHandler, OperationSpec, RuntimeFuture};
use raep_reference::{
    AttachmentId, CapabilitySet, ContractVersion, ExecutionId, ExtensionName, Idempotency,
    InvocationId, InvocationMode, InvocationOutcome, InvokeRequest, OperationContractId,
    OperationDescriptor, Principal, ReferenceDomain, ReferenceResource, ResourceKind, ResourceRef,
    Scope, SessionId, SideEffect, StandardCapability, SubjectId,
};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::json;
use serde_json::Value;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

fn descriptor(version: &str) -> OperationDescriptor {
    OperationDescriptor {
        id: OperationContractId {
            name: ExtensionName::new("demo.convert").unwrap(),
            version: ContractVersion::new(version).unwrap(),
        },
        scope: Scope::Extension(ExtensionName::new("demo.read").unwrap()),
        title: "Convert units".into(),
        description: None,
        input_schema: json!({"type":"integer","minimum":5}),
        output_schema: json!({"type":"integer"}),
        resources: vec![ResourceKind::Session],
        requires: CapabilitySet::default(),
        side_effect: SideEffect::ReadOnly,
        mode: InvocationMode::Immediate,
        idempotency: Idempotency::None,
    }
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Distance {
    metres: u16,
}

struct Convert;
impl OperationSpec<ReferenceDomain> for Convert {
    type Input = Distance;
    type Output = u32;
    fn descriptor(&self) -> OperationDescriptor {
        descriptor("2")
    }
}
impl OperationHandler<ReferenceDomain> for Convert {
    fn invoke<'a>(
        &'a self,
        _: &'a InvocationContext<ReferenceResource>,
        _: &'a ResourceRef,
        input: Distance,
    ) -> RuntimeFuture<'a, InvocationOutcome<u32>> {
        Box::pin(async move { Ok(InvocationOutcome::Returned(u32::from(input.metres) * 100)) })
    }
}
struct Bridge {
    contract: OperationDescriptor,
    calls: Arc<AtomicUsize>,
    outcome: InvocationOutcome<Value>,
}
impl OperationSpec<ReferenceDomain> for Bridge {
    type Input = Value;
    type Output = Value;
    fn descriptor(&self) -> OperationDescriptor {
        self.contract.clone()
    }
}
impl OperationHandler<ReferenceDomain> for Bridge {
    fn invoke<'a>(
        &'a self,
        _: &'a InvocationContext<ReferenceResource>,
        _: &'a ResourceRef,
        _: Value,
    ) -> RuntimeFuture<'a, InvocationOutcome<Value>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move { Ok(self.outcome.clone()) })
    }
}
fn call(
    registry: &OperationRegistry<ReferenceDomain>,
    version: &str,
    input: Value,
    caps: &CapabilitySet,
) -> DispatchResult {
    let invocation = InvocationId::new("invoke").unwrap();
    let resource = ResourceRef::Session(SessionId::new("session").unwrap());
    let context = InvocationContext::<ReferenceResource>::new(
        OperationKey::new(
            Principal {
                subject: SubjectId::new("user").unwrap(),
                tenant: None,
            },
            resource.clone(),
            invocation.clone(),
        ),
        Fingerprint::new([1; 32]),
        caps.clone(),
    );
    let request = InvokeRequest {
        attachment: AttachmentId::new("client").unwrap(),
        invocation,
        contract: descriptor(version).id,
        resource,
        input,
    };
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(registry.invoke(&context, &request, || {
            panic!("read-only operation requested authority")
        }))
}

#[test]
fn exact_versions_share_one_adapter_and_typed_registration_derives_schemas() {
    let mut registry = OperationRegistry::<ReferenceDomain>::new(2, 4096, 128);
    let calls = Arc::new(AtomicUsize::new(0));
    registry.register(Convert).unwrap();
    assert!(matches!(
        registry.register(Convert),
        Err(OperationError::Duplicate)
    ));
    registry
        .register_dynamic(Bridge {
            contract: descriptor("10"),
            calls: calls.clone(),
            outcome: InvocationOutcome::Returned(json!(11)),
        })
        .unwrap();
    let caps = CapabilitySet::new();
    assert_eq!(registry.descriptors().count(), 2);
    assert_eq!(
        call(&registry, "2", json!({"metres":7}), &caps).unwrap(),
        InvocationOutcome::Returned(json!(700))
    );
    assert!(matches!(
        call(&registry, "2", json!(7), &caps),
        Err(OperationError::Input)
    ));
    assert!(matches!(
        call(&registry, "2", json!({"metres":7,"other":true}), &caps),
        Err(OperationError::Input)
    ));
    assert!(matches!(
        call(&registry, "3", json!(7), &caps),
        Err(OperationError::Unknown)
    ));
    assert!(matches!(
        call(&registry, "10", json!(2), &caps),
        Err(OperationError::Input)
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        call(&registry, "10", json!(7), &caps).unwrap(),
        InvocationOutcome::Returned(json!(11))
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}
#[test]
fn registration_rejects_malformed_remote_and_filesystem_schemas() {
    for schema in [
        json!({"type":34}),
        json!({"$ref":"https://example.invalid/schema"}),
        json!({"$ref":"file:///not-allowed"}),
        json!({"properties":{"x":{"$dynamicRef":"other.json"}}}),
    ] {
        let mut registry = OperationRegistry::<ReferenceDomain>::new(1, 4096, 64);
        let mut contract = descriptor("1");
        contract.input_schema = schema;
        assert!(matches!(
            registry.register_dynamic(Bridge {
                contract,
                calls: Arc::default(),
                outcome: InvocationOutcome::Returned(json!(1))
            }),
            Err(OperationError::InvalidSchema)
        ));
        assert_eq!(registry.descriptors().count(), 0);
    }
}
#[test]
fn post_effect_errors_never_look_like_invalid_input() {
    for outcome in [
        InvocationOutcome::Returned(json!("wrong")),
        InvocationOutcome::Started(ExecutionId::generate()),
    ] {
        let mut registry = OperationRegistry::<ReferenceDomain>::new(1, 4096, 3);
        let calls = Arc::new(AtomicUsize::new(0));
        let mut contract = descriptor("1");
        contract.requires.insert(StandardCapability::Steering);
        registry
            .register_dynamic(Bridge {
                contract,
                calls: calls.clone(),
                outcome,
            })
            .unwrap();
        let mut caps = CapabilitySet::new();
        assert!(matches!(
            call(&registry, "1", json!(7), &caps),
            Err(OperationError::Capability)
        ));
        caps.insert(StandardCapability::Steering);
        assert!(matches!(
            call(&registry, "1", json!(1000), &caps),
            Err(OperationError::Input)
        ));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert!(matches!(
            call(&registry, "1", json!(7), &caps),
            Err(OperationError::Output)
        ));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}
#[test]
fn long_invocations_reuse_execution_identity_and_validate_final_value() {
    let mut registry = OperationRegistry::<ReferenceDomain>::new(1, 4096, 32);
    let mut contract = descriptor("1");
    contract.mode = InvocationMode::Asynchronous;
    let id = contract.id.clone();
    let execution = ExecutionId::generate();
    registry
        .register_dynamic(Bridge {
            contract,
            calls: Arc::default(),
            outcome: InvocationOutcome::Started(execution.clone()),
        })
        .unwrap();
    assert_eq!(
        call(&registry, "1", json!(7), &CapabilitySet::new()).unwrap(),
        InvocationOutcome::Started(execution)
    );
    registry.validate_output(&id, &json!(15)).unwrap();
    assert!(matches!(
        registry.validate_output(&id, &json!("not an integer")),
        Err(OperationError::Output)
    ));
}

#[test]
fn registration_checks_reference_targets_before_the_first_effect() {
    let install = |schema: Value| {
        let mut registry = OperationRegistry::<ReferenceDomain>::new(1, 4096, 256);
        let mut contract = descriptor("1");
        contract.input_schema = schema;
        registry.register_dynamic(Bridge {
            contract,
            calls: Arc::default(),
            outcome: InvocationOutcome::Returned(json!(1)),
        })?;
        Ok::<_, OperationError>(registry)
    };
    for schema in [
        json!({"$ref":"#/$defs/missing"}),
        json!({"$ref":"#"}),
        json!({"$defs":{"a":{"$ref":"#/$defs/b"},"b":{"$ref":"#/$defs/a"}},"$ref":"#/$defs/a"}),
        json!({"$schema":"http://json-schema.org/draft-07/schema#","type":"integer"}),
    ] {
        assert!(matches!(
            install(schema),
            Err(OperationError::InvalidSchema)
        ));
    }
    let registry =
        install(json!({"$defs":{"n":{"type":"integer","minimum":5}},"$ref":"#/$defs/n"})).unwrap();
    assert!(matches!(
        call(&registry, "1", json!(4), &CapabilitySet::new()),
        Err(OperationError::Input)
    ));
    assert!(call(&registry, "1", json!(5), &CapabilitySet::new()).is_ok());
}

mod reconcile;
