//! Compose one host and inspect its operation contracts offline. No listener,
//! permissive credentials, synthetic invocations or private dispatcher APIs.
use raep_conformance::reference_runtime::ReferenceRuntime;
use raep_ports::{InvocationContext, OperationHandler, OperationSpec, RuntimeFuture};
use raep_server::{
    operations::{OperationError, OperationRegistry},
    runtime::RuntimeBinding,
};
use raep_types::{
    CapabilitySet, ContractVersion, ExtensionName, Idempotency, InvocationMode, InvocationOutcome,
    OperationContractId, OperationDescriptor, ResourceKind, ResourceRef, Scope, SideEffect,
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

fn main() -> Result<(), OperationError> {
    let mut registry = OperationRegistry::new(2, 16_384, 65_536);
    registry.register(Trim(descriptor("example.trim", "Trim whitespace")?))?;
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
        return Err(OperationError::InvalidSchema);
    }
    Ok(())
}
