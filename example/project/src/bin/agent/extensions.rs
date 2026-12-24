//! Public operation registration and semantic presentation are independent
//! of the host's input, execution and permission state.
use raep_ports::{
    InvocationContext, OperationHandler, OperationSpec, Presentation, RuntimeError, RuntimeFuture,
};
use raep_reference::*;
use serde_json::{json, Value};

pub(super) fn descriptor(name: &str, title: &str) -> Result<OperationDescriptor, IdentifierError> {
    let name = ExtensionName::new(name)?;
    Ok(OperationDescriptor {
        id: OperationContractId {
            name: name.clone(),
            version: ContractVersion::new("1")?,
        },
        scope: Scope::Extension(name),
        title: title.into(),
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

pub(super) struct Count(pub OperationDescriptor);
impl OperationSpec<ReferenceDomain> for Count {
    type Input = String;
    type Output = u64;
    fn descriptor(&self) -> OperationDescriptor {
        self.0.clone()
    }
}
impl OperationHandler<ReferenceDomain> for Count {
    fn invoke<'a>(
        &'a self,
        _: &'a InvocationContext<ReferenceResource>,
        _: &'a ResourceRef,
        input: String,
    ) -> RuntimeFuture<'a, InvocationOutcome<u64>> {
        Box::pin(async move {
            let count =
                u64::try_from(input.chars().count()).map_err(|_| RuntimeError::Unsupported)?;
            Ok(InvocationOutcome::Returned(count))
        })
    }
}

pub(super) fn highlight_contract() -> Result<OperationDescriptor, IdentifierError> {
    let mut op = descriptor("editor.highlight", "Highlight a short phrase")?;
    op.input_schema = json!({"type":"object","required":["text"],"additionalProperties":false,
        "properties":{"text":{"type":"string","minLength":1,"maxLength":80}}});
    op.output_schema = json!({"type":"string","maxLength":82});
    Ok(op)
}

pub(super) struct Highlight(pub OperationDescriptor);
impl OperationSpec<ReferenceDomain> for Highlight {
    type Input = Value;
    type Output = Value;
    fn descriptor(&self) -> OperationDescriptor {
        self.0.clone()
    }
}
impl OperationHandler<ReferenceDomain> for Highlight {
    fn invoke<'a>(
        &'a self,
        _: &'a InvocationContext<ReferenceResource>,
        _: &'a ResourceRef,
        input: Value,
    ) -> RuntimeFuture<'a, InvocationOutcome<Value>> {
        Box::pin(async move {
            let text = input
                .get("text")
                .and_then(Value::as_str)
                .ok_or(RuntimeError::Unsupported)?;
            Ok(InvocationOutcome::Returned(Value::String(format!(
                "«{text}»"
            ))))
        })
    }
}

pub(super) struct Palette {
    pub id: ViewId,
    pub action: OperationContractId,
}
impl Presentation<ReferenceDomain> for Palette {
    fn view<'a>(&'a self, _: &'a Principal, resource: &'a ResourceRef) -> RuntimeFuture<'a, View> {
        Box::pin(async move {
            if !matches!(resource, ResourceRef::Session(_)) {
                return Err(RuntimeError::Unsupported);
            }
            Ok(View {
                id: self.id.clone(),
                resource: resource.clone(),
                revision: 1,
                title: Some("Copy editor".into()),
                accessible_label: None,
                root: Component::Action {
                    operation: self.action.clone(),
                    label: "Count characters".into(),
                    enabled: true,
                },
                metadata: Default::default(),
                fallback: None,
            })
        })
    }
}
