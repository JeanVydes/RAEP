//! Two extensions for independent clients, with no protocol-specific names
//! or custom handlers in the dispatcher. The long operation is a test double:
//! it counts the supplied characters and implements no context policy.
use super::ReferenceRuntime;
use raep_ports::{InvocationContext, OperationHandler, OperationSpec, RuntimeError, RuntimeFuture};
use raep_server::operations::{OperationError, OperationRegistry};
use raep_types::{
    CapabilitySet, Content, ContentPart, ContractVersion, ExtensionName, Idempotency,
    InvocationMode, InvocationOutcome, Message, MessageId, OperationContractId,
    OperationDescriptor, OperationOutput, ResourceKind, ResourceRef, Scope, SideEffect,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Both operations use an exact version and a session-scoped extension grant.
/// The host retains the same execution and observation state as regular input.
///
/// # Errors
/// Returns registration errors for invalid or unsupported fixture contracts.
pub fn registry(host: ReferenceRuntime) -> Result<OperationRegistry, OperationError> {
    let mut operations = OperationRegistry::new(2, 16 * 1024, 64 * 1024);
    operations.register(Distance(contract(
        "demo.distance",
        "Metres to centimetres",
        InvocationMode::Immediate,
    )?))?;
    operations.register(Count(
        host,
        contract(
            "example.context.compact",
            "Simulated context request: count characters",
            InvocationMode::Asynchronous,
        )?,
    ))?;
    Ok(operations)
}

fn contract(
    name: &str,
    title: &str,
    mode: InvocationMode,
) -> Result<OperationDescriptor, OperationError> {
    let name = ExtensionName::new(name).map_err(|_| OperationError::InvalidSchema)?;
    Ok(OperationDescriptor {
        id: OperationContractId {
            name: name.clone(),
            version: ContractVersion::new("1").map_err(|_| OperationError::InvalidSchema)?,
        },
        scope: Scope::Extension(name),
        title: title.to_owned(),
        description: None,
        input_schema: serde_json::Value::Null,
        output_schema: serde_json::Value::Null,
        resources: vec![ResourceKind::Session],
        requires: CapabilitySet::new(),
        side_effect: match mode {
            InvocationMode::Immediate => SideEffect::ReadOnly,
            InvocationMode::Asynchronous => SideEffect::Mutating,
        },
        mode,
        idempotency: match mode {
            InvocationMode::Immediate => Idempotency::Natural,
            InvocationMode::Asynchronous => Idempotency::RequestId,
        },
    })
}

struct Distance(OperationDescriptor);
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Measurement {
    metres: u16,
}
#[derive(Serialize, JsonSchema)]
struct Converted {
    centimetres: u32,
}
impl OperationSpec for Distance {
    type Input = Measurement;
    type Output = Converted;
    fn descriptor(&self) -> OperationDescriptor {
        self.0.clone()
    }
}
impl OperationHandler for Distance {
    fn invoke<'a>(
        &'a self,
        _: &'a InvocationContext,
        _: &'a ResourceRef,
        input: Measurement,
    ) -> RuntimeFuture<'a, InvocationOutcome<Converted>> {
        Box::pin(async move {
            Ok(InvocationOutcome::Returned(Converted {
                centimetres: u32::from(input.metres)
                    .checked_mul(100)
                    .ok_or(RuntimeError::InvalidIdentifier)?,
            }))
        })
    }
}

struct Count(ReferenceRuntime, OperationDescriptor);
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Text {
    text: String,
}
#[derive(Serialize, JsonSchema)]
struct Counted {
    characters: u64,
}
impl OperationSpec for Count {
    type Input = Text;
    type Output = Counted;
    fn descriptor(&self) -> OperationDescriptor {
        self.1.clone()
    }
}
impl OperationHandler for Count {
    fn invoke<'a>(
        &'a self,
        ctx: &'a InvocationContext,
        resource: &'a ResourceRef,
        input: Text,
    ) -> RuntimeFuture<'a, InvocationOutcome<Counted>> {
        Box::pin(async move {
            let ResourceRef::Session(session) = resource else {
                return Err(RuntimeError::Unsupported);
            };
            let characters = u64::try_from(input.text.chars().count())
                .map_err(|_| RuntimeError::InvalidIdentifier)?;
            let value = Counted { characters };
            let output = OperationOutput {
                contract: self.1.id.clone(),
                output: serde_json::to_value(value).map_err(|_| RuntimeError::Failed {
                    message: "invalid fixture result".into(),
                    retryable: false,
                })?,
            };
            let message = Message {
                id: MessageId::new(ctx.invocation().as_str())
                    .map_err(|_| RuntimeError::InvalidIdentifier)?,
                content: Content::new(vec![ContentPart::Text(input.text)])
                    .map_err(|_| RuntimeError::InvalidIdentifier)?,
            };
            self.0
                .begin(ctx, session, message, Some(output))
                .map(InvocationOutcome::Started)
        })
    }
}
