//! Service-domain presentation and one discoverable operation.
use super::domain::*;
use raep_ports::{
    InvocationContext, OperationHandler, OperationSpec, Presentation, RuntimeError, RuntimeFuture,
};
use raep_server::operations::{OperationError, OperationRegistry};
use raep_types::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Presentation provider for the service domain.
#[derive(Clone)]
pub struct ServiceDashboard {
    /// Exact operation referenced by the dashboard command.
    pub contract: OperationContractId,
}

impl Presentation<ServiceDomain> for ServiceDashboard {
    fn view<'a>(
        &'a self,
        _principal: &'a Principal,
        resource: &'a ResourceRef<ServiceResource>,
    ) -> RuntimeFuture<'a, View<ServiceDomain>> {
        Box::pin(async move {
            match resource {
                ResourceRef::Domain(ServiceResource::Service(name)) if name == "diagnostics" => {}
                _ => return Err(RuntimeError::Unsupported),
            }
            Ok(View {
                id: ViewId::new("service-dashboard").map_err(|_| RuntimeError::Unsupported)?,
                resource: resource.clone(),
                revision: 1,
                title: Some("Diagnostics".into()),
                accessible_label: Some("Service diagnostics dashboard".into()),
                root: ServiceWidget::Rack {
                    title: "Diagnostics".into(),
                    slots: vec![
                        RackSlot {
                            name: "health".into(),
                            widget: Box::new(ServiceWidget::Gauge {
                                label: "Health".into(),
                                percent: 87,
                            }),
                        },
                        RackSlot {
                            name: "action".into(),
                            widget: Box::new(ServiceWidget::Command {
                                operation: self.contract.clone(),
                                caption: "Inspect".into(),
                                resource: None,
                            }),
                        },
                    ],
                },
                metadata: Default::default(),
                fallback: Some(Box::new(ServiceWidget::Banner {
                    text: "Diagnostics".into(),
                })),
            })
        })
    }
}

/// Input of the diagnostics operation.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct InspectInput {
    /// Service name.
    pub service: String,
}

/// Output of the diagnostics operation.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct InspectOutput {
    /// Whether the service reports healthy.
    pub healthy: bool,
}

/// One typed operation independent of any AI loop.
pub struct ServiceInspect;

impl OperationSpec<ServiceDomain> for ServiceInspect {
    type Input = InspectInput;
    type Output = InspectOutput;

    fn descriptor(&self) -> OperationDescriptor<ServiceResourceKind> {
        OperationDescriptor {
            id: OperationContractId {
                name: ExtensionName::new("service.diagnostics.inspect").unwrap(),
                version: ContractVersion::new("1").unwrap(),
            },
            scope: Scope::Extension(ExtensionName::new("service.diagnostics").unwrap()),
            title: "Inspect diagnostics".into(),
            description: None,
            input_schema: serde_json::Value::Null,
            output_schema: serde_json::Value::Null,
            resources: vec![ResourceKind::Domain(ServiceResourceKind::Service)],
            requires: CapabilitySet::new(),
            side_effect: SideEffect::ReadOnly,
            mode: InvocationMode::Immediate,
            idempotency: Idempotency::Natural,
        }
    }
}

impl OperationHandler<ServiceDomain> for ServiceInspect {
    fn invoke<'a>(
        &'a self,
        _context: &'a InvocationContext<ServiceResource>,
        resource: &'a ResourceRef<ServiceResource>,
        input: InspectInput,
    ) -> RuntimeFuture<'a, InvocationOutcome<InspectOutput>> {
        Box::pin(async move {
            match resource {
                ResourceRef::Domain(ServiceResource::Service(name))
                    if name == "diagnostics" && input.service == "diagnostics" =>
                {
                    Ok(InvocationOutcome::Returned(InspectOutput { healthy: true }))
                }
                _ => Err(RuntimeError::Denied {
                    reason: "not a diagnostics service".into(),
                }),
            }
        })
    }
}

/// Exact contract identity used by the dashboard and tests.
pub fn inspect_contract() -> OperationContractId {
    OperationContractId {
        name: ExtensionName::new("service.diagnostics.inspect").unwrap(),
        version: ContractVersion::new("1").unwrap(),
    }
}

/// Builds a registry containing only the service-domain operation.
///
/// # Errors
/// Returns registration errors for an invalid operation descriptor.
pub fn build_registry() -> Result<OperationRegistry<ServiceDomain>, OperationError> {
    let mut registry = OperationRegistry::new(4, 16_384, 16_384);
    registry.register(ServiceInspect)?;
    Ok(registry)
}
