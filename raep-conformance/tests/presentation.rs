#![cfg(test)]
//! Real catalog references in bounded semantic views. A capability enables
//! presentation, never the right to invoke the represented operation.
use raep_conformance::reference_runtime::{operations, ReferenceRuntime};
use raep_memory::MemoryAuthorizer;
use raep_ports::{Authorization, Authorizer, Presentation, RuntimeFuture, ScopeCheck};
use raep_server::operations::OperationError;
use raep_types::{
    CapabilitySet, Component, ContractVersion, OperationContractId, PresentationLimits, Principal,
    ResourceRef, SessionId, StandardCapability, SubjectId, ValidatedView, View, ViewId,
};
use std::sync::Arc;

struct Projection(OperationContractId);
impl Presentation for Projection {
    fn view<'a>(&'a self, _: &'a Principal, resource: &'a ResourceRef) -> RuntimeFuture<'a, View> {
        Box::pin(async move {
            Ok(View {
                id: ViewId::new("distance").unwrap(),
                resource: resource.clone(),
                revision: 3,
                title: Some("Distance".into()),
                accessible_label: None,
                root: Component::Group {
                    title: None,
                    children: vec![Component::Action {
                        operation: self.0.clone(),
                        label: "Convert".into(),
                        enabled: true,
                    }],
                },
                fallback: Some(Box::new(Component::Text {
                    text: "Distance".into(),
                })),
                metadata: Default::default(),
            })
        })
    }
}

#[tokio::test]
async fn projected_actions_obey_the_exact_registry_but_do_not_authorize_invocation() {
    let host = ReferenceRuntime::new();
    let registry = operations::registry(host.clone()).unwrap();
    let descriptor = registry
        .descriptors()
        .find(|d| d.id.name.as_str() == "demo.distance")
        .unwrap()
        .clone();
    let binding = host.bind_operations(registry);
    assert!(!binding
        .capabilities()
        .contains(StandardCapability::Presentation));
    let binding = binding.with_presentation(Arc::new(Projection(descriptor.id.clone())));
    let caps = binding.capabilities();
    assert!(caps.contains(StandardCapability::Presentation));
    let principal = Principal {
        subject: SubjectId::new("alice").unwrap(),
        tenant: None,
    };
    let resource = ResourceRef::Session(SessionId::generate());
    let view = binding
        .presentation()
        .unwrap()
        .view(&principal, &resource)
        .await
        .unwrap();
    let limits = PresentationLimits::default();
    let validated = ValidatedView::new(view.clone(), &limits).unwrap();
    let registry = binding.operations();
    assert!(matches!(
        registry.validate_view(&validated, &CapabilitySet::new()),
        Err(OperationError::Capability)
    ));
    registry.validate_view(&validated, &caps).unwrap();
    let check = ScopeCheck {
        resource,
        scope: descriptor.scope,
        operation: Some(descriptor.id.clone()),
    };
    let auth = MemoryAuthorizer::default();
    assert!(matches!(
        auth.authorize(&principal, &check).await.unwrap(),
        Authorization::Denied { .. }
    ));

    let mut wrong_resource = view.clone();
    wrong_resource.resource = ResourceRef::Execution(raep_types::ExecutionId::generate());
    assert!(matches!(
        registry.validate_view(&ValidatedView::new(wrong_resource, &limits).unwrap(), &caps),
        Err(OperationError::Resource)
    ));
    let mut wrong_version = view.clone();
    wrong_version.fallback = Some(Box::new(Component::Action {
        label: "Other".into(),
        enabled: false,
        operation: OperationContractId {
            version: ContractVersion::new("2").unwrap(),
            ..descriptor.id
        },
    }));
    assert!(matches!(
        registry.validate_view(&ValidatedView::new(wrong_version, &limits).unwrap(), &caps),
        Err(OperationError::Unknown)
    ));

    let tiny = PresentationLimits {
        max_nodes: 1,
        ..limits
    };
    assert!(ValidatedView::new(view.clone(), &tiny).is_err());
    let bytes = serde_json::to_vec(&view).unwrap();
    let constrained = PresentationLimits {
        max_bytes: bytes.len() - 1,
        ..limits
    };
    assert!(ValidatedView::from_bytes(&bytes, &constrained).is_err());
    assert_eq!(
        ValidatedView::from_bytes(&bytes, &limits)
            .unwrap()
            .as_view(),
        &view
    );
}

#[tokio::test]
async fn stale_or_conflicting_documents_cannot_replace_a_newer_checked_projection() {
    use raep_client::{ViewProjection, ViewUpdateError};
    let host = ReferenceRuntime::new();
    let registry = operations::registry(host).unwrap();
    let projection = Projection(registry.descriptors().next().unwrap().id.clone());
    let principal = Principal {
        subject: SubjectId::new("alice").unwrap(),
        tenant: None,
    };
    let session = ResourceRef::Session(SessionId::generate());
    let mut view = projection.view(&principal, &session).await.unwrap();
    let checked = |v: View| ValidatedView::new(v, &PresentationLimits::default()).unwrap();
    let original = checked(view.clone());
    let mut state = ViewProjection::new(original.clone());
    assert!(!state.apply(original.clone()).unwrap());
    view.revision += 1;
    assert!(state.apply(checked(view.clone())).unwrap());
    assert!(!state.apply(original).unwrap());
    let stable = view.clone();
    view.title = Some("Different".into());
    assert_eq!(
        state.apply(checked(view.clone())),
        Err(ViewUpdateError::Conflict)
    );
    view.resource = ResourceRef::Session(SessionId::generate());
    view.revision += 1;
    assert_eq!(
        state.apply(checked(view)),
        Err(ViewUpdateError::WrongTarget)
    );
    assert_eq!(state.current().as_view(), &stable);
}
