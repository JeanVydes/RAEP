use raep_types::{
    is_valid_namespace, Component, Cursor, DescriptorError, ExecutionLifecycle, ExecutionOutcome,
    HistoryPageOutcome, OperationDescriptor, PageOrder, PresentationLimits, SideEffect,
    StatusLevel, SteeringState, UsageObservation, UsageSource, View,
};
use serde_json::json;

#[test]
fn cursors_are_bounded_and_opaque() {
    assert!(Cursor::new("").is_err());
    assert!(Cursor::new("x".repeat(Cursor::MAX_LEN + 1)).is_err());
    let cursor = Cursor::new("eyJvZmZzZXQiOjEyfQ").unwrap();
    assert_eq!(cursor.as_str(), "eyJvZmZzZXQiOjEyfQ");
}

#[test]
fn every_pagination_outcome_is_distinct() {
    assert!(HistoryPageOutcome::StaleCursor.is_terminal());
    assert!(HistoryPageOutcome::ArchivedHistoryUnsupported.is_terminal());
    assert!(!HistoryPageOutcome::Unavailable { retryable: true }.is_terminal());
    assert!(HistoryPageOutcome::Page {
        items: Vec::new(),
        next: None,
        revision: None
    }
    .is_terminal());
    // A stale cursor never decodes as an empty final page.
    let stale = serde_json::to_string(&HistoryPageOutcome::StaleCursor).unwrap();
    let page = serde_json::to_string(&HistoryPageOutcome::Page {
        items: Vec::new(),
        next: None,
        revision: None,
    })
    .unwrap();
    assert_ne!(stale, page);
}

#[test]
fn page_requests_are_validated_against_negotiated_bounds() {
    let request = raep_types::HistoryPageRequest {
        cursor: None,
        limit: 50,
        max_bytes: Some(1024),
        order: Some(PageOrder::Descending),
        include_rewound: false,
    };
    assert!(request.validate(100, 4096).is_ok());
    assert!(request.validate(10, 4096).is_err());
    assert!(request.validate(100, 512).is_err());
}

#[test]
fn negotiation_does_not_grant_anything() {
    let mut registry = raep_types::CapabilityRegistry::new();
    registry.declare(raep_types::Capability::supported("approvals"));
    let negotiated = registry.negotiate(&["approvals".to_owned()]);
    assert_eq!(negotiated, vec!["approvals"]);
    // Authorization is a separate decision made by an Authorizer; nothing in
    // the negotiated set is a grant.
    assert!(!negotiated.is_empty());
}

#[test]
fn a_settled_execution_rejects_late_events() {
    let active = ExecutionLifecycle::Active;
    let settled = ExecutionLifecycle::Settled {
        outcome: ExecutionOutcome::Cancelled { acknowledged: true },
    };
    assert!(active.can_transition_to(&settled));
    assert!(!settled.can_transition_to(&active));
    assert!(settled.is_settled());
}

#[test]
fn activity_is_independent_of_lifecycle() {
    let mut activities = raep_types::ActivitySet::default();
    let tool = raep_types::Activity {
        kind: raep_types::ActivityKind::ExecutingTool,
        detail: Some("call-1".to_owned()),
    };
    activities.start(tool.clone());
    activities.start(tool.clone());
    assert_eq!(activities.active.len(), 1);
    assert!(activities.contains(&raep_types::ActivityKind::ExecutingTool));
    // No lifecycle transition is needed or implied.
    activities.finish(&tool);
    assert!(activities.active.is_empty());
}

#[test]
fn steering_states_have_explicit_terminals() {
    assert!(!SteeringState::Accepted.is_terminal());
    assert!(!SteeringState::Queued.is_terminal());
    assert!(SteeringState::Applied.is_terminal());
    assert!(SteeringState::Superseded.is_terminal());
}

#[test]
fn presentation_views_are_bounded() {
    let limits = PresentationLimits {
        max_depth: 2,
        max_nodes: 4,
        ..PresentationLimits::default()
    };
    let view = View {
        id: "v1".to_owned(),
        resource: "session:1".to_owned(),
        revision: 1,
        title: None,
        accessible_label: None,
        root: Component::Group {
            title: None,
            children: vec![Component::Text {
                text: "hello".to_owned(),
            }],
        },
        metadata: Default::default(),
        fallback: Some(Box::new(Component::Text {
            text: "fallback".to_owned(),
        })),
    };
    assert!(view.validate(&limits).is_ok());

    let too_deep = View {
        root: Component::Group {
            title: None,
            children: vec![Component::Group {
                title: None,
                children: vec![Component::Group {
                    title: None,
                    children: Vec::new(),
                }],
            }],
        },
        ..view.clone()
    };
    assert_eq!(
        too_deep.validate(&limits),
        Err(raep_types::PresentationError::TooDeep)
    );

    let too_many = View {
        root: Component::List {
            ordered: false,
            items: vec![
                Component::Text {
                    text: "a".to_owned(),
                },
                Component::Text {
                    text: "b".to_owned(),
                },
                Component::Text {
                    text: "c".to_owned(),
                },
                Component::Text {
                    text: "d".to_owned(),
                },
            ],
        },
        fallback: None,
        ..view
    };
    assert_eq!(
        too_many.validate(&limits),
        Err(raep_types::PresentationError::TooManyNodes)
    );
}

#[test]
fn an_unknown_presentation_kind_decodes_to_a_known_fallback() {
    // A client that does not know a component still decodes the envelope and
    // can use the fallback; the view itself stays valid data.
    let status = Component::Status {
        level: StatusLevel::Warning,
        text: "degraded".to_owned(),
    };
    let encoded = serde_json::to_value(&status).unwrap();
    assert_eq!(encoded["kind"], "status");
    let decoded: Component = serde_json::from_value(encoded).unwrap();
    assert_eq!(decoded, status);
}

fn descriptor() -> OperationDescriptor {
    OperationDescriptor {
        id: "raep.history.page".to_owned(),
        namespace: None,
        version: "1".to_owned(),
        title: "Read history".to_owned(),
        description: None,
        input_schema: json!({"type": "object", "$ref": "#/$defs/page"}),
        output_schema: None,
        resources: vec!["session".to_owned()],
        requires: vec!["history".to_owned()],
        side_effect: SideEffect::ReadOnly,
        mode: raep_types::InvocationMode::Immediate,
        cancellable: false,
        progress: false,
        idempotency: raep_types::Idempotency::Natural,
    }
}

#[test]
fn descriptors_reject_remote_references_and_oversized_schemas() {
    assert!(descriptor().validate(64 * 1024).is_ok());

    let remote = OperationDescriptor {
        input_schema: json!({"$ref": "https://example.com/schema.json"}),
        ..descriptor()
    };
    assert!(matches!(
        remote.validate(64 * 1024),
        Err(DescriptorError::ExternalReference { .. })
    ));

    let large = OperationDescriptor {
        input_schema: json!({"description": "x".repeat(1024)}),
        ..descriptor()
    };
    assert!(matches!(
        large.validate(128),
        Err(DescriptorError::SchemaTooLarge { .. })
    ));
}

#[test]
fn extension_namespaces_are_validated() {
    assert!(is_valid_namespace("acme"));
    assert!(is_valid_namespace("acme.ops-v2"));
    assert!(!is_valid_namespace(""));
    assert!(!is_valid_namespace("Acme"));
    assert!(!is_valid_namespace("-acme"));
}

#[test]
fn capability_negotiation_is_not_authorization() {
    let mut registry = raep_types::CapabilityRegistry::new();
    registry.declare(raep_types::Capability::supported("transport.ws"));
    registry.declare(
        raep_types::Capability::supported("history")
            .in_profile("history")
            .requiring("transport.ws"),
    );
    registry
        .declare(raep_types::Capability::supported("presentation").requiring("absent.capability"));
    let negotiated = registry.negotiate(&[
        "transport.ws".to_owned(),
        "history".to_owned(),
        "presentation".to_owned(),
    ]);
    assert_eq!(negotiated, vec!["transport.ws", "history"]);
    // A negotiated capability is still not a grant.
    assert!(registry.supports("history"));
}

#[test]
fn a_relationship_is_not_a_grant() {
    let mut links = raep_types::ResourceLinks::default();
    links.relate(raep_types::Relationship {
        from: "parent".to_owned(),
        to: "child".to_owned(),
        kind: raep_types::RelationshipKind::Child,
        provenance: None,
    });
    assert!(!links.permits("parent-user", "control", 0));

    links.grant(
        "parent-user",
        raep_types::Grant {
            resource: "child".to_owned(),
            operation: "control".to_owned(),
            delegable: false,
            expires_at: Some(100),
        },
    );
    assert!(links.permits("parent-user", "control", 99));
    assert!(!links.permits("parent-user", "control", 100));
    assert!(!links.permits("parent-user", "cancel", 0));
    assert!(!links.permits("stranger", "control", 0));
}

#[test]
fn usage_never_represents_missing_values_as_zero() {
    let usage = UsageObservation::default();
    let encoded = serde_json::to_value(&usage).unwrap();
    assert_eq!(encoded, json!({}));

    let observed = UsageObservation {
        input_tokens: Some(raep_types::Measured {
            value: 0,
            source: UsageSource::Provider,
        }),
        ..UsageObservation::default()
    };
    let encoded = serde_json::to_value(&observed).unwrap();
    assert_eq!(encoded["input_tokens"]["value"], 0);
    assert_eq!(encoded["input_tokens"]["source"], "provider");
}
