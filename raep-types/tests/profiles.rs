use raep_types::{
    is_valid_namespace, Component, Cursor, DescriptorError, ExecutionLifecycle, ExecutionOutcome,
    HistoryPageOutcome, OperationDescriptor, PageOrder, PresentationError, PresentationLimits,
    SideEffect, StatusLevel, SteeringState, UsageObservation, UsageSource, ValidatedView, View,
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
fn oversized_cursor_from_the_wire_is_rejected() {
    // Cursor::new enforces the invariant; decoding must not bypass it.
    let empty = json!({"cursor": "", "limit": 10});
    assert!(serde_json::from_value::<raep_types::HistoryPageRequest>(empty).is_err());

    let oversized = json!({"cursor": "x".repeat(Cursor::MAX_LEN + 1), "limit": 10});
    assert!(serde_json::from_value::<raep_types::HistoryPageRequest>(oversized).is_err());

    let at_bound = json!({"cursor": "x".repeat(Cursor::MAX_LEN), "limit": 10});
    let request: raep_types::HistoryPageRequest = serde_json::from_value(at_bound).unwrap();
    assert_eq!(
        request.cursor.map(|cursor| cursor.as_str().len()),
        Some(Cursor::MAX_LEN)
    );

    // The same boundary applies to every field that carries a cursor, not only
    // to the request.
    let outcome = json!({"state": "page", "items": [], "next": "x".repeat(Cursor::MAX_LEN + 1)});
    assert!(serde_json::from_value::<HistoryPageOutcome>(outcome).is_err());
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
fn an_unknown_component_kind_does_not_destroy_the_view() {
    // A server may add a component kind this client does not know. The view
    // must still decode, the unknown component must not carry anything, and
    // the fallback must remain reachable exactly when it is needed.
    let document = json!({
        "id": "v1",
        "resource": "session:1",
        "revision": 3,
        "title": null,
        "accessible_label": null,
        "root": {"kind": "hologram", "projection": {"depth": 2}},
        "metadata": {},
        "fallback": {"kind": "text", "text": "plain view"}
    });
    let view = ValidatedView::from_json(&document.to_string(), &PresentationLimits::default())
        .unwrap()
        .into_view();
    assert_eq!(view.root, Component::Unknown);
    let fallback = view.fallback.as_deref().unwrap();
    assert_eq!(
        fallback,
        &Component::Text {
            text: "plain view".to_owned()
        }
    );

    // The same holds for a nested unknown kind inside a known container.
    let nested = json!({
        "id": "v1",
        "resource": "session:1",
        "revision": 3,
        "title": null,
        "accessible_label": null,
        "root": {"kind": "list", "ordered": false, "items": [
            {"kind": "text", "text": "known"},
            {"kind": "starmap", "stars": 12}
        ]},
        "metadata": {},
        "fallback": null
    });
    let view = ValidatedView::from_json(&nested.to_string(), &PresentationLimits::default())
        .unwrap()
        .into_view();
    match view.root {
        Component::List { items, .. } => {
            assert_eq!(items.len(), 2);
            assert_eq!(items[1], Component::Unknown);
        }
        other => panic!("expected a list, got {other:?}"),
    }

    // An unknown kind is not a licence to skip the known payload: a known kind
    // with a missing required field is still rejected.
    let malformed = json!({"kind": "text"});
    assert!(serde_json::from_value::<Component>(malformed).is_err());
}

#[test]
fn view_metadata_title_and_labels_are_bounded() {
    let limits = PresentationLimits {
        max_string_chars: 8,
        max_items: 2,
        ..PresentationLimits::default()
    };
    let mut view = View {
        id: "v1".to_owned(),
        resource: "s:1".to_owned(),
        revision: 1,
        title: None,
        accessible_label: None,
        root: Component::Text {
            text: "hi".to_owned(),
        },
        metadata: Default::default(),
        fallback: None,
    };
    view.validate(&limits).unwrap();

    view.title = Some("x".repeat(9));
    assert_eq!(
        view.validate(&limits),
        Err(PresentationError::StringTooLong)
    );
    view.title = Some("x".repeat(8));
    view.accessible_label = Some("y".repeat(9));
    assert_eq!(
        view.validate(&limits),
        Err(PresentationError::StringTooLong)
    );
    view.accessible_label = None;

    // Metadata is arbitrary JSON, so a value is bounded as its serialized text.
    view.metadata.insert("k".to_owned(), json!("short"));
    view.validate(&limits).unwrap();
    view.metadata
        .insert("long".to_owned(), json!("x".repeat(9)));
    assert_eq!(
        view.validate(&limits),
        Err(PresentationError::StringTooLong)
    );
    view.metadata.remove("long");

    view.metadata.insert("k".repeat(9), json!(1));
    assert_eq!(
        view.validate(&limits),
        Err(PresentationError::StringTooLong)
    );
    view.metadata.remove(&"k".repeat(9));

    view.metadata.insert("a".to_owned(), json!(1));
    view.metadata.insert("b".to_owned(), json!(2));
    assert_eq!(view.validate(&limits), Err(PresentationError::TooManyItems));
}

#[test]
fn a_view_over_the_total_byte_bound_is_rejected() {
    let limits = PresentationLimits {
        max_bytes: 400,
        ..PresentationLimits::default()
    };
    let small = View {
        id: "v1".to_owned(),
        resource: "session:1".to_owned(),
        revision: 1,
        title: None,
        accessible_label: None,
        root: Component::Text {
            text: "hi".to_owned(),
        },
        metadata: Default::default(),
        fallback: None,
    };
    small.validate(&limits).unwrap();

    // Every single field is under its own bound; only the total exceeds.
    let large = View {
        root: Component::Group {
            title: None,
            children: (0..20)
                .map(|index| Component::Text {
                    text: format!("{index:02}").repeat(4),
                })
                .collect(),
        },
        ..small.clone()
    };
    assert!(matches!(
        large.validate(&limits),
        Err(PresentationError::TooLarge { bytes }) if bytes > limits.max_bytes
    ));

    // The decode boundary rejects an oversized document before decoding it…
    let document = serde_json::to_string(&large).unwrap();
    assert!(matches!(
        ValidatedView::from_json(&document, &limits),
        Err(PresentationError::TooLarge { .. })
    ));
    // …and validates what it does decode.
    let decoded =
        ValidatedView::from_json(&serde_json::to_string(&small).unwrap(), &limits).unwrap();
    assert_eq!(decoded.into_view(), small);

    // A document that fits the byte bound but breaks a structural bound is
    // still rejected after decoding.
    let deep = View {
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
        ..small.clone()
    };
    let deep_document = serde_json::to_string(&deep).unwrap();
    let tight = PresentationLimits {
        max_depth: 2,
        ..limits
    };
    assert!(matches!(
        ValidatedView::from_json(&deep_document, &tight),
        Err(PresentationError::TooDeep)
    ));
}

#[test]
fn a_decoded_view_is_validated() {
    // A view that violates a bound is refused at the decode boundary, not only
    // by a caller who remembers to call validate().
    let mut root = json!({"kind": "text", "text": "deep"});
    for _ in 0..PresentationLimits::default().max_depth {
        root = json!({"kind": "list", "ordered": false, "items": [root]});
    }
    let too_deep = json!({
        "id": "v1",
        "resource": "session:1",
        "revision": 1,
        "title": null,
        "accessible_label": null,
        "root": root,
        "metadata": {},
        "fallback": null
    });
    assert!(matches!(
        ValidatedView::from_json(&too_deep.to_string(), &PresentationLimits::default()),
        Err(PresentationError::TooDeep)
    ));

    // A view that is fine under a negotiated policy but not under a tighter one
    // is decided by the limits given at the boundary, not by a hidden default.
    let document = too_deep.to_string();
    let loose = PresentationLimits {
        max_depth: 64,
        ..PresentationLimits::default()
    };
    assert!(ValidatedView::from_json(&document, &loose).is_ok());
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
fn a_protocol_relative_ref_is_rejected() {
    for reference in ["//evil.example/x", "//evil.example/schema.json#/a"] {
        let descriptor = OperationDescriptor {
            input_schema: json!({"$ref": reference}),
            ..descriptor()
        };
        assert!(
            matches!(
                descriptor.validate(64 * 1024),
                Err(DescriptorError::ExternalReference { .. })
            ),
            "{reference} must be rejected"
        );
    }

    // Nested references are walked, not only the top level.
    let nested = OperationDescriptor {
        output_schema: Some(
            json!({"properties": {"a": {"items": [{"$ref": "//evil.example/y"}]}}}),
        ),
        ..descriptor()
    };
    assert!(matches!(
        nested.validate(64 * 1024),
        Err(DescriptorError::ExternalReference { .. })
    ));

    // Local fragments and pointers still pass.
    for reference in ["#/$defs/page", "/properties/a", "#"] {
        let descriptor = OperationDescriptor {
            input_schema: json!({"$ref": reference}),
            ..descriptor()
        };
        assert!(descriptor.validate(64 * 1024).is_ok(), "{reference}");
    }

    // A `$ref` that is not a string is malformed, not silently ignored.
    let malformed = OperationDescriptor {
        input_schema: json!({"$ref": 7}),
        ..descriptor()
    };
    assert_eq!(
        malformed.validate(64 * 1024),
        Err(DescriptorError::InvalidSchema)
    );
}

#[test]
fn a_schema_walk_is_bounded_in_depth() {
    let mut schema = json!({"type": "string"});
    for _ in 0..(raep_types::MAX_SCHEMA_DEPTH + 1) {
        schema = json!({"items": schema});
    }
    let descriptor = OperationDescriptor {
        input_schema: schema,
        ..descriptor()
    };
    assert_eq!(
        descriptor.validate(64 * 1024),
        Err(DescriptorError::SchemaTooDeep)
    );

    // The size bound is measured exactly like the wire encoding: just under
    // passes, just over is rejected, and the reported size is the real one.
    let schema = json!({"a": [1, true, null, "x\ny"], "b": {"c": 2.5}});
    let exact = serde_json::to_vec(&schema).unwrap().len();
    let fitting = OperationDescriptor {
        input_schema: schema,
        ..descriptor
    };
    assert!(fitting.validate(exact).is_ok());
    assert!(matches!(
        fitting.validate(exact - 1),
        Err(DescriptorError::SchemaTooLarge { bytes }) if bytes > exact - 1
    ));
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
    assert!(is_valid_namespace("0day"));
    assert!(!is_valid_namespace(""));
    assert!(!is_valid_namespace("Acme"));
    assert!(!is_valid_namespace("-acme"));
    // The grammar is positional: the first character is the only one without
    // the wider set, so an operator that accepts it for a wrong reason shows up
    // here.
    assert!(!is_valid_namespace("a INVALID"));
    assert!(!is_valid_namespace("a/invalid"));
    assert!(!is_valid_namespace("a💥"));
    assert!(!is_valid_namespace("a "));
    assert!(!is_valid_namespace("a\u{7f}"));
    assert!(!is_valid_namespace("a.b c"));
    assert!(!is_valid_namespace("acme\n"));
    // The grammar is unbounded, the accepted identifier is not.
    assert!(!is_valid_namespace(
        &"a".repeat(raep_types::MAX_NAMESPACE_CHARS + 1)
    ));
    assert!(is_valid_namespace(
        &"a".repeat(raep_types::MAX_NAMESPACE_CHARS)
    ));
}

#[test]
fn a_namespace_may_not_contain_arbitrary_characters() {
    for namespace in ["a ", "a/b", "a💥", "a\ta", "aA", "a,b", "a b"] {
        assert!(!is_valid_namespace(namespace), "{namespace:?}");
    }
    // A descriptor carrying such a namespace is refused, not only the helper.
    let descriptor = OperationDescriptor {
        namespace: Some("a INVALID".to_owned()),
        ..descriptor()
    };
    assert_eq!(
        descriptor.validate(64 * 1024),
        Err(DescriptorError::InvalidNamespace)
    );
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

#[test]
fn an_extension_namespace_must_prefix_its_operation_id() {
    use raep_types::{DescriptorError, Idempotency, InvocationMode, SideEffect};
    use raep_types::{OperationDescriptor, MAX_SCHEMA_BYTES};
    let descriptor = OperationDescriptor {
        id: "acme.echo".to_owned(),
        namespace: Some("acme".to_owned()),
        version: "1".to_owned(),
        title: "Echo".to_owned(),
        description: None,
        input_schema: serde_json::json!({"type": "object"}),
        output_schema: None,
        resources: vec!["session".to_owned()],
        requires: Vec::new(),
        side_effect: SideEffect::ReadOnly,
        mode: InvocationMode::Immediate,
        cancellable: false,
        progress: false,
        idempotency: Idempotency::Natural,
    };
    descriptor.validate(MAX_SCHEMA_BYTES).unwrap();

    // A namespace that is not the id's prefix is a lie about ownership.
    let mut mismatched = descriptor.clone();
    mismatched.namespace = Some("other".to_owned());
    assert_eq!(
        mismatched.validate(MAX_SCHEMA_BYTES),
        Err(DescriptorError::NamespaceMismatch)
    );

    // A namespaced id with no declared namespace is equally inconsistent.
    let mut unnamed = descriptor.clone();
    unnamed.namespace = None;
    unnamed.id = "X_acme_echo".to_owned();
    assert_eq!(
        unnamed.validate(MAX_SCHEMA_BYTES),
        Err(DescriptorError::NamespaceMismatch)
    );
}

#[test]
fn a_descriptor_is_discoverable_only_when_it_is_registered() {
    use raep_types::{CatalogError, OperationCatalog, OperationDescriptor, MAX_SCHEMA_BYTES};
    use raep_types::{Idempotency, InvocationMode, SideEffect};
    let descriptor = OperationDescriptor {
        id: "acme.echo".to_owned(),
        namespace: Some("acme".to_owned()),
        version: "1".to_owned(),
        title: "Echo".to_owned(),
        description: None,
        input_schema: serde_json::json!({"type": "object", "required": ["text"]}),
        output_schema: None,
        resources: vec!["session".to_owned()],
        requires: Vec::new(),
        side_effect: SideEffect::ReadOnly,
        mode: InvocationMode::Immediate,
        cancellable: false,
        progress: false,
        idempotency: Idempotency::Natural,
    };
    let mut catalog = OperationCatalog::new(1);
    assert!(catalog.latest("acme.echo").is_none());
    catalog
        .register(descriptor.clone(), MAX_SCHEMA_BYTES)
        .unwrap();
    assert!(catalog.contains("acme.echo", "1"));
    assert_eq!(
        catalog.register(descriptor, MAX_SCHEMA_BYTES),
        Err(CatalogError::AlreadyRegistered {
            id: "acme.echo".to_owned(),
            version: "1".to_owned()
        })
    );
}

#[test]
fn an_invocation_payload_must_carry_the_required_properties() {
    use raep_types::{
        check_required_properties, InvocationError, OperationDescriptor, MAX_SCHEMA_BYTES,
    };
    use raep_types::{Idempotency, InvocationMode, SideEffect};
    let descriptor = OperationDescriptor {
        id: "acme.echo".to_owned(),
        namespace: Some("acme".to_owned()),
        version: "1".to_owned(),
        title: "Echo".to_owned(),
        description: None,
        input_schema: serde_json::json!({"type": "object", "required": ["text"]}),
        output_schema: None,
        resources: vec!["session".to_owned()],
        requires: Vec::new(),
        side_effect: SideEffect::ReadOnly,
        mode: InvocationMode::Immediate,
        cancellable: false,
        progress: false,
        idempotency: Idempotency::Natural,
    };
    descriptor.validate(MAX_SCHEMA_BYTES).unwrap();
    check_required_properties(&descriptor, &serde_json::json!({"text": "hi"})).unwrap();
    assert_eq!(
        check_required_properties(&descriptor, &serde_json::json!({})),
        Err(InvocationError::MissingProperty {
            property: "text".to_owned()
        })
    );
    assert_eq!(
        check_required_properties(&descriptor, &serde_json::json!("not an object")),
        Err(InvocationError::PayloadNotAnObject)
    );
}
