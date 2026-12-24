use raep_reference::*;
use serde_json::json;
#[test]
fn presentation_views_are_bounded() {
    let limits = PresentationLimits {
        max_depth: 2,
        max_nodes: 4,
        ..PresentationLimits::default()
    };
    let view = View {
        id: ViewId::generate(),
        resource: ResourceRef::Session(SessionId::generate()),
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
fn view_metadata_title_and_labels_are_bounded() {
    let limits = PresentationLimits {
        max_string_chars: 8,
        max_items: 2,
        ..PresentationLimits::default()
    };
    let mut view = View {
        id: ViewId::new("view").unwrap(),
        resource: ResourceRef::Session(SessionId::new("session").unwrap()),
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
        id: ViewId::generate(),
        resource: ResourceRef::Session(SessionId::generate()),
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
fn root_and_fallback_share_one_aggregate_node_budget() {
    let limits = PresentationLimits {
        max_nodes: 2,
        ..PresentationLimits::default()
    };
    let base = View {
        id: ViewId::generate(),
        resource: ResourceRef::Session(SessionId::generate()),
        revision: 1,
        title: None,
        accessible_label: None,
        root: Component::Text {
            text: "root".into(),
        },
        metadata: Default::default(),
        fallback: Some(Box::new(Component::Text {
            text: "fallback".into(),
        })),
    };
    assert!(base.validate(&limits).is_ok());
    let too_many = View {
        root: Component::Group {
            title: None,
            children: vec![Component::Text {
                text: "child".into(),
            }],
        },
        ..base
    };
    assert_eq!(
        too_many.validate(&limits),
        Err(PresentationError::TooManyNodes)
    );
}
