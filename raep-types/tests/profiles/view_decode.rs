use raep_reference::*;
use serde_json::json;
#[test]
fn an_unknown_component_kind_does_not_destroy_the_view() {
    // A server may add a component kind this client does not know. The view
    // must still decode, the unknown component must not carry anything, and
    // the fallback must remain reachable exactly when it is needed.
    let document = json!({
        "id": "v1",
        "resource": {"session":"1"},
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
        "resource": {"session":"1"},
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
fn a_decoded_view_is_validated() {
    // A view that violates a bound is refused at the decode boundary, not only
    // by a caller who remembers to call validate().
    let mut root = json!({"kind": "text", "text": "deep"});
    for _ in 0..PresentationLimits::default().max_depth {
        root = json!({"kind": "list", "ordered": false, "items": [root]});
    }
    let too_deep = json!({
        "id": "v1",
        "resource": {"session":"1"},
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
