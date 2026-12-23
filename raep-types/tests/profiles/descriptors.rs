use raep_reference::*;
use serde_json::json;
fn descriptor() -> OperationDescriptor {
    OperationDescriptor {
        id: OperationContractId {
            name: "acme.page".parse().unwrap(),
            version: "1".parse().unwrap(),
        },
        scope: Scope::Standard(StandardScope::Observe),
        title: "Read history".to_owned(),
        description: None,
        input_schema: json!({"$defs": {"page": {"type": "object"}}, "$ref": "#/$defs/page"}),
        output_schema: json!({}),
        resources: vec![ResourceKind::Session],
        requires: CapabilitySet::new(),
        side_effect: SideEffect::ReadOnly,
        mode: raep_types::InvocationMode::Immediate,

        idempotency: raep_types::Idempotency::Natural,
    }
}

#[test]
fn a_protocol_relative_ref_is_rejected() {
    for reference in [
        "/properties/a",
        "//evil.example/x",
        "//evil.example/schema.json#/a",
    ] {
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
        output_schema: json!({"properties": {"a": {"items": {"$ref": "//evil.example/y"}}}}),
        ..descriptor()
    };
    assert!(matches!(
        nested.validate(64 * 1024),
        Err(DescriptorError::ExternalReference { .. })
    ));

    // Local fragments and pointers still pass.
    for reference in ["#/$defs/page", "#/properties/page"] {
        let descriptor = OperationDescriptor {
            input_schema: json!({
                "$ref": reference,
                "$defs": {"page": {"type": "object"}},
                "properties": {"page": {"type": "string"}}
            }),
            ..descriptor()
        };
        assert!(descriptor.validate(64 * 1024).is_ok(), "{reference}");
    }

    for reference in ["#", "#/$defs/missing"] {
        let unbounded = OperationDescriptor {
            input_schema: json!({"$ref": reference}),
            ..descriptor()
        };
        assert_eq!(
            unbounded.validate(64 * 1024),
            Err(DescriptorError::InvalidReference),
            "{reference} must not reach lazy expansion"
        );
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
