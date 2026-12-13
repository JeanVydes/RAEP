#![cfg(test)]
//! Check all schema references, including paths not reached by valid vectors.
mod data;

use jsonschema::{Draft, JSONSchema};
use raep_conformance::load_frame_vectors;
use serde_json::Value;

fn check_local(root: &Value, node: &Value) {
    match node {
        Value::Object(fields) => {
            for (key, item) in fields {
                if matches!(key.as_str(), "$ref" | "$dynamicRef" | "$recursiveRef") {
                    let path = item
                        .as_str()
                        .and_then(|s| s.strip_prefix('#'))
                        .expect("nonlocal reference");
                    assert!(root.pointer(path).is_some(), "unresolved reference {item}");
                }
                check_local(root, item);
            }
        }
        Value::Array(items) => items.iter().for_each(|item| check_local(root, item)),
        _ => {}
    }
}

#[test]
fn generated_schema_resolves_offline_and_agrees_with_both_vector_polarities() {
    let schema: Value = serde_json::from_str(&data::fixture("schemas.json")).unwrap();
    check_local(&schema, &schema);
    let validator = JSONSchema::options()
        .with_draft(Draft::Draft202012)
        .compile(&schema)
        .unwrap();
    let cases = load_frame_vectors(&data::fixture("vectors.json")).unwrap();
    assert!(cases.iter().any(|v| v.valid));
    assert!(cases.iter().any(|v| !v.valid));
    for vector in cases {
        assert_eq!(
            validator.is_valid(&vector.frame),
            vector.valid,
            "{}",
            vector.id
        );
    }
}
