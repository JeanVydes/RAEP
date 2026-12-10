//! Validates the repository's official schemas and vectors exactly as the
//! published contract requires, without a Python dependency.
//!
//! This is the Rust equivalent of `validate.py`: every vector's expected
//! validity must match what the frame schema accepts, and every scenario must
//! satisfy the scenario schema.

use raep_conformance::{load_frame_vectors, SchemaRegistry};
use serde_json::Value;

const VECTORS: &str = include_str!("../../vectors.json");
const SCHEMAS: &str = include_str!("../../schemas.json");

#[test]
fn every_frame_vector_matches_its_declared_validity() {
    let registry = SchemaRegistry::from_document(SCHEMAS).unwrap();
    let mut checked = 0;
    for vector in load_frame_vectors(VECTORS).unwrap() {
        let accepted = registry.validate_frame(&vector.frame).is_ok();
        assert_eq!(
            accepted, vector.valid,
            "{}: schema accepted = {accepted}, vector says {}",
            vector.id, vector.valid
        );
        checked += 1;
    }
    assert!(checked > 0, "the vector document has no frames");
}

#[test]
fn every_scenario_satisfies_the_scenario_schema() {
    let registry = SchemaRegistry::from_document(SCHEMAS).unwrap();
    let document: Value = serde_json::from_str(VECTORS).unwrap();
    let scenarios = document["scenarios"].as_array().unwrap();
    assert!(!scenarios.is_empty());
    for scenario in scenarios {
        registry
            .validate_by_id_public(
                "https://raep.vyde.dev/v1/payloads/conformance_scenario.json",
                scenario,
            )
            .unwrap_or_else(|errors| panic!("{:?}: {errors:?}", scenario.get("id")));
    }
}

#[test]
fn no_schema_reference_resolves_remotely() {
    // Every `$ref` in the schema document is either a local fragment or an
    // absolute `$id` present in the same document, so validation never needs
    // the network.
    let schemas: Vec<Value> = serde_json::from_str(SCHEMAS).unwrap();
    let ids: std::collections::HashSet<&str> = schemas
        .iter()
        .filter_map(|schema| schema["$id"].as_str())
        .collect();
    fn walk<'a>(
        value: &'a Value,
        ids: &std::collections::HashSet<&'a str>,
        failures: &mut Vec<String>,
    ) {
        match value {
            Value::Object(map) => {
                if let Some(Value::String(reference)) = map.get("$ref") {
                    if !reference.starts_with('#') && !ids.contains(reference.as_str()) {
                        failures.push(reference.clone());
                    }
                }
                for value in map.values() {
                    walk(value, ids, failures);
                }
            }
            Value::Array(items) => {
                for item in items {
                    walk(item, ids, failures);
                }
            }
            _ => {}
        }
    }
    let mut failures = Vec::new();
    for schema in &schemas {
        walk(schema, &ids, &mut failures);
    }
    assert!(failures.is_empty(), "unresolved references: {failures:?}");
}
