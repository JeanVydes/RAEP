use raep_types::{ExtensionContent, ExtensionName};
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Payload {
    alias: String,
}

#[test]
fn typed_round_trip_preserves_wire_payload() -> Result<(), Box<dyn std::error::Error>> {
    let name = ExtensionName::new("north.inference")?;
    let content = ExtensionContent::from_typed(
        name,
        &Payload {
            alias: "main".into(),
        },
    )?;
    assert_eq!(content.payload, serde_json::json!({"alias":"main"}));
    assert_eq!(
        content.decode_typed::<Payload>()?,
        Payload {
            alias: "main".into()
        }
    );
    Ok(())
}

#[test]
fn typed_decode_rejects_malformed_payload() -> Result<(), Box<dyn std::error::Error>> {
    let content = ExtensionContent {
        name: ExtensionName::new("north.inference")?,
        payload: serde_json::json!({"alias":12}),
    };
    assert!(content.decode_typed::<Payload>().is_err());
    Ok(())
}
