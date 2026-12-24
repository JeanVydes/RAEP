//! Generate the normative JSON Schema and the protocol index without parsing Rust source.
use raep_reference::Frame;
use raep_types::{StandardCapability, StandardFrameKind, WIRE_VERSION};
use std::{env, fs, io, path::Path};

fn reference() -> String {
    let mut lines = vec![
        format!("# RAEP {WIRE_VERSION} wire reference"),
        String::new(),
        "<!-- Generated from the wire declarations. Do not edit. -->".into(),
        String::new(),
        "## Optional mechanisms".into(),
        String::new(),
        "An empty dependency cell requires only Core. Support is negotiated per connection.".into(),
        String::new(),
        "| Name | Requires | Semantics |".into(),
        "|---|---|---|".into(),
    ];
    for capability in StandardCapability::ALL {
        let requirements = capability
            .requires()
            .iter()
            .map(|dep| format!("`{}`", dep.as_str()))
            .collect::<Vec<_>>()
            .join(", ");
        lines.push(format!(
            "| `{}` | {} | {} |",
            capability.as_str(),
            requirements,
            capability.description()
        ));
    }
    lines.extend(["", "## Messages", "",
        "The mechanism column covers the frame itself. Nested actions still require negotiation and authorization.",
        "", "| Discriminator | Mechanism | Semantics |", "|---|---|---|"].map(String::from));
    for kind in StandardFrameKind::ALL {
        let mechanism = kind.capability().map_or("Core", StandardCapability::as_str);
        lines.push(format!(
            "| `{}` | {} | {} |",
            kind.as_str(),
            mechanism,
            kind.description()
        ));
    }
    lines.push(String::new());
    lines.join("\n")
}

fn main() -> io::Result<()> {
    let mut args = env::args().skip(1);
    let check = match (args.next().as_deref(), args.next()) {
        (Some("--check"), None) => true,
        (Some("--write"), None) => false,
        _ => return Err(io::Error::other("expected --write or --check")),
    };
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    let mut value = serde_json::to_value(schemars::schema_for!(Frame))?;
    if let Some(object) = value.as_object_mut() {
        object.insert(
            "$comment".into(),
            serde_json::json!(
                "Generated from raep_reference::ReferenceDomain. RAEP is domain-generic; generate the schema for your own Domain from raep_types::Frame<YourDomain>."
            ),
        );
    }
    let mut schema = serde_json::to_string_pretty(&value)?;
    schema.push('\n');
    for (artifact, content) in [
        ("schemas.json", schema),
        ("docs/frame-index.md", reference()),
    ] {
        let path = root.join(artifact);
        if check {
            if fs::read_to_string(path)? != content {
                return Err(io::Error::other(format!(
                    "stale generated artifact: {artifact}"
                )));
            }
        } else {
            fs::write(path, content)?;
        }
    }
    Ok(())
}
