//! Cargo flattens links into ordinary files in the published crate.
use std::{fs, path::Path};

pub(super) fn fixture(name: &str) -> String {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let text = fs::read_to_string(root.join("tests/data").join(name)).unwrap();
    // Git with core.symlinks=false checks out a link as its literal target.
    // Only recognize the known path; never follow a path supplied by a fixture.
    if text == format!("../../../{name}") {
        fs::read_to_string(root.join("..").join(name)).unwrap()
    } else {
        text
    }
}
