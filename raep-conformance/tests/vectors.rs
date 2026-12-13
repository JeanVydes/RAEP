#![cfg(test)]
//! Compare the independent JSON corpus with the actual transport boundary.
mod data;

use raep_conformance::load_frame_vectors;
use raep_types::{Frame, StandardFrameKind};
use std::collections::BTreeSet;

#[test]
fn malformed_frames_are_not_normalized_and_valid_frames_round_trip() {
    let mut ids = BTreeSet::new();
    let mut families = BTreeSet::new();
    for case in load_frame_vectors(&data::fixture("vectors.json")).unwrap() {
        assert!(ids.insert(case.id.clone()) && !case.id.is_empty());
        let parsed = serde_json::from_value::<Frame>(case.frame.clone());
        assert_eq!(parsed.is_ok(), case.valid, "{}: {parsed:?}", case.id);
        if let Ok(frame) = parsed {
            families.insert(serde_json::to_string(&frame.frame_kind().direction()).unwrap());
            assert_eq!(
                serde_json::to_value(frame).unwrap(),
                case.frame,
                "{}",
                case.id
            );
        }
    }
    let required = StandardFrameKind::ALL
        .iter()
        .map(|kind| serde_json::to_string(&kind.direction()).unwrap())
        .collect::<BTreeSet<_>>();
    assert_eq!(
        families, required,
        "every message family needs a valid example"
    );
}
