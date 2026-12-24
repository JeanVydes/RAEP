#![cfg(test)]
//! Lifecycle, activity, steering and usage observations.
#[path = "profiles/descriptors.rs"]
mod descriptors;
#[path = "profiles/view_decode.rs"]
mod view_decode;
#[path = "profiles/view_limits.rs"]
mod view_limits;

use raep_reference::*;
use serde_json::json;
#[test]
fn a_settled_execution_rejects_late_events() {
    let active = ExecutionLifecycle::Active;
    let settled = ExecutionLifecycle::Settled {
        outcome: ExecutionOutcome::Cancelled,
    };
    assert!(active.can_transition_to(&settled));
    assert!(!settled.can_transition_to(&active));
    assert!(settled.is_settled());
}

#[test]
fn activity_is_independent_of_lifecycle() {
    let mut activities = ActivitySet::default();
    let tool = Activity {
        kind: ActivityKind::ToolExecution,
        detail: Some("call-1".to_owned()),
    };
    activities.start(tool.clone());
    activities.start(tool.clone());
    assert_eq!(activities.active.len(), 1);
    assert!(activities.contains(&tool));
    // No lifecycle transition is needed or implied.
    activities.finish(&tool);
    assert!(activities.active.is_empty());
}

#[test]
fn steering_states_have_explicit_terminals() {
    assert!(!SteeringState::Accepted.is_terminal());
    assert!(!SteeringState::Deferred.is_terminal());
    assert!(SteeringState::Applied.is_terminal());
    assert!(SteeringState::Rejected.is_terminal());
}

#[test]
fn usage_never_represents_missing_values_as_zero() {
    let usage = UsageObservation::default();
    let encoded = serde_json::to_value(&usage).unwrap();
    assert_eq!(encoded, json!({}));

    let observed = UsageObservation {
        input_tokens: Some(Measured {
            value: 0,
            source: UsageSource::Provider,
        }),
        ..UsageObservation::default()
    };
    let encoded = serde_json::to_value(&observed).unwrap();
    assert_eq!(encoded["input_tokens"]["value"], 0);
    assert_eq!(encoded["input_tokens"]["source"], "provider");
}
