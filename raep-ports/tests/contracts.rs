#![cfg(test)]
#[test]
fn runtime_errors_distinguish_retryable_failures_from_unknown_outcomes() {
    use raep_ports::{Recovery, RuntimeError};
    assert!(!RuntimeError::Unsupported.is_retryable());
    assert_eq!(RuntimeError::Unsupported.recovery(), Recovery::DoNotRetry);
    // An unknown outcome is never retried blindly: its effects may already
    // have happened. The caller reconciles first.
    let unknown = RuntimeError::OutcomeUnknown {
        message: "connection lost".to_owned(),
    };
    assert!(!unknown.is_retryable());
    assert_eq!(unknown.recovery(), Recovery::Reconcile);
    let transient = RuntimeError::Failed {
        message: "backend hiccup".to_owned(),
        retryable: true,
    };
    assert!(transient.is_retryable());
    assert_eq!(transient.recovery(), Recovery::Retry);
    assert!(!RuntimeError::Conflict {
        reason: "turn active".to_owned()
    }
    .is_retryable());
}

#[test]
fn retained_result_errors_round_trip_on_host_codecs() {
    use raep_ports::{RetainedResultState, RuntimeError};
    for (state, label, display) in [
        (
            RetainedResultState::Pending,
            "Pending",
            "retained result unavailable: pending",
        ),
        (
            RetainedResultState::Expired,
            "Expired",
            "retained result unavailable: expired",
        ),
        (
            RetainedResultState::Failed,
            "Failed",
            "retained result unavailable: failed",
        ),
        (
            RetainedResultState::Cancelled,
            "Cancelled",
            "retained result unavailable: cancelled",
        ),
        (
            RetainedResultState::Indeterminate,
            "Indeterminate",
            "retained result unavailable: indeterminate",
        ),
        (
            RetainedResultState::NotRetained,
            "NotRetained",
            "retained result unavailable: not retained",
        ),
    ] {
        let error = RuntimeError::ResultUnavailable { state };
        assert_eq!(error.to_string(), display);
        let encoded = serde_json::to_value(&error).unwrap();
        assert_eq!(
            encoded,
            serde_json::json!({ "ResultUnavailable": { "state": label } })
        );
        assert_eq!(
            serde_json::from_value::<RuntimeError>(encoded).unwrap(),
            error
        );
    }
}

#[test]
fn only_authoritative_lifecycle_observations_are_terminal() {
    use raep_types::ExecutionObservation;
    use raep_types::{ExecutionLifecycle, ExecutionOutcome};

    let active = ExecutionObservation::<()>::Lifecycle(ExecutionLifecycle::Active);
    assert!(!active.is_terminal());

    let settled = ExecutionObservation::<()>::Lifecycle(ExecutionLifecycle::Settled {
        outcome: ExecutionOutcome::Completed { stop_reason: None },
    });
    assert!(settled.is_terminal());

    // An opaque runtime state never acquires terminal authority.
    let unknown = ExecutionObservation::<()>::UnknownState {
        state: "COMPLETED".to_owned(),
    };
    assert!(!unknown.is_terminal());
}

#[test]
fn observation_checkpoints_validate_on_construction_and_recovery() {
    use raep_ports::ObservationCursor;
    assert!(ObservationCursor::new(String::new()).is_err());
    assert!(serde_json::from_str::<ObservationCursor>(r#""""#).is_err());
    let checkpoint = ObservationCursor::new("opaque:execution/13".into()).unwrap();
    let encoded = serde_json::to_vec(&checkpoint).unwrap();
    assert_eq!(
        serde_json::from_slice::<ObservationCursor>(&encoded).unwrap(),
        checkpoint
    );
    assert!(ObservationCursor::new("x".repeat(4097)).is_err());
}
