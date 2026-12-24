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
