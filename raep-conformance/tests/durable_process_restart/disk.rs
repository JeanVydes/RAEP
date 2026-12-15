use super::*;

// Inspect without acquiring ownership: recovering here would hide a broken recovery path.
pub(super) fn verify_disk(root: &Path, stage: Stage) {
    let (high, work) = store(root).inspect(session().as_str()).unwrap();
    match stage {
        Stage::CloseCommitted => close::verify_receipt(root),
        Stage::CloseExpired => close::verify_retired(root),
        Stage::Reserved | Stage::Applied => {
            assert_eq!(high, 0);
            assert!(work.executions.is_empty());
            let [pending] = work.submissions.as_slice() else {
                panic!("lost reservation")
            };
            assert_eq!(pending.negotiated, host::initial_offer(stage));
            assert_eq!(pending.input, input("survive process termination"));
            assert_eq!(pending.key.invocation().as_str(), "stable-submit");
        }
        Stage::Committed | Stage::Running => {
            assert!(work.submissions.is_empty());
            let [run] = work.executions.as_slice() else {
                panic!("lost pending execution")
            };
            assert_eq!(run.execution_id, execution());
            assert_eq!(run.key.invocation().as_str(), "stable-submit");
            let cursor = run
                .cursor
                .as_ref()
                .map(raep_ports::ObservationCursor::as_str);
            if stage == Stage::Running {
                assert_eq!(run.last_lifecycle, Some(ExecutionLifecycle::Active));
                assert_eq!((high, cursor), (1, Some("host:running")));
            } else {
                assert!(run.last_lifecycle.is_none());
                assert_eq!((high, cursor), (0, None));
            }
        }
        Stage::ToolOpen | Stage::ToolApplied | Stage::ToolFinish => tool::verify_disk(root, stage),
        Stage::Recover | Stage::Resume => {
            assert_eq!(high, 2);
            assert!(work.submissions.is_empty() && work.executions.is_empty());
        }
    }
}
