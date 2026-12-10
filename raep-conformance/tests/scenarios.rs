use raep_conformance::scenarios::{run, Expectation, Scenario, ScenarioResult, Step};
use raep_types::StandardFrameType;

fn scenario(id: &str, steps: Vec<Step>) -> Scenario {
    Scenario {
        id: id.to_owned(),
        title: id.to_owned(),
        requires: None,
        steps,
    }
}

fn expect(id: &str, expectation: Expectation) -> Step {
    Step::Expect(Box::leak(id.to_owned().into_boxed_str()), expectation)
}

#[test]
fn replay_is_bounded_and_ordered() {
    let result = run(&scenario(
        "replay-order",
        vec![
            Step::RegisterConsumer("c1".to_owned()),
            Step::Publish(StandardFrameType::SessionState),
            Step::Publish(StandardFrameType::SessionState),
            Step::Replay(0),
            expect("two events replay", Expectation::ReplayLen(2)),
        ],
    ))
    .unwrap();
    assert_eq!(result, ScenarioResult::Pass);
}

#[test]
fn multi_observer_acknowledgement_preserves_replay() {
    let result = run(&scenario(
        "multi-observer-ack",
        vec![
            Step::RegisterConsumer("fast".to_owned()),
            Step::RegisterConsumer("slow".to_owned()),
            Step::Publish(StandardFrameType::SessionState),
            Step::Publish(StandardFrameType::SessionState),
            Step::Acknowledge("fast".to_owned(), 2),
            // The slow observer still needs both events.
            expect(
                "retention is not destroyed by one ack",
                Expectation::FirstRetained(Some(1)),
            ),
            Step::Acknowledge("slow".to_owned(), 2),
            expect("all acknowledged", Expectation::FirstRetained(None)),
        ],
    ))
    .unwrap();
    assert_eq!(result, ScenarioResult::Pass);
}

#[test]
fn a_retried_operation_is_admitted_once() {
    // Sequential duplicates at the component level; genuine concurrency is
    // covered by raep-core's registry tests and the black-box carrier tests.
    let result = run(&scenario(
        "idempotent-admission",
        vec![
            Step::Admit("principal-a".to_owned()),
            Step::Admit("principal-a".to_owned()),
            expect("the second is a duplicate", Expectation::Duplicate),
            Step::Settle,
            Step::Admit("principal-a".to_owned()),
            expect("the settled outcome replays", Expectation::Replayed),
        ],
    ))
    .unwrap();
    assert_eq!(result, ScenarioResult::Pass);
}

#[test]
fn a_takeover_is_reserved_before_it_is_granted() {
    let result = run(&scenario(
        "controller-takeover",
        vec![
            Step::ReserveController("a1".to_owned()),
            expect(
                "the first attachment controls",
                Expectation::Controller(Some("a1".to_owned())),
            ),
            Step::ReserveController("a2".to_owned()),
            expect(
                "the takeover replaced the controller",
                Expectation::Controller(Some("a2".to_owned())),
            ),
            Step::CancelControllerReservation("a3".to_owned()),
            expect(
                "a cancelled takeover changes nothing",
                Expectation::Controller(Some("a2".to_owned())),
            ),
        ],
    ))
    .unwrap();
    assert_eq!(result, ScenarioResult::Pass);
}

#[test]
fn the_reference_runtime_produces_observable_work() {
    let result = run(&scenario(
        "reference-runtime",
        vec![
            Step::Submit("hello".to_owned()),
            Step::Observe,
            expect(
                "first observation is a state",
                Expectation::Observed("state"),
            ),
            Step::Observe,
            expect("then a delta", Expectation::Observed("delta")),
            Step::Observe,
            expect("then a tool notice", Expectation::Observed("tool")),
            Step::Observe,
            expect("then a delta", Expectation::Observed("delta")),
            Step::Observe,
            expect("then settlement", Expectation::Observed("settled")),
        ],
    ))
    .unwrap();
    assert_eq!(result, ScenarioResult::Pass);
}

#[test]
fn an_extension_operation_is_admitted_without_core_changes() {
    let result = run(&scenario(
        "extension-admission",
        vec![
            Step::AdmitExtension("X_acme_ops_v1".to_owned()),
            Step::AdmitExtension("X_acme_ops_v1".to_owned()),
            expect("a retried extension is a duplicate", Expectation::Duplicate),
            Step::Settle,
            Step::AdmitExtension("X_acme_ops_v1".to_owned()),
            expect("its outcome replays", Expectation::Replayed),
        ],
    ))
    .unwrap();
    assert_eq!(result, ScenarioResult::Pass);
}

#[test]
fn a_scenario_skips_when_the_capability_is_not_advertised() {
    let mut scenario = scenario("skipped", Vec::new());
    scenario.requires = Some("federation".to_owned());
    assert_eq!(
        run(&scenario).unwrap(),
        ScenarioResult::Skip {
            requires: "federation".to_owned()
        }
    );
}

#[test]
fn a_failed_expectation_is_reported_not_hidden() {
    let result = run(&scenario(
        "failing",
        vec![expect("nothing was replayed", Expectation::ReplayLen(3))],
    ))
    .unwrap();
    assert!(matches!(result, ScenarioResult::Fail { .. }));
}
