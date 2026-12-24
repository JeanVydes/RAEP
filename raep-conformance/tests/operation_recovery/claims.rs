use super::*;
use raep_ports::InteractionDenial;
use raep_reference::*;

const CASES: [&str; 3] = ["consumed", "ambiguous", "released"];

fn id() -> InteractionId {
    InteractionId::new("challenge").unwrap()
}
fn answer(case: &Case, invocation: &str) -> OperationReservation<ReferenceDomain> {
    let mut r = case.reservation.clone();
    r.key = OperationKey::<ReferenceResource>::new(
        r.key.principal().clone(),
        ResourceRef::Session(r.session.clone()),
        InvocationId::new(invocation).unwrap(),
    );
    r.intent = OperationIntent::RespondInteraction {
        interaction: id(),
        answer: Box::new(InteractionAnswer::Approval(ApprovalDecision::Approve)),
    };
    r.now_millis = 103;
    r
}
async fn settle(
    journal: &dyn DurableSessionJournal<ReferenceDomain>,
    r: &OperationReservation<ReferenceDomain>,
    receipt: &Response,
    token: u64,
) {
    journal
        .settle_operation(&r.session, &r.key, &r.fingerprint, receipt, 104, token)
        .await
        .unwrap();
}
fn event(case: &Case, n: u64, value: InteractionEvent) -> JournalEntry<ReferenceDomain> {
    case.entry(
        n,
        Event::Interaction(Observed {
            execution: case.execution.clone(),
            value,
        }),
    )
}

pub(super) async fn prepare(journal: &dyn DurableSessionJournal<ReferenceDomain>) {
    for name in CASES {
        let lease = journal.acquire(name, "before", 60_000).await.unwrap();
        let token = lease.fencing_token;
        let case = Case::open(journal, name, token).await;
        assert_eq!(
            journal
                .reserve_operation(&case.reservation, token)
                .await
                .unwrap(),
            DurableAdmission::Fresh
        );
        settle(journal, &case.reservation, &case.outcome(), token).await;
        journal
            .append(case.phase(1, ExecutionLifecycle::Active), token)
            .await
            .unwrap();
        let opened = InteractionOpened {
            id: id(),
            expires_at_ms: 1_000,
            request: InteractionRequest::Approval("continue?".into()),
        };
        journal
            .append(event(&case, 2, InteractionEvent::Opened(opened)), token)
            .await
            .unwrap();
        let r = answer(&case, "winner");
        let mut bad = answer(&case, "loser");
        bad.now_millis = 1000;
        assert_eq!(
            journal.reserve_operation(&bad, token).await.unwrap(),
            DurableAdmission::InteractionDenied(InteractionDenial::InvalidPrecondition)
        );
        assert_eq!(
            journal.reserve_operation(&r, token).await.unwrap(),
            DurableAdmission::Fresh
        );
        let other = answer(&case, "loser");
        assert_eq!(
            journal.reserve_operation(&other, token).await.unwrap(),
            DurableAdmission::InteractionDenied(InteractionDenial::Conflict)
        );
        if name == "consumed" {
            let wrong = Response::InteractionReceived(InteractionId::generate());
            assert!(journal
                .settle_operation(&r.session, &r.key, &r.fingerprint, &wrong, 104, token)
                .await
                .is_err());
            settle(journal, &r, &Response::InteractionReceived(id()), token).await;
        } else if name == "released" {
            let rejection = Response::Rejected(ProtocolError::new(
                ErrorCode::Standard(StandardErrorCode::Conflict),
                "host refused",
            ));
            settle(journal, &r, &rejection, token).await;
        }
        // Evict Opened without delivering a closing observation. In the
        // ambiguous case leave an outstanding claim across process loss.
        journal
            .append(case.result(3, case.contract.clone()), token)
            .await
            .unwrap();
        journal.release(&lease).await.unwrap();
    }
}
pub(super) async fn verify(journal: &dyn DurableSessionJournal<ReferenceDomain>) {
    for name in CASES {
        let lease = journal.acquire(name, "after", 60_000).await.unwrap();
        let token = lease.fencing_token;
        let case = Case::open(journal, name, token).await;
        let mut original = answer(&case, "winner");
        original.retry_with_stable_key = true;
        original.now_millis = 105;
        let prior = journal.reserve_operation(&original, token).await.unwrap();
        match name {
            "ambiguous" => assert_eq!(prior, DurableAdmission::Indeterminate),
            "consumed" => assert_eq!(
                prior,
                DurableAdmission::Replayed {
                    outcome: Box::new(Response::InteractionReceived(id()))
                }
            ),
            _ => assert!(matches!(
                prior,
                DurableAdmission::Replayed {
                    outcome
                } if matches!(*outcome, Response::Rejected(_))
            )),
        }
        let mut next = answer(&case, "loser");
        next.now_millis = 900; // prior terminal receipt may now expire
        let admission = journal.reserve_operation(&next, token).await.unwrap();
        if name == "released" {
            assert_eq!(admission, DurableAdmission::Fresh);
            // The terminal event wins against the definitive rejection.
            journal.append(case.completed(4), token).await.unwrap();
            settle(
                journal,
                &next,
                &Response::Rejected(ProtocolError::new(
                    ErrorCode::Standard(StandardErrorCode::Conflict),
                    "too late",
                )),
                token,
            )
            .await;
        } else {
            assert_eq!(
                admission,
                DurableAdmission::InteractionDenied(InteractionDenial::Conflict)
            );
            journal
                .append(event(&case, 4, InteractionEvent::Cancelled(id())), token)
                .await
                .unwrap();
        }
        assert_eq!(
            journal
                .reserve_operation(&answer(&case, "again"), token)
                .await
                .unwrap(),
            DurableAdmission::InteractionDenied(InteractionDenial::NotFound)
        );
        journal.release(&lease).await.unwrap();
    }
}

#[test]
fn challenge_state_outlives_receipts_and_volatile_replay() {
    let journal = MemoryJournal::<ReferenceDomain>::with_limits(
        NonZeroUsize::MIN,
        NonZeroUsize::new(4).unwrap(),
    );
    block_on(prepare(&journal));
    block_on(verify(&journal));
}

#[test]
fn concurrent_different_invocations_have_exactly_one_winner() {
    let journal = MemoryJournal::<ReferenceDomain>::with_limits(
        NonZeroUsize::MIN,
        NonZeroUsize::new(4).unwrap(),
    );
    block_on(prepare(&journal));
    let lease = block_on(journal.acquire("released", "race", 60_000)).unwrap();
    let token = lease.fencing_token;
    let case = block_on(Case::open(&journal, "released", token));
    let start = std::sync::Barrier::new(2);
    let attempt = |invocation: &str| {
        let r = answer(&case, invocation);
        start.wait();
        block_on(journal.reserve_operation(&r, token)).unwrap()
    };
    let (a, b) = std::thread::scope(|scope| {
        let first = scope.spawn(|| attempt("first"));
        let second = attempt("second");
        (first.join().unwrap(), second)
    });
    let denied = DurableAdmission::InteractionDenied(InteractionDenial::Conflict);
    assert!(
        (a == DurableAdmission::Fresh && b == denied)
            || (b == DurableAdmission::Fresh && a == denied)
    );
}
