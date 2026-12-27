#![cfg(test)]
//! End-to-end tests for the durable terminal observation ACK outbox:
//! - Crash between `journal.append()` and `acknowledge()` replays the ACK on recovery.
//! - Transient `acknowledge()` I/O failures are retried by `ObservationWorker`.
//! - Persistent `acknowledge()` failures keep the outbox entry across restart until confirmed.
//! - `clear_pending_ack` is idempotent.

#[path = "support/auth.rs"]
mod auth;
#[path = "support/carrier.rs"]
mod carrier;
#[path = "persistent_ack_outbox/harness.rs"]
mod harness;

use std::sync::Arc;
use std::time::Duration;

use harness::{
    connect_ws, create_session, exchange, nz, spawn_server, submit_and_wait_terminal, AckSpy,
    TempDir,
};
use raep_conformance::reference_runtime::ReferenceRuntime;
use raep_memory::PersistentJournal;
use raep_ports::{DurableSessionJournal, ObservationCursor};
use raep_reference::*;

async fn seed_terminal_without_ack(
    dir: &std::path::Path,
    session: &SessionId,
    exec: &ExecutionId,
    cursor: &ObservationCursor,
) {
    let journal = PersistentJournal::<ReferenceDomain>::open(dir, nz(16), nz(16)).unwrap();
    let lease = journal
        .acquire(session.as_str(), "crashed", 5_000)
        .await
        .unwrap();
    let tok = lease.fencing_token;
    let key = raep_core::OperationKey::new(
        Principal {
            subject: SubjectId::new("alice").unwrap(),
            tenant: None,
        },
        ResourceRef::Session(session.clone()),
        InvocationId::generate(),
    );
    let fp = raep_core::Fingerprint::new([9; 32]);
    let res = raep_ports::OperationReservation {
        allow_effect: true,
        session: session.clone(),
        key: key.clone(),
        fingerprint: fp.clone(),
        now_millis: 1,
        retention_millis: 60_000,
        intent: raep_ports::OperationIntent::Submission {
            input: Box::new(Message {
                id: MessageId::generate(),
                content: Content::new(vec![ContentPart::Text("crash".into())]).unwrap(),
            }),
            negotiated: CapabilitySet::new(),
        },
        retry_with_stable_key: false,
    };
    journal.reserve_operation(&res, tok).await.unwrap();
    let accepted = Response::Accepted(ExecutionAccepted {
        execution: exec.clone(),
    });
    journal
        .settle_operation(session, &key, &fp, &accepted, 1, tok)
        .await
        .unwrap();
    let pos = EventPosition {
        session: session.clone(),
        position: StreamPosition {
            stream: StreamId::generate(),
            sequence: Sequence::new(1).unwrap(),
        },
        request: Some(FrameId::generate()),
    };
    let done = Event::Execution(ExecutionObservationPayload {
        execution_id: exec.clone(),
        observation: ExecutionObservation::Lifecycle(ExecutionLifecycle::Settled {
            outcome: ExecutionOutcome::Cancelled,
        }),
    });
    let entry = raep_ports::JournalEntry {
        domain: ReferenceDomain::identity().unwrap(),
        envelope: Envelope::new(FrameId::generate(), 1, pos, done),
        operation: Some(key),
        cursor: Some(cursor.clone()),
    };
    journal.append(entry, tok).await.unwrap();
    journal.release(&lease).await.unwrap();
}

#[tokio::test]
async fn crash_between_append_and_ack_flushes_on_recovery_and_clear_is_idempotent() {
    let dir = TempDir::new("crash");
    let runtime = ReferenceRuntime::new();
    let session = create_session(&runtime).await;
    let exec = ExecutionId::new("exec-crash").unwrap();
    let cursor = ObservationCursor::new("c-term".to_owned()).unwrap();
    seed_terminal_without_ack(&dir.0, &session, &exec, &cursor).await;

    let journal =
        Arc::new(PersistentJournal::<ReferenceDomain>::open(&dir.0, nz(16), nz(16)).unwrap());
    let lease = journal
        .acquire(session.as_str(), "probe", 5_000)
        .await
        .unwrap();
    let pending = journal
        .pending_acks(session.as_str(), lease.fencing_token)
        .await
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].execution_id, exec);
    assert_eq!(pending[0].cursor, cursor);
    journal.release(&lease).await.unwrap();

    let spy = AckSpy::new(runtime, 0);
    let (addr, stop, task) = spawn_server(&spy, journal.clone(), 1_000).await;
    let mut client = connect_ws(addr).await;
    let resp = exchange(
        &mut client,
        Request::Attach(AttachRequest {
            target: SessionTarget::Existing(session.clone()),
            access: AttachAccess::Observe,
            invocation: InvocationId::generate(),
            after: None,
        }),
    )
    .await;
    assert!(matches!(resp, Response::Attached(_)), "got {resp:?}");
    assert_eq!(spy.terminal_acks(), vec![(exec.clone(), cursor.clone())]);

    client.shutdown().await.unwrap();
    drop(client);
    let _ = stop.send(());
    task.await.unwrap();
    drop(journal);
    tokio::time::sleep(Duration::from_millis(1_150)).await;

    let reopened = harness::reopen(&dir.0).await;
    let lease = reopened
        .acquire(session.as_str(), "verify", 5_000)
        .await
        .unwrap();
    assert!(reopened
        .pending_acks(session.as_str(), lease.fencing_token)
        .await
        .unwrap()
        .is_empty());
    reopened
        .clear_pending_ack(session.as_str(), &exec, &cursor, lease.fencing_token)
        .await
        .unwrap();
}

#[tokio::test]
async fn transient_and_persistent_ack_io_failures_retry_and_survive_restart() {
    let dir = TempDir::new("io-fail");
    let runtime = ReferenceRuntime::new();
    let journal =
        Arc::new(PersistentJournal::<ReferenceDomain>::open(&dir.0, nz(16), nz(16)).unwrap());
    let spy1 = AckSpy::new(runtime.clone(), 2);
    let (addr1, stop1, task1) = spawn_server(&spy1, journal, 5_000).await;
    let mut c1 = connect_ws(addr1).await;
    let Response::Attached(b1) = exchange(
        &mut c1,
        Request::Attach(AttachRequest {
            target: SessionTarget::Create(AgentId::new("demo").unwrap()),
            access: AttachAccess::AcquireController,
            invocation: InvocationId::generate(),
            after: None,
        }),
    )
    .await
    else {
        panic!("expected attach");
    };
    let exec1 = submit_and_wait_terminal(&mut c1, &b1.attachment).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(spy1.terminal_acks().len(), 1);
    assert_eq!(spy1.terminal_acks()[0].0, exec1);
    c1.shutdown().await.unwrap();
    drop(c1);
    let _ = stop1.send(());
    task1.await.unwrap();
    let journal = harness::reopen(&dir.0).await;
    let spy2 = AckSpy::new(runtime.clone(), 10);
    let (addr2, stop2, task2) = spawn_server(&spy2, journal, 1_000).await;
    let mut c2 = connect_ws(addr2).await;
    let resp2 = exchange(
        &mut c2,
        Request::Attach(AttachRequest {
            target: SessionTarget::Create(AgentId::new("demo").unwrap()),
            access: AttachAccess::AcquireController,
            invocation: InvocationId::generate(),
            after: None,
        }),
    )
    .await;
    let Response::Attached(b2) = resp2 else {
        panic!("expected attach, got {resp2:?}");
    };
    let exec2 = submit_and_wait_terminal(&mut c2, &b2.attachment).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(spy2.terminal_acks().is_empty());
    c2.shutdown().await.unwrap();
    drop(c2);
    let _ = stop2.send(());
    task2.await.unwrap();
    tokio::time::sleep(Duration::from_millis(1_150)).await;

    let journal = harness::reopen(&dir.0).await;
    let spy3 = AckSpy::new(runtime, 0);
    let (addr3, stop3, task3) = spawn_server(&spy3, journal, 1_000).await;
    let mut c3 = connect_ws(addr3).await;
    let resp = exchange(
        &mut c3,
        Request::Attach(AttachRequest {
            target: SessionTarget::Existing(b2.session.clone()),
            access: AttachAccess::Observe,
            invocation: InvocationId::generate(),
            after: None,
        }),
    )
    .await;
    assert!(matches!(resp, Response::Attached(_)), "got {resp:?}");
    assert_eq!(spy3.terminal_acks().len(), 1);
    assert_eq!(spy3.terminal_acks()[0].0, exec2);
    c3.shutdown().await.unwrap();
    drop(c3);
    let _ = stop3.send(());
    task3.await.unwrap();
    tokio::time::sleep(Duration::from_millis(1_150)).await;

    let reopened = harness::reopen(&dir.0).await;
    let lease = reopened
        .acquire(b2.session.as_str(), "done", 5_000)
        .await
        .unwrap();
    assert!(reopened
        .pending_acks(b2.session.as_str(), lease.fencing_token)
        .await
        .unwrap()
        .is_empty());
}
