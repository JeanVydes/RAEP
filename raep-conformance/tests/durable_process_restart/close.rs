//! Commit the exact Close receipt before the ordinary wire response.
use super::*;
use raep_reference::*;
#[path = "../support/ws.rs"]
#[allow(dead_code)]
mod ws;

pub(super) async fn send_close(addr: std::net::SocketAddr) {
    let mut client = ws::connect(addr).await;
    let id = client
        .send(ws::request(Request::Attach(ws::attach(
            SessionTarget::Existing(session()),
        ))))
        .await
        .unwrap();
    let Response::Attached(binding) = ws::response(&mut client, id).await else {
        panic!("controller binding required");
    };
    let id = client
        .send(ws::request(Request::Close(CloseRequest {
            attachment: binding.attachment,
            invocation: InvocationId::generate(),
        })))
        .await
        .unwrap();
    let _ = ws::response(&mut client, id).await;
}

#[test]
fn close_receipt_is_durable_before_reply() {
    let dir = std::env::temp_dir().join(format!("raep-close-{}", FrameId::generate().as_str()));
    fs::create_dir(&dir).unwrap();
    run(&dir, Stage::CloseCommitted);
    verify_disk(&dir, Stage::CloseCommitted);
    fs::remove_dir_all(dir).unwrap();
}

pub(super) fn verify_receipt(root: &Path) {
    let (key, fingerprint): (
        raep_core::OperationKey<ReferenceResource>,
        raep_core::Fingerprint,
    ) = serde_json::from_reader(fs::File::open(root.join("close-effect")).unwrap()).unwrap();
    let stored: serde_json::Value =
        serde_json::from_reader(fs::File::open(root.join("journal.json")).unwrap()).unwrap();
    let operations = stored["sessions"][session().as_str()]["operations"]
        .as_array()
        .unwrap();
    let key = serde_json::to_value(key).unwrap();
    let fingerprint = serde_json::to_value(fingerprint).unwrap();
    let mut matches = operations
        .iter()
        .filter(|op| op["key"] == key && op["fingerprint"] == fingerprint);
    let receipt = matches.next().unwrap();
    assert!(matches.next().is_none());
    assert!(!receipt["close"].is_null());
    assert_eq!(
        receipt["state"]["Terminal"]["outcome"],
        serde_json::to_value(Response::Closed(session())).unwrap()
    );
}

pub(super) async fn precommit_expired(
    host: &Host,
    ctx: &raep_ports::InvocationContext<ReferenceResource>,
    session: &SessionId,
) {
    use raep_ports::{CloseSettlement, DurableSessionJournal};
    let snapshot: serde_json::Value =
        serde_json::from_reader(fs::File::open(host.root.join("journal.json")).unwrap()).unwrap();
    let token = snapshot["leases"][session.as_str()]["fencing_token"]
        .as_u64()
        .unwrap();
    let before = fs::read(host.root.join("journal.json")).unwrap();
    assert!(host
        .close_journal
        .settle_closed(session, ctx.key(), ctx.fingerprint(), -1, token)
        .await
        .is_err());
    assert_eq!(fs::read(host.root.join("journal.json")).unwrap(), before);

    assert_eq!(
        host.close_journal
            .settle_closed(session, ctx.key(), ctx.fingerprint(), 1, token)
            .await
            .unwrap(),
        CloseSettlement::Confirmed
    );
}

pub(super) async fn expire_before_attach(host: &Host, addr: std::net::SocketAddr) {
    let mut controller = ws::connect(addr).await;
    let attach = || Request::Attach(ws::attach(SessionTarget::Existing(session())));
    let id = controller.send(ws::request(attach())).await.unwrap();
    let Response::Attached(binding) = ws::response(&mut controller, id).await else {
        panic!("controller binding required");
    };
    let mut observer = ws::connect(addr).await;
    let Request::Attach(mut observe) = attach() else {
        panic!("attach required");
    };
    observe.access = AttachAccess::Observe;
    let observe = Request::Attach(observe);
    let pending_id = observer.send(ws::request(observe.clone())).await.unwrap();
    host.attach_checked.notified().await;
    let close = Request::Close(CloseRequest {
        attachment: binding.attachment,
        invocation: InvocationId::generate(),
    });
    let id = controller.send(ws::request(close.clone())).await.unwrap();
    let Response::Rejected(error) = ws::response(&mut controller, id).await else {
        panic!("expired Close must not return a receipt");
    };
    assert_eq!(
        error.code,
        ErrorCode::Standard(StandardErrorCode::Indeterminate)
    );
    host.release_attach.notify_one();
    assert!(matches!(
        ws::response(&mut observer, pending_id).await,
        Response::Rejected(_)
    ));
    let id = observer.send(ws::request(observe)).await.unwrap();
    assert!(matches!(
        ws::response(&mut observer, id).await,
        Response::Rejected(_)
    ));
    let id = controller.send(ws::request(close)).await.unwrap();
    assert!(matches!(
        ws::response(&mut controller, id).await,
        Response::Rejected(_)
    ));
}

pub(super) fn verify_retired(root: &Path) {
    let (key, _): (
        raep_core::OperationKey<ReferenceResource>,
        raep_core::Fingerprint,
    ) = serde_json::from_reader(fs::File::open(root.join("close-effect")).unwrap()).unwrap();
    let stored: serde_json::Value =
        serde_json::from_reader(fs::File::open(root.join("journal.json")).unwrap()).unwrap();
    let key = serde_json::to_value(key).unwrap();
    assert!(stored["sessions"][session().as_str()]["operations"]
        .as_array()
        .unwrap()
        .iter()
        .all(|op| op["key"] != key));
}

#[test]
fn authoritative_close_expiry_denies_an_attach_that_saw_the_open_host() {
    let dir =
        std::env::temp_dir().join(format!("raep-close-race-{}", FrameId::generate().as_str()));
    fs::create_dir(&dir).unwrap();
    run(&dir, Stage::CloseExpired);
    verify_disk(&dir, Stage::CloseExpired);
    fs::remove_dir_all(dir).unwrap();
}

use raep_ports::{InvocationContext, RuntimeError};
pub(super) async fn host_close(
    host: &Host,
    ctx: &InvocationContext<ReferenceResource>,
    id: &SessionId,
) -> Result<(), RuntimeError> {
    if !matches!(host.stage, Stage::CloseCommitted | Stage::CloseExpired) || id != &session() {
        return Err(RuntimeError::Unsupported);
    }
    let file = std::fs::File::create_new(host.root.join("close-effect")).unwrap();
    serde_json::to_writer(&file, &(ctx.key(), ctx.fingerprint())).unwrap();
    file.sync_all().unwrap();
    if host.stage == Stage::CloseExpired {
        precommit_expired(host, ctx, id).await;
    }
    Ok(())
}

pub(super) async fn host_exists(host: &Host, id: &SessionId) -> Result<bool, RuntimeError> {
    let open = id == &session() && !host.root.join("close-effect").is_file();
    if host.stage == Stage::CloseExpired
        && host
            .exists_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            == 1
    {
        assert!(open, "attach must see the pre-close host state");
        host.attach_checked.notify_one();
        host.release_attach.notified().await;
    }
    Ok(open)
}
