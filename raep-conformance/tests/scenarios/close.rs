//! Exact close receipts on the live WebSocket client.
use super::*;
use std::time::Duration;

#[tokio::test]
async fn close_receipt_is_replayed_without_reopening_the_session() {
    let host = ReferenceRuntime::new();
    let journal = std::sync::Arc::new(
        raep_memory::MemoryJournal::<ReferenceDomain>::with_capacity(8.try_into().unwrap()),
    );
    let mut config = ServerConfig::default();
    config.admission.receipt_retention = Duration::from_secs(1);
    let (addr, mut tasks) = serve_with_journal(&host, config, Some(journal)).await;
    let mut client = connect(addr).await;
    let binding = create(&mut client).await;
    let close = Request::Close(CloseRequest {
        attachment: binding.attachment,
        invocation: InvocationId::generate(),
    });
    let expected = Response::Closed(binding.session.clone());
    assert_eq!(call(&mut client, close.clone()).await, expected);
    assert_eq!(call(&mut client, close.clone()).await, expected);
    tokio::time::sleep(Duration::from_millis(1010)).await;
    for _ in 0..2 {
        let Response::Rejected(error) = call(&mut client, close.clone()).await else {
            panic!("expired close unexpectedly succeeded");
        };
        assert_eq!(
            error.code,
            ErrorCode::Standard(StandardErrorCode::InvalidPrecondition)
        );
    }
    let mut fresh = connect(addr).await;
    assert!(matches!(
        observe(&mut fresh, &binding.session).await,
        Response::Rejected(_)
    ));
    tasks.shutdown().await;
}
