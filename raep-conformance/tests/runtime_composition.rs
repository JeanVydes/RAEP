//! Runtime composition: a runtime exposes only the capabilities it has.

use raep_conformance::reference_runtime::ReferenceRuntime;
use raep_ports::SessionAccess;
use raep_server::runtime::RuntimeCapabilities;

#[test]
fn a_runtime_without_a_capability_answers_unsupported() {
    // The composition exposes only what the runtime implements: an absent job
    // control is an explicit unsupported outcome, not a silent empty result.
    let runtime = RuntimeCapabilities::<ReferenceRuntime, (), (), (), (), ()>::shared(
        Some(ReferenceRuntime::new()),
        None,
        None,
        None,
        None,
        None,
        None,
    );
    assert_eq!(runtime.capability_names(), vec!["runtime.sessions"]);

    let absent = raep_server::runtime::with_capability::<u8, u8, _, std::convert::Infallible>(
        None,
        |value| Box::pin(async move { Ok(*value) }),
    );
    assert_eq!(futures_lite::future::block_on(absent).unwrap(), None);

    let sessions = runtime.sessions.as_ref().unwrap();
    let created = futures_lite::future::block_on(sessions.create(
        "reference",
        "principal-operation-1",
        "fingerprint-1",
    ))
    .unwrap();
    let repeated = futures_lite::future::block_on(sessions.create(
        "reference",
        "principal-operation-1",
        "fingerprint-1",
    ))
    .unwrap();
    assert_eq!(created, repeated);
    assert!(futures_lite::future::block_on(sessions.create(
        "another-agent",
        "principal-operation-1",
        "fingerprint-1",
    ))
    .is_err());
    assert!(futures_lite::future::block_on(sessions.create(
        "reference",
        "principal-operation-1",
        "fingerprint-2",
    ))
    .is_err());
}
