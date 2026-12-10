//! Runtime composition: a runtime exposes only the capabilities it has.

use raep_conformance::reference_runtime::ReferenceRuntime;
use raep_ports::SessionAccess;
use raep_server::runtime::RuntimeCapabilities;

#[test]
fn a_runtime_without_a_capability_answers_unsupported() {
    // The composition exposes only what the runtime implements: an absent job
    // control is an explicit unsupported outcome, not a silent empty result.
    let mut runtime = RuntimeCapabilities::<ReferenceRuntime, (), (), (), (), ()> {
        sessions: Some(ReferenceRuntime::new()),
        ..RuntimeCapabilities::default()
    };
    assert_eq!(runtime.capability_names(), vec!["runtime.sessions"]);

    let absent = raep_server::runtime::with_capability::<u8, u8, _, std::convert::Infallible>(
        None,
        |value| Box::pin(async move { Ok(*value) }),
    );
    assert_eq!(futures_lite::future::block_on(absent).unwrap(), None);

    let present = raep_server::runtime::with_capability(
        runtime.sessions.as_mut(),
        |sessions: &mut ReferenceRuntime| {
            Box::pin(async move { sessions.create("reference").await })
        },
    );
    assert!(futures_lite::future::block_on(present).unwrap().is_some());
}
