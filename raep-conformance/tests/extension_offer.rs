//! Host extension content offers: composition support without inventing
//! an invocable operation contract.

use raep_conformance::reference_runtime::{operations, ReferenceRuntime};
use raep_types::{AdvertisedCapability, ExtensionName};

#[test]
fn host_extension_content_offers_without_an_operation_contract() {
    let host = ReferenceRuntime::new();
    let ops = operations::registry(host.clone()).unwrap();
    let before = ops.descriptors().count();
    let name = ExtensionName::new("north.inference").unwrap();
    let binding = host
        .bind_operations(ops)
        .with_extension_offer(name.clone())
        .with_extension_offer(name.clone());
    let caps = binding.capabilities();
    assert!(caps.contains_extension(&name));
    assert_eq!(
        caps.advertised()
            .iter()
            .filter(|c| matches!(c, AdvertisedCapability::Extension(n) if n == &name))
            .count(),
        1
    );
    // Offering content support invents no invocable contract in discovery.
    assert_eq!(binding.operations().descriptors().count(), before);
}
