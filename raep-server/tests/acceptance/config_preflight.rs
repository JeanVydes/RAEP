use super::*;

#[test]
fn config_preflight_matches_server_construction() {
    use raep_server::ConfigError::{Unrepresentable, ZeroDuration};

    let base = ServerConfig::default();
    let too_many = (tokio::sync::Semaphore::MAX_PERMITS + 1)
        .try_into()
        .unwrap();
    let mut cases = vec![(base.clone(), Ok(()))];
    let mut fractional = base.clone();
    fractional.admission.ownership_lease = Duration::from_micros(1_500);
    fractional.admission.receipt_retention = Duration::from_micros(1_500);
    cases.push((fractional, Ok(())));
    let mut short_lease = base.clone();
    short_lease.admission.ownership_lease = Duration::from_micros(999);
    cases.push((short_lease, Err(ZeroDuration)));
    let mut short_retention = base.clone();
    short_retention.admission.receipt_retention = Duration::ZERO;
    cases.push((short_retention, Err(ZeroDuration)));
    let mut lease_overflow = base.clone();
    lease_overflow.admission.ownership_lease = Duration::MAX;
    cases.push((lease_overflow, Err(Unrepresentable)));
    let mut retention_overflow = base.clone();
    retention_overflow.admission.receipt_retention = Duration::MAX;
    cases.push((retention_overflow, Err(Unrepresentable)));
    let mut effects = base.clone();
    effects.admission.effect_tasks = too_many;
    cases.push((effects, Err(Unrepresentable)));
    let mut observations = base;
    observations.admission.observation_tasks = too_many;
    cases.push((observations, Err(Unrepresentable)));

    for (config, expected) in cases {
        assert_eq!(config.validate(), expected);
        let host = Arc::new(Host::default());
        let runtime = RuntimeBinding::new(
            host.clone(),
            host.clone(),
            host.clone(),
            host.clone(),
            host.clone(),
            host,
            OperationRegistry::new(4, 4096, 4096),
        );
        assert_eq!(
            ProtocolServer::with_runtime(config, runtime).map(|_| ()),
            expected
        );
    }
}
