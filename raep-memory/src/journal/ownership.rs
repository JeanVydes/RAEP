use super::*;
fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}

pub(super) fn ensure_fence<D: Domain>(
    state: &State<D>,
    resource: &str,
    token: u64,
) -> Result<(), DurableStorageError> {
    let valid = state.leases.get(resource).is_some_and(|lease| {
        lease.fencing_token == token && lease.expires_at_millis > now_millis()
    });
    if valid {
        Ok(())
    } else {
        Err(DurableStorageError::StaleOwner {
            fencing_token: token,
        })
    }
}

impl<D: Domain> State<D> {
    pub(super) fn acquire(
        &mut self,
        resource: &str,
        owner: &str,
        ttl_millis: i64,
    ) -> Result<OwnershipLease, DurableStorageError> {
        if ttl_millis <= 0 || owner.is_empty() {
            return Err(DurableStorageError::Backend(
                "owner and positive lease duration are required".to_owned(),
            ));
        }
        let now = now_millis();
        let expires_at_millis = now
            .checked_add(ttl_millis)
            .ok_or_else(|| DurableStorageError::Backend("lease deadline overflow".to_owned()))?;

        if let Some(current) = self.leases.get(resource) {
            if current.expires_at_millis > now && current.owner != owner {
                return Err(DurableStorageError::LeaseHeld);
            }
            if current.expires_at_millis > now && current.owner == owner {
                let mut renewed = current.clone();
                renewed.expires_at_millis = expires_at_millis;
                self.leases.insert(resource.to_owned(), renewed.clone());
                return Ok(renewed);
            }
        }
        self.next_fence = self.next_fence.checked_add(1).ok_or_else(|| {
            DurableStorageError::Integrity("fencing token space exhausted".to_owned())
        })?;
        let lease = OwnershipLease {
            resource: resource.to_owned(),
            owner: owner.to_owned(),
            fencing_token: self.next_fence,
            expires_at_millis,
        };
        self.leases.insert(resource.to_owned(), lease.clone());
        Ok(lease)
    }
}
