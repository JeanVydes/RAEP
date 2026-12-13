#![cfg(test)]
//! Attachment authority: reservations are bound to one transition.

use raep_server::attachments::{AttachmentError, AttachmentSet};
use raep_types::{AttachMode, AttachmentId, Principal, SubjectId};

fn id(name: &str) -> AttachmentId {
    AttachmentId::new(name).unwrap()
}

fn controller(set: &mut AttachmentSet, name: &str) -> AttachmentId {
    let attachment = id(name);
    let mut reservation = set
        .reserve_controller(attachment.clone(), principal("alice"), true)
        .unwrap();
    set.grant(&mut reservation).unwrap();
    attachment
}

#[test]
fn a_stale_reservation_cannot_grant_a_newer_transition() {
    let mut set = AttachmentSet::new(4);
    let first = id("a1");
    // Reserve, then keep the reservation while it is cancelled.
    let stale = set
        .reserve_controller(first.clone(), principal("alice"), true)
        .unwrap();
    set.cancel(stale.clone());
    // A second reservation reuses the same attachment id.
    let mut fresh = set
        .reserve_controller(first.clone(), principal("alice"), true)
        .unwrap();
    // The old reservation must not commit the new transition.
    let mut stale = stale;
    assert_eq!(
        set.grant(&mut stale),
        Err(AttachmentError::StaleReservation)
    );
    set.grant(&mut fresh).unwrap();
    assert!(set.holds_control(&first));
}

#[test]
fn stale_connection_cleanup_cannot_remove_a_replacement_generation() {
    let mut set = AttachmentSet::new(2);
    let id = AttachmentId::new("same-attachment").unwrap();
    set.attach_observer(id.clone(), principal("alice")).unwrap();
    let old_generation = set
        .generation_for(&id, &principal("alice"), &AttachMode::Observer)
        .unwrap();
    set.detach(&id);
    set.attach_observer(id.clone(), principal("alice")).unwrap();
    let new_generation = set
        .generation_for(&id, &principal("alice"), &AttachMode::Observer)
        .unwrap();

    assert_ne!(old_generation, new_generation);
    assert!(!set.detach_generation(&id, old_generation));
    assert!(set.belongs_to(&id, &principal("alice")));
    assert!(set.detach_generation(&id, new_generation));
    assert!(!set.belongs_to(&id, &principal("alice")));
}

#[test]
fn a_reservation_that_is_dropped_blocks_until_it_is_cancelled() {
    let mut set = AttachmentSet::new(4);
    let pending = set
        .reserve_controller(id("a1"), principal("alice"), true)
        .unwrap();
    drop(pending);
    // The pending transition still holds the slot: a new takeover is refused
    // rather than silently superseding an in-flight authority change.
    assert_eq!(
        set.reserve_controller(id("a2"), principal("bob"), true)
            .err(),
        Some(AttachmentError::TakeoverInProgress)
    );
}

#[test]
fn a_superseded_controller_is_demoted_to_observer() {
    let mut set = AttachmentSet::new(4);
    let first = controller(&mut set, "a1");
    let second = id("a2");
    let mut reservation = set
        .reserve_controller(second.clone(), principal("bob"), true)
        .unwrap();
    let previous = set.grant(&mut reservation).unwrap();
    assert_eq!(previous, Some(first.clone()));
    // Control moved...
    assert!(set.holds_control(&second));
    // ...and the old attachment no longer claims controller mode.
    let old = set
        .attachments()
        .find(|attachment| attachment.id() == &first)
        .unwrap();
    assert_eq!(old.mode(), AttachMode::Observer);
}

#[test]
fn a_takeover_at_capacity_is_refused_without_changing_authority() {
    let mut set = AttachmentSet::new(2);
    let first = controller(&mut set, "a1");
    set.attach_observer(id("o1"), principal("carol")).unwrap();
    // No slot for a second controller.
    assert_eq!(
        set.reserve_controller(id("a2"), principal("bob"), true)
            .err(),
        Some(AttachmentError::LimitReached { max: 2 })
    );
    assert!(set.holds_control(&first));
}

#[test]
fn closing_rejects_new_authority_and_effects() {
    let mut set = AttachmentSet::new(4);
    controller(&mut set, "a1");
    assert!(set.accepts_effects());
    assert!(set.begin_close());
    assert!(!set.accepts_effects());
    set.cancel_close();
    assert!(set.accepts_effects());
    assert!(set.begin_close());
    set.close();
    set.cancel_close();
    assert!(set.is_closed());
    assert!(!set.accepts_effects());
    assert_eq!(
        set.reserve_controller(id("a2"), principal("bob"), true)
            .err(),
        Some(AttachmentError::SessionClosed)
    );
}

#[test]
fn a_cancelled_takeover_leaves_the_controller_intact() {
    let mut set = AttachmentSet::new(4);
    let first = controller(&mut set, "a1");
    let pending = set
        .reserve_controller(id("a2"), principal("bob"), true)
        .unwrap();
    set.cancel(pending);
    assert!(set.holds_control(&first));
    assert!(!set.takeover_in_progress());
}

fn principal(subject: &str) -> Principal {
    Principal {
        subject: SubjectId::new(subject).unwrap(),
        tenant: None,
    }
}
