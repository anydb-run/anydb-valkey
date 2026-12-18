//! Slot-array bounds for the mesh inbox (`r7c3b`).

use anydb_base::OrgId;
use anydb_valkey_server::{MeshEvent, MeshPub, PubSubInbox};
use hio::ErrorKind;

fn tiny_event() -> MeshEvent {
  MeshEvent::Pub(MeshPub {
    org_id: OrgId::new(1),
    is_shard: false,
    channel: Vec::new(),
    payload: Vec::new(),
  })
}

#[test]
fn default_inbox_slot_cap_bounds_tiny_message() {
  let inbox = PubSubInbox::new();
  let budget = inbox.pending_byte_budget();
  let event_max = inbox.event_max_byte();
  assert_eq!(budget, 32 * 1024 * 1024);
  assert_eq!(event_max, 4 * 1024 * 1024);
  let handle = inbox.sender();
  let mut accepted = 0_usize;
  loop {
    match handle.push(tiny_event()) {
      Ok(()) => {
        accepted = accepted.saturating_add(1);
        assert!(
          accepted <= 8 * 1024,
          "slot cap did not bound tiny messages: {accepted}"
        );
        assert!(inbox.pending_byte() <= budget);
      }
      Err(err) => {
        assert_eq!(err.kind(), ErrorKind::WouldBlock);
        break;
      }
    }
  }
  assert!(
    accepted >= 1024,
    "default pub lane admitted too few tiny messages: {accepted}"
  );
  assert_eq!(inbox.pending_cnt(), accepted);
  let mut popped = 0_usize;
  while inbox.try_pop().is_some() {
    popped = popped.saturating_add(1);
  }
  assert_eq!(popped, accepted);
  assert_eq!(inbox.pending_cnt(), 0);
  assert_eq!(inbox.pending_byte(), 0);
  assert!(handle.push(tiny_event()).is_ok());
  assert!(inbox.try_pop().is_some());
}

#[test]
fn compact_inbox_budget_bounds_tiny_message() {
  let inbox = PubSubInbox::with_byte_budget(4096, 1024);
  assert_eq!(inbox.pending_byte_budget(), 4096);
  assert_eq!(inbox.event_max_byte(), 1024);
  let handle = inbox.sender();
  let mut accepted = 0_usize;
  loop {
    match handle.push(tiny_event()) {
      Ok(()) => {
        accepted = accepted.saturating_add(1);
        assert!(
          accepted <= 1024,
          "compact slot cap is too loose: {accepted}"
        );
        assert!(inbox.pending_byte() <= 4096);
      }
      Err(err) => {
        assert_eq!(err.kind(), ErrorKind::WouldBlock);
        break;
      }
    }
  }
  assert!(
    accepted >= 4,
    "compact pub lane admitted too few: {accepted}"
  );
  assert_eq!(inbox.pending_cnt(), accepted);
  let mut popped = 0_usize;
  while inbox.try_pop().is_some() {
    popped = popped.saturating_add(1);
  }
  assert_eq!(popped, accepted);
  assert_eq!(inbox.pending_byte(), 0);
  assert_eq!(inbox.pending_cnt(), 0);
}
