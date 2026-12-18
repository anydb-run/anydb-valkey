//! Session-local pub/sub subscription bookkeeping.
//!
//! A session owns the names it subscribed to and one outbox shared with the
//! per-core [`crate::pubsub_hub::PubSubHub`]. The hub pushes a typed message
//! into the outbox; the session encodes it with its own RESP dialect, so one
//! publish can feed RESP2 arrays and RESP3 push frames at the same time.

use core::{cell::RefCell, mem::take};
use std::rc::Rc;

use anydb_base::OrgId;
use anydb_valkey_proto::RespVersion;
use hio_buf::LocalBufMut;
use hio_sync::Notify;

use crate::{error::Result, pubsub_hub::PubSubHub};

mod event;
mod outbox;

pub use event::{MeshEvent, MeshPub, MeshTrackKind, MeshTracking, MeshTrackingBroken, ReplProg};
pub(crate) use outbox::{
  ByteOutbox, DropStat, OutboxStat, PUBSUB_OUTBOX_MAX_BYTE, PubSubPush, PubSubSub, SubKind,
  message_frame_byte, pattern_frame_byte, shard_frame_byte,
};

/// Pub/sub state of one session.
pub struct PubSubState {
  /// Exact channel subscriptions in subscribe order.
  chan_li: Vec<Vec<u8>>,
  /// Pattern subscriptions in subscribe order.
  pat_li: Vec<Vec<u8>>,
  /// Shard channel subscriptions in subscribe order.
  shard_li: Vec<Vec<u8>>,
  /// Messages queued by publishers of this core.
  outbox: Rc<RefCell<ByteOutbox<PubSubPush>>>,
  /// Wake signal used by the hub to resume a parked active loop.
  wake: Rc<Notify>,
  /// Hub shared with the owning server core.
  hub: Option<Rc<RefCell<PubSubHub>>>,
  /// Client identifier used as the subscriber key of the hub.
  client_id: u64,
  /// Org owning every held subscription.
  org_id: OrgId,
}

impl PubSubState {
  /// Builds an empty, unattached subscription state.
  #[must_use]
  pub fn new() -> Self {
    Self {
      chan_li: Vec::new(),
      pat_li: Vec::new(),
      shard_li: Vec::new(),
      outbox: Rc::new(RefCell::new(ByteOutbox::new(PUBSUB_OUTBOX_MAX_BYTE, None))),
      wake: Rc::new(Notify::new()),
      hub: None,
      client_id: 0,
      org_id: OrgId::new(0),
    }
  }

  /// Wake signal shared with the hub and the active loop.
  #[inline]
  pub(crate) fn wake(&self) -> &Notify {
    &self.wake
  }

  /// Binds this session to its core hub under the current org.
  ///
  /// Re-attaching to the same hub, client and org only refreshes the client
  /// slot. Any other change deregisters the old client key first; an org
  /// change additionally drops the held names and queued messages, so a
  /// re-authenticated session can never observe a subscription of its
  /// previous identity.
  pub(crate) fn attach(
    &mut self,
    hub: &Rc<RefCell<PubSubHub>>,
    client_id: u64,
    org_id: OrgId,
    version: RespVersion,
    subscribed: bool,
  ) {
    let same_hub = self.hub.as_ref().is_some_and(|old| Rc::ptr_eq(old, hub));
    if !(same_hub && self.client_id == client_id && self.org_id == org_id) {
      if let Some(old) = &self.hub {
        old.borrow_mut().remove_client(self.org_id, self.client_id);
      }
      if self.org_id != org_id {
        self.chan_li.clear();
        self.pat_li.clear();
        self.shard_li.clear();
        self.outbox.borrow_mut().clear();
      }
      self.hub = Some(Rc::clone(hub));
      self.client_id = client_id;
      self.org_id = org_id;
      let sub = self.sub_handle();
      let mut hub = hub.borrow_mut();
      for name in &self.chan_li {
        hub.subscribe(SubKind::Chan, org_id, name, sub.clone());
      }
      for name in &self.pat_li {
        hub.subscribe(SubKind::Pattern, org_id, name, sub.clone());
      }
      for name in &self.shard_li {
        hub.subscribe(SubKind::Shard, org_id, name, sub.clone());
      }
    }
    hub
      .borrow_mut()
      .attach_client(org_id, version, subscribed, self.sub_handle());
  }

  /// Shared subscriber handle of this session.
  fn sub_handle(&self) -> PubSubSub {
    PubSubSub {
      client_id: self.client_id,
      outbox: Rc::clone(&self.outbox),
      wake: Rc::clone(&self.wake),
    }
  }

  /// Subscription count reported by one acknowledgement.
  ///
  /// Channel and pattern acknowledgements count both classes together, while
  /// a shard acknowledgement reports only shard subscriptions, matching the
  /// two independent counters of the Valkey client state.
  #[must_use]
  pub(crate) fn ack_cnt(&self, kind: SubKind) -> usize {
    match kind {
      SubKind::Chan | SubKind::Pattern => self.chan_li.len() + self.pat_li.len(),
      SubKind::Shard => self.shard_li.len(),
    }
  }

  /// Whether the session holds at least one subscription.
  #[must_use]
  pub fn has_any(&self) -> bool {
    !self.chan_li.is_empty() || !self.pat_li.is_empty() || !self.shard_li.is_empty()
  }

  /// Adds one subscription and registers it with the hub.
  pub(crate) fn subscribe(&mut self, kind: SubKind, name: &[u8]) {
    let name_li = match kind {
      SubKind::Chan => &mut self.chan_li,
      SubKind::Pattern => &mut self.pat_li,
      SubKind::Shard => &mut self.shard_li,
    };
    if name_li.iter().any(|held| held.as_slice() == name) {
      return;
    }
    name_li.push(name.to_vec());
    if let Some(hub) = &self.hub {
      hub
        .borrow_mut()
        .subscribe(kind, self.org_id, name, self.sub_handle());
    }
  }

  /// Removes one subscription and deregisters it from the hub.
  pub(crate) fn unsubscribe(&mut self, kind: SubKind, name: &[u8]) {
    let name_li = match kind {
      SubKind::Chan => &mut self.chan_li,
      SubKind::Pattern => &mut self.pat_li,
      SubKind::Shard => &mut self.shard_li,
    };
    name_li.retain(|held| held.as_slice() != name);
    if let Some(hub) = &self.hub {
      hub
        .borrow_mut()
        .unsubscribe(kind, self.org_id, self.client_id, name);
    }
  }

  /// Removes every subscription of one class and returns the dropped names.
  pub(crate) fn unsubscribe_all(&mut self, kind: SubKind) -> Vec<Vec<u8>> {
    let name_li = match kind {
      SubKind::Chan => take(&mut self.chan_li),
      SubKind::Pattern => take(&mut self.pat_li),
      SubKind::Shard => take(&mut self.shard_li),
    };
    if let Some(hub) = &self.hub {
      let mut hub = hub.borrow_mut();
      for name in &name_li {
        hub.unsubscribe(kind, self.org_id, self.client_id, name);
      }
    }
    name_li
  }

  /// Drops every subscription, including the hub registration.
  pub(crate) fn detach_all(&mut self) {
    self.chan_li.clear();
    self.pat_li.clear();
    self.shard_li.clear();
    self.outbox.borrow_mut().clear();
    if let Some(hub) = &self.hub {
      remove_client_entries(&mut hub.borrow_mut(), self.org_id, self.client_id);
    }
  }

  /// Appends every queued message to `out` in the session dialect.
  pub(crate) fn drain(&mut self, version: RespVersion, out: &mut LocalBufMut) -> Result<()> {
    self
      .outbox
      .borrow_mut()
      .drain_into(out, |message, out| message.encode(version, out))
  }
}

impl Default for PubSubState {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl Drop for PubSubState {
  fn drop(&mut self) {
    if let Some(hub) = self.hub.take()
      && let Ok(mut hub) = hub.try_borrow_mut()
    {
      remove_client_entries(&mut hub, self.org_id, self.client_id);
    }
  }
}

/// Removes every hub registration and client slot of one session identity.
fn remove_client_entries(hub: &mut PubSubHub, org_id: OrgId, client_id: u64) {
  hub.remove_client(org_id, client_id);
  hub.remove_client_slot(org_id, client_id);
}

#[cfg(test)]
mod unit_test {
  use hio_buf::LocalBufMut;

  use super::ByteOutbox;

  #[test]
  fn drain_into_rolls_back_partial_frame_on_encode_failure() {
    let mut outbox = ByteOutbox::new(64, None);
    let (admitted, drop) = outbox.push(1u8, 1);
    assert!(admitted);
    assert_eq!(drop.dropped_cnt, 0);
    let mut out = LocalBufMut::new();
    out.put_slice(b"head");
    let result = outbox.drain_into(&mut out, |_, out| {
      out.put_slice(b"partial");
      Err::<(), &'static str>("encode failed")
    });
    assert_eq!(result.err(), Some("encode failed"));
    assert_eq!(out.as_slice(), b"head");
    assert_eq!(outbox.stat().pending_cnt, 1);
    let mut out = LocalBufMut::new();
    let result = outbox.drain_into(&mut out, |value, out| {
      out.put_slice(&[*value]);
      Ok::<(), &'static str>(())
    });
    assert!(result.is_ok());
    assert_eq!(out.as_slice(), b"\x01");
    assert_eq!(outbox.stat().pending_cnt, 0);
  }
}
