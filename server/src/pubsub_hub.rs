//! Per-core pub/sub fan-out and cross-core delivery through the shared mesh.
//!
//! Subscribers are indexed by org, exact channel, glob pattern and shard
//! channel. A local publish walks the matching indexes of the publisher org
//! and pushes a typed message into every subscriber outbox; it also notifies the
//! session wake signal so a parked active loop flushes the frame at once. A
//! publish that has to reach another worker core is copied into that core's
//! [`anydb_net::CoreInbox`] and wakes the receiving core through its executor
//! sleep gate; the owner drains it on its next boundary and resolves the local
//! subscribers, so no lock or atomic sits on the hot path. A CDC [`WatchEvent`]
//! reuses the shard channel as its invalidation transport and also bumps the
//! snapshot stamp of every watched key.
//!
//! The same inbox carries [`MeshEvent::Repl`] summaries: every replica
//! acknowledgement broadcasts the sending core's per-scope progress, so a
//! `WAIT` issued on any core counts every replica of the node.

use std::{cell::RefCell, rc::Rc};

use anydb_base::{OrgId, glob_match};
use anydb_valkey_proto::RespVersion;
use hio::r#trait::RemoteWake;
use hio_sync::Notify;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

pub use crate::pubsub::{
  MeshEvent, MeshPub, MeshTrackKind, MeshTracking, MeshTrackingBroken, ReplProg,
};
pub(crate) use crate::pubsub_inbox::MeshFanout;
use crate::{
  pubsub::{
    ByteOutbox, DropStat, OutboxStat, PUBSUB_OUTBOX_MAX_BYTE, PubSubPush, PubSubSub, SubKind,
    message_frame_byte, pattern_frame_byte, shard_frame_byte,
  },
  server::PeerReplMap,
  session_registry::ActiveSessionTable,
  tracking::{self, TrackingHub},
};

mod server;

/// Subscription indexes of one org.
#[derive(Default)]
struct SubIndex {
  /// Exact channel subscriptions.
  exact: HashMap<Vec<u8>, Vec<PubSubSub>>,
  /// Glob pattern subscriptions.
  pattern: HashMap<Vec<u8>, Vec<PubSubSub>>,
  /// Shard channel subscriptions.
  shard: HashMap<Vec<u8>, Vec<PubSubSub>>,
}

impl SubIndex {
  /// Whether the org holds no subscription of any class.
  fn is_empty(&self) -> bool {
    self.exact.is_empty() && self.pattern.is_empty() && self.shard.is_empty()
  }
}

/// Attached connection slot for out-of-band invalidation delivery.
pub(crate) struct ClientSlot {
  /// Org owning the connection.
  pub org_id: OrgId,
  /// Outbox shared with the session.
  pub outbox: Rc<RefCell<ByteOutbox<PubSubPush>>>,
  /// Wake signal shared with the parked active loop of the session.
  pub wake: Rc<Notify>,
  /// Negotiated RESP dialect.
  pub version: RespVersion,
  /// Whether the connection currently holds a pub/sub subscription.
  pub subscribed: bool,
}

/// Subscription registry of one worker core.
pub(crate) struct PubSubHub {
  org: HashMap<OrgId, SubIndex>,
  /// Attached connections keyed by wire client identifier.
  client: HashMap<u64, ClientSlot>,
  /// Encoded-byte budget applied to every subscriber outbox of this hub.
  outbox_max_byte: usize,
  /// Lifetime drop counters of every outbox ever served by this hub.
  drop_stat: DropStat,
}

impl PubSubHub {
  /// Builds an empty hub with no mesh peers.
  #[must_use]
  pub fn new() -> Self {
    Self {
      org: HashMap::new(),
      client: HashMap::new(),
      outbox_max_byte: PUBSUB_OUTBOX_MAX_BYTE,
      drop_stat: DropStat::default(),
    }
  }

  /// Registers one subscription under `org_id`.
  pub(crate) fn subscribe(&mut self, kind: SubKind, org_id: OrgId, name: &[u8], sub: PubSubSub) {
    let drop = {
      let mut outbox = sub.outbox.borrow_mut();
      if outbox.max_byte() != self.outbox_max_byte {
        outbox.set_limit(self.outbox_max_byte, None)
      } else {
        DropStat::default()
      }
    };
    self.drop_stat.merge(drop);
    let map = self.map_mut(org_id, kind);
    let sub_li = map.entry(name.to_vec()).or_default();
    if sub_li.iter().any(|held| held.client_id == sub.client_id) {
      return;
    }
    sub_li.push(sub);
  }

  /// Removes one subscription of `org_id`.
  pub(crate) fn unsubscribe(&mut self, kind: SubKind, org_id: OrgId, client_id: u64, name: &[u8]) {
    let map = self.map_mut(org_id, kind);
    if let Some(sub_li) = map.get_mut(name) {
      sub_li.retain(|sub| sub.client_id != client_id);
      if sub_li.is_empty() {
        map.remove(name);
      }
    }
    self.prune(org_id);
  }

  /// Removes every subscription of one client inside one org.
  pub(crate) fn remove_client(&mut self, org_id: OrgId, client_id: u64) {
    if let Some(index) = self.org.get_mut(&org_id) {
      for map in [&mut index.exact, &mut index.pattern, &mut index.shard] {
        map.retain(|_, sub_li| {
          sub_li.retain(|sub| sub.client_id != client_id);
          !sub_li.is_empty()
        });
      }
    }
    self.prune(org_id);
  }

  /// Registers or refreshes one connection slot for invalidation delivery.
  pub(crate) fn attach_client(
    &mut self,
    org_id: OrgId,
    version: RespVersion,
    subscribed: bool,
    sub: PubSubSub,
  ) {
    self.client.insert(
      sub.client_id,
      ClientSlot {
        org_id,
        outbox: sub.outbox,
        wake: sub.wake,
        version,
        subscribed,
      },
    );
  }

  /// Refreshes the dialect and subscription state of one attached slot.
  pub(crate) fn refresh_client(
    &mut self,
    client_id: u64,
    org_id: OrgId,
    version: RespVersion,
    subscribed: bool,
  ) {
    if let Some(slot) = self.client.get_mut(&client_id) {
      if slot.org_id != org_id {
        return;
      }
      slot.version = version;
      slot.subscribed = subscribed;
    }
  }

  /// Removes one connection slot when its session drops or resets.
  pub(crate) fn remove_client_slot(&mut self, org_id: OrgId, client_id: u64) {
    if self
      .client
      .get(&client_id)
      .is_some_and(|slot| slot.org_id == org_id)
    {
      self.client.remove(&client_id);
    }
  }

  /// Whether one org holds an attached connection with `client_id`.
  #[must_use]
  pub(crate) fn has_client(&self, org_id: OrgId, client_id: u64) -> bool {
    self
      .client
      .get(&client_id)
      .is_some_and(|slot| slot.org_id == org_id)
  }

  /// Enqueues one out-of-band push into one attached connection's outbox.
  ///
  /// A RESP2 connection that is not in Pub/Sub mode cannot carry an
  /// out-of-band invalidation frame, so delivery is refused there instead of
  /// corrupting its reply stream.
  pub(crate) fn push_client(&mut self, org_id: OrgId, client_id: u64, push: PubSubPush) -> bool {
    let Some(slot) = self.client.get(&client_id) else {
      return false;
    };
    if slot.org_id != org_id {
      return false;
    }
    if matches!(push, PubSubPush::Invalidate { .. })
      && slot.version == RespVersion::Resp2
      && !slot.subscribed
    {
      return false;
    }
    if matches!(push, PubSubPush::RedirBroken { .. }) && slot.version != RespVersion::Resp3 {
      return false;
    }
    let byte = push.frame_byte();
    let admitted = {
      let mut outbox = slot.outbox.borrow_mut();
      if outbox.accepts(byte) {
        let (admitted, drop) = outbox.push(push, byte);
        self.drop_stat.merge(drop);
        admitted
      } else {
        self.drop_stat.merge(outbox.reject(byte));
        false
      }
    };
    if admitted {
      slot.wake.notify_one();
    }
    admitted
  }

  /// Resolves the local subscribers of one published message.
  ///
  /// Returns the number of matched subscribers that admitted the push into
  /// their outbox, so a rejected subscription is excluded from the count.
  pub(crate) fn deliver_local(
    &mut self,
    org_id: OrgId,
    is_shard: bool,
    channel: &[u8],
    payload: &[u8],
  ) -> usize {
    let Some(index) = self.org.get_mut(&org_id) else {
      return 0;
    };
    let mut drop_stat = DropStat::default();
    let cnt = if is_shard {
      let byte = shard_frame_byte(channel.len(), payload.len());
      deliver(&index.shard, channel, |sub| {
        enqueue(
          sub,
          byte,
          || PubSubPush::Shard {
            channel: channel.to_vec(),
            payload: payload.to_vec(),
          },
          &mut drop_stat,
        )
      })
    } else {
      let byte = message_frame_byte(channel.len(), payload.len());
      let mut exact_cnt = deliver(&index.exact, channel, |sub| {
        enqueue(
          sub,
          byte,
          || PubSubPush::Message {
            channel: channel.to_vec(),
            payload: payload.to_vec(),
          },
          &mut drop_stat,
        )
      });
      for (pattern, sub_li) in &index.pattern {
        if !glob_match(pattern, channel) {
          continue;
        }
        let pattern_byte = pattern_frame_byte(pattern.len(), channel.len(), payload.len());
        for sub in sub_li {
          let admitted = enqueue(
            sub,
            pattern_byte,
            || PubSubPush::Pattern {
              pattern: pattern.clone(),
              channel: channel.to_vec(),
              payload: payload.to_vec(),
            },
            &mut drop_stat,
          );
          if admitted {
            exact_cnt = exact_cnt.saturating_add(1);
          }
        }
      }
      exact_cnt
    };
    self.drop_stat.merge(drop_stat);
    cnt
  }

  /// Updates the encoded-byte budget of every subscriber outbox of this hub.
  pub(crate) fn set_outbox_max_byte(&mut self, max_byte: usize) {
    self.outbox_max_byte = max_byte;
    let mut drop_stat = DropStat::default();
    for index in self.org.values_mut() {
      for map in [&mut index.exact, &mut index.pattern, &mut index.shard] {
        for sub_li in map.values_mut() {
          for sub in sub_li.iter_mut() {
            let mut outbox = sub.outbox.borrow_mut();
            if outbox.max_byte() != max_byte {
              drop_stat.merge(outbox.set_limit(max_byte, None));
            }
          }
        }
      }
    }
    self.drop_stat.merge(drop_stat);
  }

  /// Aggregated occupancy of registered outboxes plus lifetime drop counters.
  pub(crate) fn outbox_stat(&self) -> OutboxStat {
    let mut stat = OutboxStat::from_drop(self.drop_stat);
    let mut seen = HashSet::new();
    for index in self.org.values() {
      for map in [&index.exact, &index.pattern, &index.shard] {
        for sub_li in map.values() {
          for sub in sub_li {
            if !seen.insert(Rc::as_ptr(&sub.outbox)) {
              continue;
            }
            let pending = sub.outbox.borrow().stat();
            stat.pending_cnt = stat.pending_cnt.saturating_add(pending.pending_cnt);
            stat.pending_byte = stat.pending_byte.saturating_add(pending.pending_byte);
          }
        }
      }
    }
    stat
  }

  /// Exact channels of one org with at least one subscriber.
  pub(crate) fn channel_li(&self, org_id: OrgId, pattern: Option<&[u8]>) -> Vec<Vec<u8>> {
    self
      .org
      .get(&org_id)
      .map_or_else(Vec::new, |index| matching_name_li(&index.exact, pattern))
  }

  /// Shard channels of one org with at least one subscriber.
  pub(crate) fn shard_channel_li(&self, org_id: OrgId, pattern: Option<&[u8]>) -> Vec<Vec<u8>> {
    self
      .org
      .get(&org_id)
      .map_or_else(Vec::new, |index| matching_name_li(&index.shard, pattern))
  }

  /// Subscribers of one exact channel inside one org.
  pub(crate) fn channel_sub_cnt(&self, org_id: OrgId, channel: &[u8]) -> usize {
    self
      .org
      .get(&org_id)
      .and_then(|index| index.exact.get(channel))
      .map_or(0, Vec::len)
  }

  /// Subscribers of one shard channel inside one org.
  pub(crate) fn shard_sub_cnt(&self, org_id: OrgId, channel: &[u8]) -> usize {
    self
      .org
      .get(&org_id)
      .and_then(|index| index.shard.get(channel))
      .map_or(0, Vec::len)
  }

  /// Number of distinct subscribed patterns of one org.
  pub(crate) fn pattern_cnt(&self, org_id: OrgId) -> usize {
    self.org.get(&org_id).map_or(0, |index| index.pattern.len())
  }

  /// Mutable index of one subscription class inside one org.
  fn map_mut(&mut self, org_id: OrgId, kind: SubKind) -> &mut HashMap<Vec<u8>, Vec<PubSubSub>> {
    let index = self.org.entry(org_id).or_default();
    match kind {
      SubKind::Chan => &mut index.exact,
      SubKind::Pattern => &mut index.pattern,
      SubKind::Shard => &mut index.shard,
    }
  }

  /// Drops the org index once it holds no subscription.
  fn prune(&mut self, org_id: OrgId) {
    if self.org.get(&org_id).is_some_and(SubIndex::is_empty) {
      self.org.remove(&org_id);
    }
  }
}

impl Default for PubSubHub {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// Delivers one message to every subscriber stored under `channel`.
fn deliver<F>(map: &HashMap<Vec<u8>, Vec<PubSubSub>>, channel: &[u8], mut push: F) -> usize
where
  F: FnMut(&PubSubSub) -> bool,
{
  let Some(sub_li) = map.get(channel) else {
    return 0;
  };
  let mut cnt = 0usize;
  for sub in sub_li {
    if push(sub) {
      cnt = cnt.saturating_add(1);
    }
  }
  cnt
}

/// Queues one push into a subscriber outbox, building the payload only when
/// its precomputed encoded byte width can ever fit the outbox budget. Returns
/// whether the push was admitted into the outbox.
fn enqueue(
  sub: &PubSubSub,
  byte: usize,
  build: impl FnOnce() -> PubSubPush,
  drop_stat: &mut DropStat,
) -> bool {
  let admitted = {
    let mut outbox = sub.outbox.borrow_mut();
    if outbox.accepts(byte) {
      let (admitted, drop) = outbox.push(build(), byte);
      drop_stat.merge(drop);
      admitted
    } else {
      drop_stat.merge(outbox.reject(byte));
      false
    }
  };
  if admitted {
    sub.wake.notify_one();
  }
  admitted
}

/// Collects the keys of one index that match the optional glob.
fn matching_name_li(
  map: &HashMap<Vec<u8>, Vec<PubSubSub>>,
  pattern: Option<&[u8]>,
) -> Vec<Vec<u8>> {
  map
    .keys()
    .filter(|name| pattern.is_none_or(|glob| glob_match(glob, name)))
    .cloned()
    .collect()
}

/// Local state receiving one drained batch of cross-core mesh events.
pub(crate) struct MeshApplyCtx<'a, W: RemoteWake> {
  /// Pub/sub hub of the receiving listener.
  pub(crate) pubsub: &'a RefCell<PubSubHub>,
  /// Active connection registry of the receiving listener.
  pub(crate) active: &'a ActiveSessionTable,
  /// Replica progress summaries of the receiving listener.
  pub(crate) peer_repl: &'a RefCell<PeerReplMap>,
  /// Wake signal of the receiving listener.
  pub(crate) mesh_notify: &'a Notify,
  /// Tracking table of the receiving listener.
  pub(crate) tracking: &'a RefCell<TrackingHub>,
  /// Cross-core fan-out used to report broken redirects.
  pub(crate) mesh_peer: &'a RefCell<MeshFanout<W>>,
  /// Worker core identifier of the receiving listener.
  pub(crate) core_id: u32,
  /// Cluster node identifier of the receiving listener.
  pub(crate) node_id: u64,
}

/// Applies one batch of drained mesh events to a single server's local state.
pub(crate) fn apply_mesh_event_li<W: RemoteWake>(ctx: MeshApplyCtx<'_, W>, event_li: &[MeshEvent]) {
  let MeshApplyCtx {
    pubsub,
    active,
    peer_repl,
    mesh_notify,
    tracking,
    mesh_peer,
    core_id,
    node_id,
  } = ctx;
  // Every drained event releases the parked readers of this core once, so a
  // push that raced a running command boundary is never left sleeping.
  mesh_notify.notify_waiter_li();
  for event in event_li {
    match event {
      MeshEvent::Pub(message) => {
        pubsub.borrow_mut().deliver_local(
          message.org_id,
          message.is_shard,
          &message.channel,
          &message.payload,
        );
      }
      // A peer core's replica progress feeds the `WAIT` summary of this core,
      // and any parked waiter rechecks the projection gate. Summaries from this
      // same core (for example a same-core TLS sibling sharing `OutboundPlane`)
      // never enter `peer_repl`, avoiding double-counting while still waking
      // local waiters. Empty replica lists remove the peer slot on disconnect.
      MeshEvent::Repl(prog) => {
        if prog.from_core != core_id {
          let key = (prog.scope.0, prog.scope.1, u64::from(prog.from_core));
          if prog.ack_offset_li.is_empty() {
            peer_repl.borrow_mut().remove(&key);
          } else {
            peer_repl.borrow_mut().insert(key, prog.clone());
          }
        }
        mesh_notify.notify_waiter_li();
      }
      MeshEvent::Tracking(track) => match track.kind {
        MeshTrackKind::Probe => {
          if !tracking::redirect_belongs_here(node_id, core_id, track.target_id) {
            continue;
          }
          let live =
            tracking::redirect_target_live(&pubsub.borrow(), active, track.org_id, track.target_id);
          let reply = MeshEvent::Tracking(MeshTracking {
            org_id: track.org_id,
            target_id: track.target_id,
            source_id: track.source_id,
            key_li: Vec::new(),
            null: false,
            kind: MeshTrackKind::ProbeReply(live),
          });
          let _ = mesh_peer.borrow().publish(&reply);
        }
        MeshTrackKind::ProbeReply(ok) => {
          if !tracking::redirect_belongs_here(node_id, core_id, track.source_id) {
            continue;
          }
          tracking::resolve_redirect_probe(tracking, track.source_id, track.target_id, ok);
        }
        MeshTrackKind::Invalidate => {
          if !tracking::redirect_belongs_here(node_id, core_id, track.target_id) {
            continue;
          }
          let mut hub = pubsub.borrow_mut();
          if hub.has_client(track.org_id, track.target_id) {
            let _ = hub.push_client(
              track.org_id,
              track.target_id,
              PubSubPush::Invalidate {
                key_li: track.key_li.clone(),
                null: track.null,
              },
            );
            continue;
          }
          let live = tracking::redirect_target_live(&hub, active, track.org_id, track.target_id);
          drop(hub);
          if live {
            continue;
          }
          let _ = mesh_peer
            .borrow()
            .publish(&MeshEvent::TrackingBroken(MeshTrackingBroken {
              org_id: track.org_id,
              source_id: track.source_id,
              redirect_id: track.target_id,
            }));
        }
      },
      MeshEvent::TrackingBroken(broken) => {
        tracking::mark_redirect_broken(
          tracking,
          pubsub,
          broken.org_id,
          broken.source_id,
          broken.redirect_id,
        );
      }
    }
  }
}
