use std::rc::Rc;

use anydb_base::OrgId;
use anydb_cdc::{CdcChange, WatchEvent, WatchKind};
use anydb_kv::{GcPd, KvClient};
use hio::{select, r#trait::RemoteWake};
use hio_buf::LocalBufMut;

use super::{MeshApplyCtx, MeshEvent, MeshPub, ReplProg, apply_mesh_event_li};
use crate::{
  cdc_handle::ValkeyCdcHandle, error::Result, pubsub_inbox::PubSubPushHandle, server::ValkeyServer,
  session::ValkeySession, tracking,
};

impl<B: KvClient + 'static, W: RemoteWake + Clone, P: GcPd + Clone + 'static>
  ValkeyServer<B, W, P>
{
  /// Thread-safe producer handle of this core's mesh inbox.
  ///
  /// A topology launcher hands the handle to every sibling core before the
  /// core starts serving, which is what links the node-wide fan-out without
  /// any shared lock.
  #[must_use]
  pub fn mesh_sender(&self) -> PubSubPushHandle<W> {
    self.mesh_in.borrow().sender()
  }
}

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Registers one remote worker core as a target of published messages.
  ///
  /// The handle owns its queue sender and stays valid for the process
  /// lifetime, so a publisher on this core copies each event into the remote
  /// inbox and wakes the parked target through its sleep gate.
  pub fn add_remote_peer(&self, peer: PubSubPushHandle<W>) {
    self.cross_core_mesh.set(true);
    self.mesh_peer.borrow_mut().add_remote_peer(peer);
  }

  /// Links two worker cores so they exchange published messages.
  pub fn link_mesh(&self, other: &Self) {
    if Rc::ptr_eq(&self.mesh_in, &other.mesh_in) {
      return;
    }
    if self.core_id() != other.core_id() {
      self.cross_core_mesh.set(true);
      other.cross_core_mesh.set(true);
    }
    self
      .mesh_peer
      .borrow_mut()
      .add_peer(Rc::clone(&other.mesh_in), Rc::clone(&other.mesh_notify));
    other
      .mesh_peer
      .borrow_mut()
      .add_peer(Rc::clone(&self.mesh_in), Rc::clone(&self.mesh_notify));
  }

  /// Drains the cross-core inbox into the local subscriber registry.
  pub(crate) fn pump_mesh(&self) {
    let event_li = self.mesh_in.borrow().drain();
    if !event_li.is_empty() {
      apply_mesh_event_li(
        MeshApplyCtx {
          pubsub: &self.pubsub,
          active: &self.active,
          peer_repl: &self.peer_repl,
          mesh_notify: &self.mesh_notify,
          tracking: &self.tracking,
          mesh_peer: &self.mesh_peer,
          core_id: self.core_id(),
          node_id: self.node_id(),
        },
        &event_li,
      );
    }
    if let Some(core_mesh) = &self.core_mesh {
      core_mesh.pump();
    }
  }

  /// Publishes one message from this core on behalf of one org.
  ///
  /// # Errors
  ///
  /// Cross-core peer overflow never fails this call; the local count is always
  /// returned unless the caller's reply encoding fails later.
  pub(crate) fn pubsub_publish(
    &self,
    org_id: OrgId,
    is_shard: bool,
    channel: &[u8],
    payload: &[u8],
  ) -> Result<usize> {
    let local = self
      .pubsub
      .borrow_mut()
      .deliver_local(org_id, is_shard, channel, payload);
    let byte = MeshEvent::pub_byte_len(channel.len(), payload.len());
    self.mesh_peer.borrow().publish_pub(byte, || {
      MeshEvent::Pub(MeshPub {
        org_id,
        is_shard,
        channel: channel.to_vec(),
        payload: payload.to_vec(),
      })
    })?;
    Ok(local)
  }

  /// Replicas of every sibling core that acknowledged at least `target_ts`.
  ///
  /// Each summary counts one attachment per sending core, so two cores with
  /// one replica each report two replicas, not the maximum of one, and every
  /// attachment counts only when its own projected stream reached and confirmed
  /// `target_ts`.
  #[must_use]
  pub(crate) fn peer_acked_ts(&self, org_id: u64, db_id: u64, target_ts: u64) -> usize {
    self
      .peer_repl
      .borrow()
      .values()
      .filter(|prog| prog.scope == (org_id, db_id))
      .map(|prog| {
        if target_ts == 0 {
          prog.ack_ts_li.len()
        } else {
          prog
            .ack_ts_li
            .iter()
            .filter(|ack_ts| **ack_ts >= target_ts)
            .count()
        }
      })
      .sum()
  }

  /// Broadcasts this core's replication progress to every linked core.
  ///
  /// # Errors
  ///
  /// Cross-core peer overflow never fails this call; drops are counted on the
  /// publishing core.
  pub(crate) fn broadcast_repl_progress(
    &self,
    scope: (u64, u64),
    ack_offset_li: Vec<u64>,
    ack_ts_li: Vec<u64>,
    resolved_ts: u64,
  ) -> Result<()> {
    let event = MeshEvent::Repl(ReplProg {
      scope,
      from_core: self.core_id(),
      ack_offset_li,
      ack_ts_li,
      resolved_ts,
    });
    self.mesh_peer.borrow().publish(&event)
  }

  /// Resolves when the session or its core receives a pub/sub push.
  ///
  /// The future is used by the active loop, so a subscribed connection parked on
  /// its read side wakes as soon as a local publish targets it, a peer core
  /// pushes into this core's mesh inbox, or the shared queue's own waker fires
  /// on a remote arrival.
  pub async fn await_push(&self, session: &ValkeySession) {
    let session_wake = session.pubsub.wake();
    // A queued event resolves at once; otherwise the loop parks on the two
    // local signals and never borrows the inbox across the await, so several
    // parked connections of one core share it safely. A push that lands while
    // the core runs reaches the next command boundary's drain, and a push
    // that lands while the core parks fires the executor sleep gate, which
    // re-polled this future exactly to recheck the queue.
    if self.mesh_in.borrow().has_pending()
      || self
        .core_mesh
        .as_ref()
        .is_some_and(|mesh| mesh.has_pending())
    {
      return;
    }
    select(session_wake.notified(), self.mesh_notify.notified()).await;
  }

  /// Applies cross-core messages and encodes every pending push of one session.
  ///
  /// # Errors
  ///
  /// Returns a reply-encoding failure.
  pub fn take_push(&self, session: &mut ValkeySession, out: &mut LocalBufMut) -> Result<()> {
    self.pump_mesh();
    let version = session.version;
    session.pubsub.drain(version, out)
  }

  /// Sets the encoded-byte budget of every subscriber outbox of this core.
  pub fn set_pubsub_outbox_max_byte(&self, max_byte: usize) {
    self.pubsub.borrow_mut().set_outbox_max_byte(max_byte);
  }

  /// Buffered encoded pub/sub push bytes across registered outboxes.
  ///
  /// Frames already queued by a session that later removed its last
  /// subscription are not counted here even though that session may still
  /// flush them; the cumulative drop counters below persist for the lifetime
  /// of this server core.
  #[must_use]
  pub fn pubsub_pending_byte(&self) -> usize {
    self.pubsub.borrow().outbox_stat().pending_byte
  }

  /// Buffered pub/sub push count across subscribers of this core.
  #[must_use]
  pub fn pubsub_pending_cnt(&self) -> usize {
    self.pubsub.borrow().outbox_stat().pending_cnt
  }

  /// Lifetime total dropped pub/sub push count across subscribers.
  #[must_use]
  pub fn pubsub_dropped_cnt(&self) -> usize {
    self.pubsub.borrow().outbox_stat().dropped_cnt
  }

  /// Lifetime total dropped encoded pub/sub push bytes across subscribers.
  #[must_use]
  pub fn pubsub_dropped_byte(&self) -> usize {
    self.pubsub.borrow().outbox_stat().dropped_byte
  }

  /// Lifetime number of pub/sub overflow operations across subscribers.
  #[must_use]
  pub fn pubsub_overflow_cnt(&self) -> usize {
    self.pubsub.borrow().outbox_stat().overflow_cnt
  }

  /// Lifetime cross-core pushes dropped before reaching a peer inbox.
  #[must_use]
  pub fn pubsub_mesh_reject_cnt(&self) -> usize {
    self.mesh_peer.borrow().reject_cnt()
  }

  /// Cross-core pushes dropped by a full peer inbox budget or ring.
  #[must_use]
  pub fn pubsub_mesh_full_cnt(&self) -> usize {
    self.mesh_peer.borrow().full_cnt()
  }

  /// Cross-core pushes dropped by the peer per-event byte cap.
  #[must_use]
  pub fn pubsub_mesh_oversize_cnt(&self) -> usize {
    self.mesh_peer.borrow().oversize_cnt()
  }

  /// Cross-core pushes dropped because the peer receiver was gone.
  #[must_use]
  pub fn pubsub_mesh_closed_cnt(&self) -> usize {
    self.mesh_peer.borrow().closed_cnt()
  }

  /// Cross-core pushes enqueued while the remote wake failed.
  #[must_use]
  pub fn pubsub_mesh_wake_fail_cnt(&self) -> usize {
    self.mesh_peer.borrow().wake_fail_cnt()
  }

  /// Applies one CDC key event to the watch stamps and shard subscribers.
  ///
  /// Every watched scope of `org_id` whose key bytes equal the event key is
  /// bumped, so a later `EXEC` observes the conflict. A [`WatchKind::Generic`]
  /// event additionally fans out an invalidation message on the shard channel
  /// named by the key, restricted to the same org.
  pub fn on_watch_event(&self, org_id: OrgId, event: &WatchEvent) -> Result<usize> {
    let Some(key) = event.key() else {
      return Ok(0);
    };
    if let Some(meta) = anydb_valkey_store::parse_meta_key(key) {
      let _ = tracking::deliver_invalidation_for_phys(
        self.track_ctx(),
        meta.org_id,
        meta.phys_db,
        meta.key,
      );
    }
    self.watch.borrow_mut().touch_key(org_id, key);
    if event.kind == WatchKind::Generic {
      // The local watch stamp is already bumped; peer overflow is counted on
      // the mesh fan-out instead of failing the CDC watcher.
      return self.pubsub_publish(org_id, true, key, key);
    }
    Ok(0)
  }

  /// Builds a control handle that applies CDC changes to this core's state.
  ///
  /// The handle clones only shared `Rc` state, so a daemon CDC consumer can
  /// keep it while the listener owns the server itself.
  pub fn cdc_handle(&self) -> ValkeyCdcHandle<B, P, W> {
    ValkeyCdcHandle {
      pubsub: Rc::clone(&self.pubsub),
      mesh_peer: Rc::clone(&self.mesh_peer),
      script_epoch: Rc::clone(&self.script_epoch),
      watch: Rc::clone(&self.watch),
      tracking: Rc::clone(&self.tracking),
      active: Rc::clone(&self.active),
      backend: Rc::clone(&self.backend),
      lua: Rc::clone(&self.lua),
      acl_sync: Rc::clone(&self.acl_sync),
      auth: Rc::clone(&self.auth),
      cross_core_mesh: Rc::clone(&self.cross_core_mesh),
      node_id: self.node_id(),
      core_id: self.core_id(),
    }
  }

  /// Applies one cross-node CDC event to the blocked-consumer registry.
  pub fn apply_watch_event(&self, event: &WatchEvent) -> Result<usize> {
    self.cdc_handle().apply_watch_event(event)
  }

  /// Applies one ordered CDC change to pub/sub, Lua and blocked consumers.
  pub fn apply_cdc_change(&self, change: &CdcChange) -> Result<usize> {
    self.cdc_handle().apply_cdc_change(change)
  }
}
