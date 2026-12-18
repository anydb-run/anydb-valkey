use core::{cell::RefCell, time::Duration};
use std::time::Instant;

use anydb_base::OrgId;
use anydb_kv::{GcPd, KvClient};
use anydb_valkey_store::PhysDb;
use hio::{time::timeout, r#trait::RemoteWake};

use super::{Invalidation, MarkRedirectBroken, TrackingHub};
use crate::{
  meta_codec::{client_core_id, client_node_id},
  pubsub::{MeshEvent, MeshTrackKind, MeshTracking, PubSubPush},
  pubsub_hub::PubSubHub,
  pubsub_inbox::MeshFanout,
  server::ValkeyServer,
  session_registry::ActiveSessionTable,
};

/// Bound on one cross-core redirect existence probe.
const REDIRECT_PROBE_TIMEOUT: Duration = Duration::from_millis(250);

/// Delivery state shared by local outbox pushes and cross-core mesh routing.
pub(crate) struct TrackCtx<'a, W: RemoteWake> {
  /// Tracking table of the generating core.
  pub tracking: &'a RefCell<TrackingHub>,
  /// Pub/sub hub holding local connection outboxes.
  pub pubsub: &'a RefCell<PubSubHub>,
  /// Active connection registry of this core.
  pub active: &'a ActiveSessionTable,
  /// Cross-core fan-out of the generating core.
  pub mesh_peer: &'a RefCell<MeshFanout<W>>,
  /// Worker core identifier of the generating core.
  pub core_id: u32,
  /// Cluster node identifier of the generating core.
  pub node_id: u64,
}

/// Whether one encoded connection identifier belongs to this worker core.
#[inline]
pub(crate) fn redirect_belongs_here(node_id: u64, core_id: u32, target_id: u64) -> bool {
  client_node_id(target_id) == node_id && client_core_id(target_id) == core_id
}

/// Whether one data scope holds a live redirect target on this core.
///
/// Both the pub/sub client slot and the active session registry use the
/// named-database data scope, never the real organization identity.
#[inline]
pub(crate) fn redirect_target_live(
  pubsub: &PubSubHub,
  active: &ActiveSessionTable,
  scope: OrgId,
  target_id: u64,
) -> bool {
  pubsub.has_client(scope, target_id) || active.has_scope_client(scope, target_id)
}

/// Delivers every frame locally or routes it to the target connection's core.
pub(crate) fn deliver_invalidation_li<W: RemoteWake>(
  ctx: TrackCtx<'_, W>,
  inv_li: Vec<Invalidation>,
) -> usize {
  if inv_li.is_empty() {
    return 0;
  }
  let mut sent = 0_usize;
  for inv in inv_li {
    if ctx.pubsub.borrow().has_client(inv.org_id, inv.target_id) {
      let push = PubSubPush::Invalidate {
        key_li: inv.key_li,
        null: inv.null,
      };
      if ctx
        .pubsub
        .borrow_mut()
        .push_client(inv.org_id, inv.target_id, push)
      {
        sent = sent.saturating_add(1);
      }
      continue;
    }
    let belongs_here = redirect_belongs_here(ctx.node_id, ctx.core_id, inv.target_id);
    if belongs_here {
      if !inv.redirected && ctx.tracking.borrow().is_parked(inv.source_id) {
        ctx
          .tracking
          .borrow_mut()
          .queue_pending(inv.org_id, inv.source_id, inv.key_li, inv.null);
        continue;
      }
      let live = redirect_target_live(&ctx.pubsub.borrow(), ctx.active, inv.org_id, inv.target_id);
      if inv.redirected && !live {
        mark_redirect_broken(
          ctx.tracking,
          ctx.pubsub,
          inv.org_id,
          inv.source_id,
          inv.target_id,
        );
      }
      continue;
    }
    if !ctx.mesh_peer.borrow().has_peer() {
      continue;
    }
    let event = MeshEvent::Tracking(MeshTracking {
      org_id: inv.org_id,
      target_id: inv.target_id,
      source_id: inv.source_id,
      key_li: inv.key_li,
      null: inv.null,
      kind: MeshTrackKind::Invalidate,
    });
    if ctx.mesh_peer.borrow().publish(&event).is_ok() {
      sent = sent.saturating_add(1);
    }
  }
  sent
}

/// Stores the owner core's answer to one pending redirect probe.
pub(crate) fn resolve_redirect_probe(
  tracking: &RefCell<TrackingHub>,
  source_id: u64,
  target_id: u64,
  ok: bool,
) {
  tracking
    .borrow_mut()
    .resolve_redirect_probe(source_id, target_id, ok);
}

/// Marks a redirect target missing and pushes the broken hint to its source.
pub(crate) fn mark_redirect_broken(
  tracking: &RefCell<TrackingHub>,
  pubsub: &RefCell<PubSubHub>,
  org_id: OrgId,
  source_id: u64,
  redirect_id: u64,
) {
  let outcome = tracking
    .borrow_mut()
    .mark_redirect_broken(org_id, source_id, redirect_id);
  if matches!(outcome, MarkRedirectBroken::Notify) {
    let _ = pubsub.borrow_mut().push_client(
      org_id,
      source_id,
      PubSubPush::RedirBroken {
        redirect: redirect_id,
      },
    );
  }
}

/// Invalidates one physical key change and delivers every resulting frame.
pub(crate) fn deliver_invalidation_for_phys<W: RemoteWake>(
  ctx: TrackCtx<'_, W>,
  org_id: OrgId,
  phys_db: PhysDb,
  key: &[u8],
) -> usize {
  let inv = ctx
    .tracking
    .borrow_mut()
    .invalidate_phys(org_id, phys_db, key, None);
  deliver_invalidation_li(ctx, inv)
}

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Verifies that a redirect target exists in `scope` on its owner core.
  ///
  /// Local cores check the unified live predicate directly. A target owned by
  /// a sibling worker core of this node is confirmed once with a mesh probe
  /// during the configuration change; ordinary reads and writes never probe.
  pub(crate) async fn verify_redirect_target(
    &self,
    source_id: u64,
    scope: OrgId,
    target_id: u64,
  ) -> bool {
    if client_node_id(target_id) != self.node_id() {
      return false;
    }
    if redirect_belongs_here(self.node_id(), self.core_id(), target_id) {
      return redirect_target_live(&self.pubsub.borrow(), &self.active, scope, target_id);
    }
    if !self.mesh_peer.borrow().has_peer() {
      return false;
    }
    let probe_id = self
      .tracking
      .borrow_mut()
      .begin_redirect_probe(source_id, target_id);
    let event = MeshEvent::Tracking(MeshTracking {
      org_id: scope,
      target_id,
      source_id: probe_id,
      key_li: Vec::new(),
      null: false,
      kind: MeshTrackKind::Probe,
    });
    if self.mesh_peer.borrow().publish(&event).is_err() {
      self.tracking.borrow_mut().cancel_redirect_probe(probe_id);
      return false;
    }
    let deadline = Instant::now() + REDIRECT_PROBE_TIMEOUT;
    loop {
      self.pump_mesh();
      if let Some(ok) = self.tracking.borrow_mut().take_redirect_probe(probe_id) {
        return ok;
      }
      let remaining = deadline.saturating_duration_since(Instant::now());
      if remaining.is_zero() {
        self.tracking.borrow_mut().cancel_redirect_probe(probe_id);
        return false;
      }
      // Await the mesh wake asynchronously; the next loop pass drains the
      // inbox and checks the deadline, so command paths never spin.
      let _ = timeout(remaining, self.mesh_notify.notified()).await;
    }
  }
}
