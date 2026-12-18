//! Cross-core key-wake and server progress/pub-sub mesh of one Valkey worker core.
//!
//! A producer on any core sends one scoped key notification into the shared
//! inbox of every sibling; the owner core's pump loop parked in
//! [`WakePumpRx::recv`] is rescheduled in place, drains the inbox once, and
//! routes each [`anydb_valkey_queue::KeyWakeMsg`] directly to the matching
//! `(org_id, phys_db)` queue so cross-org and cross-generation waiters
//! never cross-wake.
//!
//! The same rendezvous also wires [`ValkeyServerMesh`] so sibling cores of one
//! node exchange [`MeshEvent::Repl`] summaries for cross-core `WAIT` and
//! [`MeshEvent::Pub`] messages without polling or duplicate CDC delivery.

use core::cell::RefCell;
use std::rc::{Rc, Weak};

use anydb_kv::{GcPd, KvClient};
use anydb_net::Shutdown;
use anydb_valkey_queue::{KeyWakeHandle, KeyWakeInbox, NoopWake};
use hio::{Either, IoResult, rt::PlatWake, select, spawn_local};
use hio_sync::Notify;

use crate::{
  backend::{ValkeyBackend, ValkeyCoreBackend},
  pubsub_hub::{MeshApplyCtx, PubSubHub, apply_mesh_event_li},
  pubsub_inbox::{MeshFanout, PubSubInbox, PubSubPushHandle},
  server::PeerReplMap,
  session_registry::ActiveSessionTable,
  tracking::TrackingHub,
};

/// Backend, queue pump handle, and server mesh returned by [`ValkeyWakeMesh::into_parts`].
pub type MeshParts<B, P> = (ValkeyBackend<B, P>, WakePumpRx, Rc<ValkeyServerMesh>);

/// Shared backend and server mesh returned by [`ValkeyWakeMesh::bind_runtime`].
pub type BoundMesh<B, P> = (Rc<ValkeyBackend<B, P>>, Rc<ValkeyServerMesh>);

/// Producer handles of one worker core's key-wake and server-mesh inboxes.
///
/// Both halves own their thread-safe channel senders, so a topology launcher
/// can move one copy to every sibling core before the core starts serving.
#[derive(Clone)]
pub struct ValkeyWakePeer {
  queue: KeyWakeHandle,
  server: PubSubPushHandle,
}

/// Per-core key-wake and server-mesh inboxes, producer handle and sibling fan-out.
///
/// One mesh is built on each worker core from that core's event-loop wake
/// handle, the peers of every sibling core are filled in after the startup
/// rendezvous, and the whole mesh is then bound to the core's backend and
/// server listeners.
pub struct ValkeyWakeMesh {
  inbox: Rc<KeyWakeInbox>,
  server_inbox: Rc<PubSubInbox>,
  peer: ValkeyWakePeer,
  fanout: Vec<ValkeyWakePeer>,
}

impl ValkeyWakeMesh {
  /// Builds the inboxes of one core from its event-loop wake handle.
  #[must_use]
  pub fn new(wake: PlatWake) -> Self {
    let inbox = Rc::new(KeyWakeInbox::new().with_core_wake(wake).with_core_pump());
    let server_inbox = Rc::new(PubSubInbox::new());
    let peer = ValkeyWakePeer {
      queue: inbox.handle(),
      server: server_inbox.sender(),
    };
    Self {
      inbox,
      server_inbox,
      peer,
      fanout: Vec::new(),
    }
  }

  /// Producer handle other cores use to wake this core.
  #[inline]
  #[must_use]
  pub fn peer(&self) -> ValkeyWakePeer {
    self.peer.clone()
  }

  /// Installs the producer handles of every sibling core.
  #[must_use]
  pub fn with_peer_li(mut self, peer_li: Vec<ValkeyWakePeer>) -> Self {
    self.fanout = peer_li;
    self
  }

  /// Binds this mesh to one backend and returns the queue pump and server mesh.
  pub fn into_parts<B: KvClient + 'static, P: GcPd + Clone + 'static>(
    self,
    backend: ValkeyBackend<B, P>,
  ) -> MeshParts<B, P> {
    let mut queue_fanout = Vec::with_capacity(self.fanout.len());
    let mut server_fanout = Vec::with_capacity(self.fanout.len());
    for peer in self.fanout {
      queue_fanout.push(peer.queue);
      server_fanout.push(peer.server);
    }
    let backend = backend
      .with_wake_inbox(Rc::clone(&self.inbox))
      .with_wake_fanout(queue_fanout);
    let server_mesh = Rc::new(ValkeyServerMesh {
      inbox: self.server_inbox,
      fanout: server_fanout,
      target_li: RefCell::new(Vec::new()),
    });
    (backend, WakePumpRx { inbox: self.inbox }, server_mesh)
  }

  /// Binds this mesh to `backend` and spawns both per-core mesh pump tasks.
  ///
  /// Both pump tasks park on channel receivers with zero timers and zero
  /// polling, and exit cleanly when `stop` fires.
  pub fn bind_runtime<B: KvClient + 'static, P: GcPd + Clone + 'static>(
    self,
    backend: ValkeyBackend<B, P>,
    stop: &Shutdown,
  ) -> BoundMesh<B, P> {
    let (backend, wake_pump, server_mesh) = self.into_parts(backend);
    let backend = Rc::new(backend);
    let pump_backend = Rc::clone(&backend);
    let wake_stop = stop.clone();
    spawn_local(async move {
      loop {
        match select(wake_stop.wait(), wake_pump.recv()).await {
          Either::Left(()) => return,
          Either::Right(Ok(())) => {
            pump_backend.pump_queue_wake();
          }
          Either::Right(Err(_)) => return,
        }
      }
    });
    let pump_server = Rc::clone(&server_mesh);
    let server_stop = stop.clone();
    spawn_local(async move {
      loop {
        match select(server_stop.wait(), pump_server.recv_ready()).await {
          Either::Left(()) => return,
          Either::Right(Ok(())) => {
            pump_server.pump();
          }
          Either::Right(Err(_)) => return,
        }
      }
    });
    (backend, server_mesh)
  }
}

/// Wake-pump receiver of one core's key-wake inbox.
pub struct WakePumpRx {
  inbox: Rc<KeyWakeInbox>,
}

impl WakePumpRx {
  /// Awaits the next cross-core key notification of this core's inbox.
  pub async fn recv(&self) -> IoResult<()> {
    let msg = self.inbox.recv_wake().await;
    self.inbox.push_wake(msg);
    Ok(())
  }
}

/// Weak registration of one local listener receiving cross-core server events.
///
/// Using weak handles ensures a closed or dropped listener is pruned on the
/// next drain instead of keeping server state alive past shutdown.
pub(crate) struct ValkeyMeshTarget {
  pub(crate) core_id: u32,
  pub(crate) node_id: u64,
  pub(crate) pubsub: Weak<RefCell<PubSubHub>>,
  pub(crate) active: Weak<ActiveSessionTable>,
  pub(crate) tracking: Weak<RefCell<TrackingHub>>,
  pub(crate) mesh_peer: Weak<RefCell<MeshFanout<NoopWake>>>,
  pub(crate) peer_repl: Weak<RefCell<PeerReplMap>>,
  pub(crate) mesh_notify: Weak<Notify>,
}

/// Core-level cross-core mesh shared by every listener of one worker core.
pub struct ValkeyServerMesh {
  inbox: Rc<PubSubInbox>,
  fanout: Vec<PubSubPushHandle>,
  target_li: RefCell<Vec<ValkeyMeshTarget>>,
}

impl ValkeyServerMesh {
  /// Sibling core push handles this core broadcasts `WAIT` and pub/sub to.
  #[inline]
  #[must_use]
  pub fn fanout(&self) -> &[PubSubPushHandle] {
    &self.fanout
  }

  /// Registers one listener target to receive events drained from this core's inbox.
  pub(crate) fn attach(&self, target: ValkeyMeshTarget) {
    self.target_li.borrow_mut().push(target);
  }

  /// Whether any cross-core server event is queued in the shared inbox.
  #[inline]
  #[must_use]
  pub fn has_pending(&self) -> bool {
    self.inbox.has_pending()
  }

  /// Parks until a sibling core pushes an event into this core's server inbox.
  pub async fn recv_ready(&self) -> IoResult<()> {
    self.inbox.wait_ready().await
  }

  /// Drains queued cross-core server events and applies them to every live listener.
  pub fn pump(&self) -> usize {
    let event_li = self.inbox.drain();
    if event_li.is_empty() {
      return 0;
    }
    let mut target_li = self.target_li.borrow_mut();
    target_li.retain(|target| {
      let (
        Some(pubsub),
        Some(active),
        Some(tracking),
        Some(mesh_peer),
        Some(peer_repl),
        Some(mesh_notify),
      ) = (
        target.pubsub.upgrade(),
        target.active.upgrade(),
        target.tracking.upgrade(),
        target.mesh_peer.upgrade(),
        target.peer_repl.upgrade(),
        target.mesh_notify.upgrade(),
      )
      else {
        return false;
      };
      apply_mesh_event_li(
        MeshApplyCtx {
          pubsub: &pubsub,
          active: &active,
          peer_repl: &peer_repl,
          mesh_notify: &mesh_notify,
          tracking: &tracking,
          mesh_peer: &mesh_peer,
          core_id: target.core_id,
          node_id: target.node_id,
        },
        &event_li,
      );
      true
    });
    event_li.len()
  }
}

/// Dispatches every queued cross-core notification to its exact scoped queue.
///
/// Each notification carries `(org_id, phys_db)` so it routes directly to
/// the matching pinned queue instead of broadcasting across unrelated orgs
/// or database generations. Returns the number of notifications drained.
pub(crate) fn pump_queue_wake<B: KvClient + 'static>(backend: &ValkeyCoreBackend<B>) -> usize {
  let Some(inbox) = &backend.wake_inbox else {
    return 0;
  };
  let mut msg_li = Vec::new();
  while let Some(msg) = inbox.pop_wake() {
    msg_li.push(msg);
  }
  if msg_li.is_empty() {
    return 0;
  }
  let mut drained = 0;
  for msg in msg_li {
    if let Some(queue) = backend.get_cached_queue_phys(msg.org_id, msg.phys_db) {
      queue.dispatch_wake(msg);
    }
    drained += 1;
  }
  drained
}
