//! Zero-poll blocking wake router for `BLPOP`-style consumers.
//!
//! A blocked consumer parks on a one-shot channel; the writer pushes a wake
//! entry into the per-core mesh inbox of the owner core. The consumer core
//! drains the inbox and resolves exactly the matching waiter, so an idle queue
//! never burns CPU on polling. A static remote-wake type drives the optional
//! sleep gate that wakes the owner core when the inbox is drained by a parked
//! loop. The owner core's pump task awaits the inbox itself through
//! [`KeyWakeInbox::recv_wake`]: the mesh inbox arms its embedded waker on the
//! push, so no second scheduler channel sits between a producer and the pump.

use std::{cell::RefCell, collections::VecDeque, rc::Rc};

use anydb_base::OrgId;
use anydb_cdc::{CdcChange, WatchEvent, WatchKind};
use anydb_valkey_store::{PhysDb, key_hash8, parse_meta_key};
use hio::{
  IoResult,
  chan::oneshot::{OneshotRx, OneshotTx, channel},
  rt::{PlatWake, tuning::CoreState},
  r#trait::RemoteWake,
  yield_now,
};
use hio_mesh::{CoreWakeGate, InboxRx, InboxTx, inbox_channel};

/// One cross-core notification scoped by org, physical database and key hash.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeyWakeMsg {
  /// Org owning the modified key.
  pub org_id: OrgId,
  /// Physical database generation owning the modified key.
  pub phys_db: PhysDb,
  /// Database map epoch of the writer, when known.
  ///
  /// A cross-core queue write stamps its bound epoch so a `SWAPDB` race never
  /// wakes a stale binding on another logical database. A physical-row CDC
  /// wake carries no map epoch and passes `None`.
  pub db_epoch: Option<u64>,
  /// Deterministic 8-byte hash of the logical key.
  pub key_hash: [u8; 8],
  /// Number of blocked waiters to wake.
  pub wake_cnt: u32,
}

impl KeyWakeMsg {
  /// Builds one scoped key wake notification without a map epoch constraint.
  #[inline]
  #[must_use]
  pub const fn new(org_id: OrgId, phys_db: PhysDb, key_hash: [u8; 8], wake_cnt: u32) -> Self {
    Self {
      org_id,
      phys_db,
      db_epoch: None,
      key_hash,
      wake_cnt,
    }
  }

  /// Attaches the writer's bound database map epoch.
  #[inline]
  #[must_use]
  pub const fn with_db_epoch(mut self, db_epoch: u64) -> Self {
    self.db_epoch = Some(db_epoch);
    self
  }
}

/// Remote-wake body that does nothing.
///
/// An owned inbox without a sleep gate has no cross-core producer to wake, so
/// the local core consumes its own notifications directly.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopWake;

impl RemoteWake for NoopWake {
  #[inline]
  fn wake(&self) -> IoResult<()> {
    Ok(())
  }
}

/// Portable remote wake backed by one static callable.
///
/// The callable is a generic type parameter instead of a bare function pointer,
/// so the compiler monomorphizes the wake and a closure can carry captured
/// state without erasing it behind a vtable.
#[derive(Debug, Clone, Copy)]
pub struct FnWake<F>(F);

impl<F> FnWake<F> {
  /// Wraps one callable wake body.
  #[inline]
  pub const fn new(wake: F) -> Self {
    Self(wake)
  }
}

impl<F> RemoteWake for FnWake<F>
where
  F: Fn() -> IoResult<()> + Send + Sync + Clone + 'static,
{
  #[inline]
  fn wake(&self) -> IoResult<()> {
    (self.0)()
  }
}

/// One-shot wake handle held by a parked consumer.
pub struct Waiter {
  tx: Option<OneshotTx<()>>,
  rx: Option<OneshotRx<()>>,
}

impl Waiter {
  /// Creates a linked sender/receiver pair.
  #[must_use]
  pub fn new() -> Self {
    let (tx, rx) = channel();
    Self {
      tx: Some(tx),
      rx: Some(rx),
    }
  }

  /// Takes the receiver so the consumer can await it.
  #[inline]
  pub fn take_rx(&mut self) -> Option<OneshotRx<()>> {
    self.rx.take()
  }

  /// Resolves the waiter once; returns `false` when already notified or gone.
  pub fn notify(&mut self) -> bool {
    self.tx.take().is_some_and(|tx| tx.send(()).is_ok())
  }

  /// Whether the wake has not been delivered yet.
  #[inline]
  #[must_use]
  pub fn is_pending(&self) -> bool {
    self.tx.is_some()
  }
}

impl Default for Waiter {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// Per-core inbox of cross-core key notifications.
///
/// A producer on any core sends the changed key hash and the number of appended
/// elements into this inbox. The channel is owned rather than anchored: a
/// [`KeyWakeHandle`] owns its sending half, so a producer on a sibling core can
/// keep handing the wake over for as long as the owning core runs without a
/// process-lifetime borrow of the inbox. The owning core drains the inbox and
/// resolves the oldest local waiters of that key, so a blocked consumer on
/// another core is woken without polling.
pub struct KeyWakeInbox<W: RemoteWake = NoopWake> {
  /// Exclusive consumer half of the owned inbox channel.
  ///
  /// The receiver is leased out of this cell while the pump parks, so no
  /// `RefCell` borrow spans an await point and a cancellation of the pump
  /// future still returns the receiver through [`RxLease`].
  rx: RefCell<Option<InboxRx<KeyWakeMsg>>>,
  /// Sending half retained by the inbox itself.
  ///
  /// Keeping one handle here lets the owning queue publish into its own inbox
  /// without materializing a [`KeyWakeHandle`], and keeps the channel open for
  /// the whole lifetime of the inbox, so the pump parked in
  /// [`Self::recv_wake`] is never released by a transient sender drop.
  tx: InboxTx<KeyWakeMsg>,
  /// Notifications peeked while checking for pending work, preserved in order.
  backlog: RefCell<VecDeque<KeyWakeMsg>>,
  /// Remote sleep gate ingredients of the owning core.
  ///
  /// Only the wake callable and the executor state it drives are stored: every
  /// [`KeyWakeHandle`] rebuilds its own [`CoreWakeGate`] over the same
  /// [`CoreState`], so a producer's claim and the owner's park edge stay on one
  /// three-state machine.
  remote: Option<(W, CoreState)>,
  /// Sleep gate that drives the real worker executor of this core.
  ///
  /// A producer on another core notifies this gate, so the owner event loop is
  /// woken from its park instead of waiting for a CDC batch. The gate shares
  /// one [`CoreState`] with the blocking consumer's park step, so a producer
  /// never issues a wake syscall for a core that is still running.
  core_remote: Option<(PlatWake, CoreState)>,
  /// Whether a core-level pump task owns draining this inbox.
  ///
  /// A shared inbox is drained by the owner core's pump through
  /// [`Self::recv_wake`], so the queue engines bound to that core must not
  /// drain it themselves; an owned inbox without a pump keeps the synchronous
  /// local drain.
  pump: bool,
}

impl KeyWakeInbox<NoopWake> {
  /// Builds an empty inbox that owns no cross-core sleep gate.
  #[inline]
  #[must_use]
  pub fn new() -> Self {
    let (tx, rx) = inbox_channel();
    Self {
      rx: RefCell::new(Some(rx)),
      tx,
      backlog: RefCell::new(VecDeque::new()),
      remote: None,
      core_remote: None,
      pump: false,
    }
  }

  /// Attaches the remote sleep gate of the owner core.
  ///
  /// The wake callable is invoked only while the owner core is parked, so a
  /// running core never pays a system call for a cross-core notification.
  #[must_use]
  pub fn with_remote<F>(self, wake: F) -> KeyWakeInbox<FnWake<F>>
  where
    F: Fn() -> IoResult<()> + Send + Sync + Clone + 'static,
  {
    self.with_remote_state(wake, CoreState::new())
  }

  /// Attaches a sleep gate that drives an existing executor [`CoreState`].
  ///
  /// The gate and the executor must share one state; a private second state
  /// never observes `CORE_SLEEPING`, so a parked core would miss every remote
  /// wake.
  #[must_use]
  pub fn with_remote_state<F>(self, wake: F, core_state: CoreState) -> KeyWakeInbox<FnWake<F>>
  where
    F: Fn() -> IoResult<()> + Send + Sync + Clone + 'static,
  {
    KeyWakeInbox {
      rx: self.rx,
      tx: self.tx,
      backlog: self.backlog,
      remote: Some((FnWake::new(wake), core_state)),
      core_remote: self.core_remote,
      pump: self.pump,
    }
  }
}

impl<W: RemoteWake> KeyWakeInbox<W> {
  /// Attaches the real event-loop wake handle of the owning worker core.
  ///
  /// A producer notifies this gate before the pump even runs, so a park loop
  /// on the owner core shares one sleep edge with the producer. The `PlatWake`
  /// comes from the core's hio driver.
  #[must_use]
  pub fn with_core_wake(self, wake: PlatWake) -> Self {
    self.with_core_wake_state(wake, CoreState::new())
  }

  /// Marks this inbox as drained by a core-level pump task.
  ///
  /// The pump awaits [`Self::recv_wake`], whose waker the inbox arms on every
  /// push, so a cross-core wake reaches the pump directly and no second
  /// scheduler channel is involved. Queue engines bound to a pumped inbox skip
  /// their own synchronous drain.
  #[inline]
  #[must_use]
  pub fn with_core_pump(mut self) -> Self {
    self.pump = true;
    self
  }

  /// Whether a core-level pump task owns draining this inbox.
  #[inline]
  #[must_use]
  pub fn has_pump_signal(&self) -> bool {
    self.pump
  }

  /// Awaits the next cross-core notification of this inbox.
  ///
  /// The owner core's pump task drives its loop with this await: the channel
  /// arms its receiver waker while the pump parks and a producer push wakes it
  /// in place. The inbox stays shared, so `&self` is enough.
  pub async fn recv_wake(&self) -> KeyWakeMsg {
    loop {
      if let Some(msg) = self.backlog.borrow_mut().pop_front() {
        return msg;
      }
      // The receiver is leased only for this park round: a second waiter (or a
      // cancelled previous pump future that has not restored it yet) hands the
      // core back instead of blocking on a borrow.
      let Some(mut lease) = RxLease::take(&self.rx) else {
        yield_now().await;
        continue;
      };
      match lease.recv().await {
        Some(msg) => return msg,
        // The inbox keeps its own sending half, so a closed channel only means
        // the whole mesh is going away; park cooperatively instead of spinning.
        None => yield_now().await,
      }
    }
  }

  /// Attaches the real event-loop wake handle over an explicit executor state.
  ///
  /// A caller that can obtain `executor.core_state()` passes it here so the
  /// producer side and the executor park loop share one three-state machine.
  #[must_use]
  pub fn with_core_wake_state(self, wake: PlatWake, core_state: CoreState) -> Self {
    KeyWakeInbox {
      rx: self.rx,
      tx: self.tx,
      backlog: self.backlog,
      remote: self.remote,
      core_remote: Some((wake, core_state)),
      pump: self.pump,
    }
  }

  /// Rebuilds the owner-core gate over the shared executor state.
  #[inline]
  fn core_gate(&self) -> Option<CoreWakeGate<PlatWake>> {
    self
      .core_remote
      .as_ref()
      .map(|(wake, state)| CoreWakeGate::new_with_state(wake.clone(), state.clone()))
  }

  /// Rebuilds the optional remote gate over the shared executor state.
  #[inline]
  fn remote_gate(&self) -> Option<CoreWakeGate<W>> {
    self
      .remote
      .as_ref()
      .map(|(wake, state)| CoreWakeGate::new_with_state(wake.clone(), state.clone()))
  }

  /// Creates an owned producer handle for one owner core.
  #[inline]
  #[must_use]
  pub fn handle(&self) -> KeyWakeHandle<W> {
    KeyWakeHandle {
      tx: self.tx.clone(),
      remote: self.remote.clone(),
      core_remote: self.core_remote.clone(),
    }
  }

  /// Publishes one key change and the number of appended elements.
  ///
  /// # Errors
  ///
  /// Forwards the remote wake failure instead of silently dropping it.
  #[inline]
  pub fn wake(&self, org_id: OrgId, phys_db: PhysDb, key: &[u8], cnt: usize) -> IoResult<()> {
    self.wake_hash(org_id, phys_db, key_hash8(key), cnt)
  }

  /// Publishes one already computed logical-key hash into this own inbox.
  ///
  /// # Errors
  ///
  /// Forwards the remote wake failure; a core that cannot be woken would leave
  /// its blocked consumer parked forever.
  #[inline]
  pub fn wake_hash(
    &self,
    org_id: OrgId,
    phys_db: PhysDb,
    hash: [u8; 8],
    cnt: usize,
  ) -> IoResult<()> {
    self.wake_scoped(org_id, phys_db, None, hash, cnt)
  }

  /// Publishes one scoped key notification with an optional database map epoch.
  ///
  /// # Errors
  ///
  /// Forwards the remote wake failure; a core that cannot be woken would leave
  /// its blocked consumer parked forever.
  #[inline]
  pub fn wake_scoped(
    &self,
    org_id: OrgId,
    phys_db: PhysDb,
    db_epoch: Option<u64>,
    hash: [u8; 8],
    cnt: usize,
  ) -> IoResult<()> {
    if cnt == 0 {
      return Ok(());
    }
    let wake_cnt = u32::try_from(cnt).unwrap_or(u32::MAX);
    let msg = KeyWakeMsg {
      org_id,
      phys_db,
      db_epoch,
      key_hash: hash,
      wake_cnt,
    };
    // A closed receiver means the owning core is already gone, so no waiter can
    // be stranded there; gate failures are still reported below.
    let _ = self.tx.send(msg);
    if let Some(gate) = self.core_gate() {
      return gate.notify();
    }
    match self.remote_gate() {
      Some(gate) => gate.notify(),
      None => Ok(()),
    }
  }

  /// Pops one pending notification.
  #[inline]
  pub(crate) fn try_pop(&self) -> Option<KeyWakeMsg> {
    self.pop_wake()
  }

  /// Pops one pending notification for a core-level wake pump.
  ///
  /// A shared inbox is drained by the owner core's pump task, which dispatches
  /// each message to every queue of that core; the queue crate cannot know the
  /// other queues, so the pop is exposed.
  #[inline]
  pub fn pop_wake(&self) -> Option<KeyWakeMsg> {
    if let Some(msg) = self.backlog.borrow_mut().pop_front() {
      return Some(msg);
    }
    let mut slot = self.rx.try_borrow_mut().ok()?;
    slot.as_mut()?.try_pop()
  }

  /// Pushes one notification back into the inbox.
  ///
  /// [`KeyWakeMsg`] dispatch is idempotent per key hash, so a pump that peeks
  /// by popping and re-pushing never loses or duplicates a wake effect; the
  /// tail position a re-push lands at only shifts the dispatch order.
  #[inline]
  pub fn push_wake(&self, msg: KeyWakeMsg) {
    self.backlog.borrow_mut().push_back(msg);
  }

  /// Whether any notification is queued or in flight.
  #[must_use]
  pub fn has_pending(&self) -> bool {
    if !self.backlog.borrow().is_empty() {
      return true;
    }
    let Ok(mut slot) = self.rx.try_borrow_mut() else {
      return false;
    };
    let Some(rx) = slot.as_mut() else {
      // A parked pump leased the receiver and is the delivery path for this
      // inbox: its push woke the pump, and the sleep gate wakes a core that
      // parks after that push, so a peek here is neither possible nor needed.
      return false;
    };
    match rx.try_pop() {
      Some(msg) => {
        self.backlog.borrow_mut().push_back(msg);
        true
      }
      None => false,
    }
  }

  /// Translates one CDC key event into a local waiter wake.
  ///
  /// Only blocking list and stream readers are routed; a metadata
  /// invalidation or an unrelated consumer class is ignored.
  ///
  /// # Errors
  ///
  /// Forwards the remote wake failure instead of reporting the event as
  /// unhandled and losing the wake silently.
  pub fn apply_watch_event(&self, event: &WatchEvent) -> IoResult<bool> {
    let Some(key) = event.key() else {
      return Ok(false);
    };
    // A watch event may already name a logical key (a local foreground write),
    // while a CDC change always names the physical metadata row.
    let (org_id, phys_db, hash) = match parse_meta_key(key) {
      Some(view) => (view.org_id, view.phys_db, view.hash),
      None => (OrgId::new(0), PhysDb::identity(0), key_hash8(key)),
    };
    match event.kind {
      WatchKind::BlockingList => self.wake_hash(org_id, phys_db, hash, 1).map(|()| true),
      WatchKind::StreamRead => self
        .wake_hash(org_id, phys_db, hash, usize::MAX)
        .map(|()| true),
      WatchKind::SysMeta | WatchKind::Generic => Ok(false),
    }
  }

  /// Translates one committed CDC key change into local waiter wakes.
  ///
  /// A put means another compute node appended to the queue, so every waiter
  /// of the physical key rechecks it; a delete changes nothing for a blocked
  /// consumer and is ignored without a spurious wake.
  ///
  /// # Errors
  ///
  /// Forwards the remote wake failure.
  pub fn apply_cdc_change(&self, change: &CdcChange) -> IoResult<bool> {
    if change.value.is_none() {
      return Ok(false);
    }
    let Some(view) = parse_meta_key(&change.key) else {
      return Ok(false);
    };
    self
      .wake_hash(view.org_id, view.phys_db, view.hash, usize::MAX)
      .map(|()| true)
  }

  /// Arms the owner core for sleep and rechecks the inbox under a full barrier.
  ///
  /// Returns `true` when the core may park; the caller must then call
  /// [`Self::finish_sleep`] after the park returns.
  pub fn prepare_sleep(&self, has_pending: impl FnOnce() -> bool) -> bool {
    if let Some(gate) = self.core_gate() {
      return gate.prepare_sleep(has_pending);
    }
    match self.remote_gate() {
      Some(gate) => gate.prepare_sleep(has_pending),
      None => !has_pending(),
    }
  }

  /// Restores the running state after a parked core wakes up.
  pub fn finish_sleep(&self) {
    if let Some(gate) = self.core_gate() {
      gate.finish_sleep();
    }
    if let Some(gate) = self.remote_gate() {
      gate.finish_sleep();
    }
  }
}

impl Default for KeyWakeInbox<NoopWake> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// Exclusive receiver leased out of one [`KeyWakeInbox`] while its pump parks.
///
/// Taking the receiver out of the inbox keeps a `RefCell` borrow from spanning
/// an await point, and the guard returns it on every exit path, including a
/// cancelled pump future. A second lease attempt fails instead of panicking, so
/// a stray second pump degrades into a cooperative yield.
struct RxLease<'a> {
  /// Cell the receiver came from and is returned to.
  slot: &'a RefCell<Option<InboxRx<KeyWakeMsg>>>,
  /// Leased receiver, restored by `Drop`.
  rx: Option<InboxRx<KeyWakeMsg>>,
}

impl<'a> RxLease<'a> {
  /// Leases the receiver, or `None` when it is already leased elsewhere.
  #[inline]
  fn take(slot: &'a RefCell<Option<InboxRx<KeyWakeMsg>>>) -> Option<Self> {
    let rx = slot.try_borrow_mut().ok()?.take()?;
    Some(Self { slot, rx: Some(rx) })
  }

  /// Awaits the next notification of the leased receiver.
  #[inline]
  async fn recv(&mut self) -> Option<KeyWakeMsg> {
    match self.rx.as_mut() {
      Some(rx) => rx.recv().await,
      None => None,
    }
  }
}

impl Drop for RxLease<'_> {
  fn drop(&mut self) {
    if let Some(rx) = self.rx.take()
      && let Ok(mut slot) = self.slot.try_borrow_mut()
    {
      slot.get_or_insert(rx);
    }
  }
}

/// Owned or server-shared per-core key-wake inbox.
pub(crate) enum WakeSlot<W: RemoteWake = NoopWake> {
  /// Inbox owned by the engine itself.
  Owned(Box<KeyWakeInbox<W>>),
  /// Inbox shared with the core-level pump that drains it.
  Shared(Rc<KeyWakeInbox<W>>),
}

impl<W: RemoteWake> WakeSlot<W> {
  /// Borrows the bound inbox.
  #[inline]
  pub(crate) fn get(&self) -> &KeyWakeInbox<W> {
    match self {
      Self::Owned(inbox) => inbox.as_ref(),
      Self::Shared(inbox) => inbox.as_ref(),
    }
  }
}

/// Thread-safe producer half of one [`KeyWakeInbox`].
///
/// The handle owns its sending half and its own sleep gates, so a sibling core
/// keeps it for the whole lifetime of the owning core without borrowing the
/// inbox. Cloning one bumps the channel reference and copies the (small) gate
/// ingredients; the executor state stays shared, so a producer's sleep claim
/// and the owner's park edge remain on one three-state machine.
pub struct KeyWakeHandle<W: RemoteWake = NoopWake> {
  tx: InboxTx<KeyWakeMsg>,
  remote: Option<(W, CoreState)>,
  core_remote: Option<(PlatWake, CoreState)>,
}

impl<W: RemoteWake> KeyWakeHandle<W> {
  /// Publishes one key change and the number of appended elements.
  ///
  /// # Errors
  ///
  /// Forwards the remote wake failure instead of silently dropping it.
  #[inline]
  pub fn wake(&self, org_id: OrgId, phys_db: PhysDb, key: &[u8], cnt: usize) -> IoResult<()> {
    self.wake_hash(org_id, phys_db, key_hash8(key), cnt)
  }

  /// Publishes one already computed logical-key hash.
  ///
  /// # Errors
  ///
  /// Forwards the remote wake failure; a core that cannot be woken would leave
  /// its blocked consumer parked forever.
  #[inline]
  pub fn wake_hash(
    &self,
    org_id: OrgId,
    phys_db: PhysDb,
    hash: [u8; 8],
    cnt: usize,
  ) -> IoResult<()> {
    self.wake_scoped(org_id, phys_db, None, hash, cnt)
  }

  /// Publishes one scoped key notification with an optional database map epoch.
  ///
  /// The push arms the inbox receiver's waker, so a pump parked in
  /// [`KeyWakeInbox::recv_wake`] is rescheduled by this push alone; the gate
  /// below additionally interrupts a core that is parked in its event loop.
  ///
  /// # Errors
  ///
  /// Forwards the remote wake failure; a core that cannot be woken would leave
  /// its blocked consumer parked forever.
  #[inline]
  pub fn wake_scoped(
    &self,
    org_id: OrgId,
    phys_db: PhysDb,
    db_epoch: Option<u64>,
    hash: [u8; 8],
    cnt: usize,
  ) -> IoResult<()> {
    if cnt == 0 {
      return Ok(());
    }
    let wake_cnt = u32::try_from(cnt).unwrap_or(u32::MAX);
    let msg = KeyWakeMsg {
      org_id,
      phys_db,
      db_epoch,
      key_hash: hash,
      wake_cnt,
    };
    // A closed receiver means the owning core is already gone, so no waiter can
    // be stranded there; gate failures are still reported below.
    let _ = self.tx.send(msg);
    if let Some((wake, state)) = &self.core_remote {
      return CoreWakeGate::new_with_state(wake.clone(), state.clone()).notify();
    }
    match &self.remote {
      Some((wake, state)) => CoreWakeGate::new_with_state(wake.clone(), state.clone()).notify(),
      None => Ok(()),
    }
  }
}

impl<W: RemoteWake> Clone for KeyWakeHandle<W> {
  #[inline]
  fn clone(&self) -> Self {
    Self {
      tx: self.tx.clone(),
      remote: self.remote.clone(),
      core_remote: self.core_remote.clone(),
    }
  }
}
