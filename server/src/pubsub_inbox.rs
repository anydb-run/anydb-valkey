//! Cross-core mesh inbox and thread-safe producer handle for [`crate::server::ValkeyServer`].

use core::{cell::RefCell, result::Result as CoreResult};
use std::collections::VecDeque;

use anydb_valkey_queue::{FnWake, NoopWake};
use hio::{
  ErrorKind, IoError, IoResult,
  chan::{
    AsyncRx, MAsyncTx, TryRecvErr, WaitGroup,
    mpsc::{self, Ring},
  },
  rt::tuning::CoreState,
  r#trait::RemoteWake,
  yield_now,
};
use hio_mesh::CoreWakeGate;

use crate::pubsub::MeshEvent;

mod budget;
mod mesh_fanout;
use budget::{MeshBudget, MeshLimits, SharedBudgetRef, budget_geometry, deliver_event, preflight};
pub(crate) use mesh_fanout::MeshFanout;

/// Exclusive receiver half of the bounded mesh event ring.
type MeshRx = AsyncRx<Ring<MeshEvent>>;
/// Cloneable producer half of the bounded mesh event ring.
type MeshTx = MAsyncTx<Ring<MeshEvent>>;
/// Slot holding the receiver while it is not leased to a parked pump.
type RxSlot = RefCell<Option<MeshRx>>;

/// Default encoded-byte budget of one cross-core mesh inbox.
pub(crate) const PUBSUB_MESH_MAX_BYTE: usize = 32 * 1024 * 1024;
/// Default per-event byte cap of one cross-core mesh event.
///
/// The cap admits normal large payloads while bounding one mesh allocation.
/// A larger event is still delivered locally on the publishing core and is
/// dropped with a counter increment for remote cores instead of failing the
/// publisher.
pub(crate) const PUBSUB_MESH_EVENT_MAX_BYTE: usize = 4 * 1024 * 1024;

/// Cross-core traffic class of one mesh event.
#[derive(Clone, Copy)]
pub(crate) enum MeshLane {
  /// Discardable pub/sub message traffic.
  Pub,
  /// Replica progress summaries of live attachments.
  Repl,
  /// Replica-removal summaries that clear stale `peer_repl` entries.
  Control,
}

impl MeshLane {
  /// Classifies one event into its admission lane.
  #[inline]
  pub(crate) fn of_event(event: &MeshEvent) -> Self {
    match event {
      MeshEvent::Pub(_) | MeshEvent::Tracking(_) | MeshEvent::TrackingBroken(_) => Self::Pub,
      MeshEvent::Repl(prog) if prog.ack_offset_li.is_empty() => Self::Control,
      MeshEvent::Repl(_) => Self::Repl,
    }
  }
}

/// Receive side of one worker core's mesh inbox.
///
/// The inbox stays on its owner core; a producer on any thread holds an owned
/// [`PubSubPushHandle`] built from [`Self::sender`]. The sleep gate drives the
/// executor's own [`CoreState`], so a cross-core push only issues a wake while
/// the owner core is parked; a running core reads the message through the
/// shared queue's waker instead.
pub struct PubSubInbox<W: RemoteWake = NoopWake> {
  rx: RxSlot,
  tx: MeshTx,
  /// Shared admission accounting of every lane.
  budget: SharedBudgetRef,
  /// Sleep-gate ingredients: the remote wake and the executor state it drives.
  remote: Option<(W, CoreState)>,
  /// Events popped during sleep recheck or pump wakeup, preserved in order.
  backlog: RefCell<VecDeque<MeshEvent>>,
  /// Effective encoded-byte budget of the bounded ring.
  byte_budget: usize,
  /// Largest event accepted by producer handles.
  event_max_byte: usize,
  /// Slot and byte limits of every admission lane.
  limits: MeshLimits,
}

impl PubSubInbox<NoopWake> {
  /// Builds an empty inbox that owns no cross-core sleep gate.
  #[must_use]
  pub fn new() -> Self {
    Self::with_byte_budget(PUBSUB_MESH_MAX_BYTE, PUBSUB_MESH_EVENT_MAX_BYTE)
  }

  /// Builds an empty inbox bounded by `max_byte` with a per-event cap.
  #[must_use]
  pub fn with_byte_budget(max_byte: usize, event_max_byte: usize) -> Self {
    let (byte_budget, limits, event_max) = budget_geometry(max_byte, event_max_byte);
    let (tx, rx) = mpsc::bounded_async(limits.total_slots());
    Self {
      rx: RefCell::new(Some(rx)),
      tx,
      budget: WaitGroup::with_data(MeshBudget::new()),
      remote: None,
      backlog: RefCell::new(VecDeque::new()),
      byte_budget,
      event_max_byte: event_max,
      limits,
    }
  }

  /// Attaches a sleep gate that drives the executor [`CoreState`].
  ///
  /// The gate and the executor must share one state; a private second state
  /// never observes `CORE_SLEEPING`, so a parked core would miss every remote
  /// wake.
  #[must_use]
  pub fn with_remote_state<F>(self, wake: F, core_state: CoreState) -> PubSubInbox<FnWake<F>>
  where
    F: Fn() -> IoResult<()> + Send + Sync + Clone + 'static,
  {
    PubSubInbox {
      rx: self.rx,
      tx: self.tx,
      budget: self.budget,
      remote: Some((FnWake::new(wake), core_state)),
      backlog: self.backlog,
      byte_budget: self.byte_budget,
      event_max_byte: self.event_max_byte,
      limits: self.limits,
    }
  }
}

impl<W: RemoteWake> PubSubInbox<W> {
  /// Number of queued events including the receiver-side backlog.
  #[inline]
  #[must_use]
  pub fn pending_cnt(&self) -> usize {
    self.tx.len().saturating_add(self.backlog.borrow().len())
  }

  /// Reserved bytes of queued events, including receiver-side backlog events.
  ///
  /// Every admitted event contributes its actual
  /// [`crate::pubsub::MeshEvent::byte_len`] estimate until the receiver
  /// consumes it, including events parked in the backlog. `byte_len` counts
  /// inline storage and owned buffer lengths but not allocator capacity slack
  /// or heap rounding, so actual process memory can exceed the reported byte
  /// budget by that small margin.
  #[inline]
  #[must_use]
  pub fn pending_byte(&self) -> usize {
    self.budget.data().total_byte().min(self.byte_budget)
  }

  /// Effective encoded-byte budget of the inbox.
  #[inline]
  #[must_use]
  pub fn pending_byte_budget(&self) -> usize {
    self.byte_budget
  }

  /// Largest encoded size accepted per mesh event.
  #[inline]
  #[must_use]
  pub fn event_max_byte(&self) -> usize {
    self.event_max_byte
  }

  /// Whether the inbox holds a queued event.
  #[inline]
  #[must_use]
  pub fn has_pending(&self) -> bool {
    if !self.backlog.borrow().is_empty() {
      return true;
    }
    let Ok(mut slot) = self.rx.try_borrow_mut() else {
      return false;
    };
    let Some(rx) = slot.as_mut() else {
      return false;
    };
    match rx.try_recv() {
      Ok(event) => {
        self.backlog.borrow_mut().push_back(event);
        true
      }
      Err(TryRecvErr::Empty | TryRecvErr::Closed) => false,
    }
  }

  /// Reports the pub lane slot quota and physical ring slot span.
  #[cfg(test)]
  #[must_use]
  fn slot_geometry_probe(&self) -> (usize, usize) {
    let span = self.limits.total_slots().max(2).next_power_of_two();
    (self.limits.pub_lane.slots, span)
  }

  /// Arms the owning core for sleep and rechecks the inbox under a full barrier.
  ///
  /// Returns `true` when the core may park; the caller must then call
  /// [`Self::finish_sleep`] after the park returns. An event that raced the arm
  /// parks in the backlog and the caller keeps running.
  pub fn prepare_sleep(&mut self) -> bool {
    match &self.remote {
      Some((wake, state)) => CoreWakeGate::new_with_state(wake.clone(), state.clone())
        .prepare_sleep(|| self.has_pending()),
      None => !self.has_pending(),
    }
  }

  /// Restores the running state after a parked core wakes up.
  #[inline]
  pub fn finish_sleep(&self) {
    if let Some((wake, state)) = &self.remote {
      CoreWakeGate::new_with_state(wake.clone(), state.clone()).finish_sleep();
    }
  }

  /// Pops one queued event, including one parked during the sleep recheck.
  #[inline]
  pub fn try_pop(&self) -> Option<MeshEvent> {
    self.pop_owned()
  }

  /// Waits until one event is queued, so a parked loop wakes on any push.
  pub async fn recv(&self) -> Option<MeshEvent> {
    loop {
      if let Some(event) = self.backlog.borrow_mut().pop_front() {
        self.release_event(&event);
        return Some(event);
      }
      let Some(mut lease) = PubSubRxLease::take(&self.rx) else {
        yield_now().await;
        continue;
      };
      match lease.recv().await {
        Some(event) => {
          self.release_event(&event);
          return Some(event);
        }
        None => yield_now().await,
      }
    }
  }

  /// Parks the core-level mesh pump until at least one event arrives.
  pub(crate) async fn wait_ready(&self) -> IoResult<()> {
    loop {
      if !self.backlog.borrow().is_empty() {
        return Ok(());
      }
      let Some(mut lease) = PubSubRxLease::take(&self.rx) else {
        yield_now().await;
        continue;
      };
      match lease.recv().await {
        Some(event) => {
          self.backlog.borrow_mut().push_back(event);
          return Ok(());
        }
        None => yield_now().await,
      }
    }
  }

  /// Drains every queued event.
  pub(crate) fn drain(&self) -> Vec<MeshEvent> {
    let mut out_li = Vec::new();
    {
      let mut backlog = self.backlog.borrow_mut();
      while let Some(event) = backlog.pop_front() {
        self.release_event(&event);
        out_li.push(event);
      }
    }
    if let Ok(mut slot) = self.rx.try_borrow_mut()
      && let Some(rx) = slot.as_mut()
    {
      while let Some(event) = pop_rx(rx) {
        self.release_event(&event);
        out_li.push(event);
      }
    }
    out_li
  }

  /// Pops one owned event and releases its backlog byte accounting.
  fn pop_owned(&self) -> Option<MeshEvent> {
    if let Some(event) = self.backlog.borrow_mut().pop_front() {
      self.release_event(&event);
      return Some(event);
    }
    let mut slot = self.rx.try_borrow_mut().ok()?;
    let event = pop_rx(slot.as_mut()?)?;
    self.release_event(&event);
    Some(event)
  }

  /// Releases the admission accounting of one consumed event.
  fn release_event(&self, event: &MeshEvent) {
    self
      .budget
      .data()
      .release(MeshLane::of_event(event), event.byte_len());
  }

  /// Preflights one push directly against this inbox without a handle.
  ///
  /// A same-core mesh peer lives on the publisher's thread, so the fan-out
  /// reads the shared accounting in place instead of cloning a thread-safe
  /// producer handle for every publish.
  #[inline]
  pub(crate) fn precheck_local(&self, lane: MeshLane, byte: usize) -> CoreResult<(), PushFailure> {
    preflight(
      &self.tx,
      self.budget.data(),
      self.event_max_byte,
      &self.limits,
      lane,
      byte,
    )
  }

  /// Delivers one event directly into this inbox without a temporary handle.
  #[inline]
  pub(crate) fn deliver_local(&self, event: MeshEvent) -> CoreResult<(), PushFailure> {
    deliver_event(
      &self.tx,
      self.budget.data(),
      self.event_max_byte,
      &self.limits,
      self.remote.as_ref(),
      event,
    )
  }
}

/// Pops one event from a bounded ring receiver, mapping an empty or closed
/// ring to `None`.
fn pop_rx(rx: &mut MeshRx) -> Option<MeshEvent> {
  rx.try_recv().ok()
}

impl<W: RemoteWake + Clone> PubSubInbox<W> {
  /// Creates a thread-safe producer handle for this inbox.
  #[inline]
  #[must_use]
  pub fn sender(&self) -> PubSubPushHandle<W> {
    PubSubPushHandle {
      tx: self.tx.clone(),
      budget: self.budget.clone(),
      remote: self.remote.clone(),
      event_max_byte: self.event_max_byte,
      limits: self.limits,
    }
  }
}

impl Default for PubSubInbox<NoopWake> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// Exclusive receiver leased out of [`PubSubInbox`] while a pump task parks.
struct PubSubRxLease<'a> {
  slot: &'a RxSlot,
  rx: Option<MeshRx>,
}

impl<'a> PubSubRxLease<'a> {
  /// Leases the receiver, or `None` if already leased.
  #[inline]
  fn take(slot: &'a RxSlot) -> Option<Self> {
    let rx = slot.try_borrow_mut().ok()?.take()?;
    Some(Self { slot, rx: Some(rx) })
  }

  /// Awaits the next event from the leased receiver.
  #[inline]
  async fn recv(&mut self) -> Option<MeshEvent> {
    match self.rx.as_mut() {
      Some(rx) => rx.recv().await.ok(),
      None => None,
    }
  }
}

impl Drop for PubSubRxLease<'_> {
  fn drop(&mut self) {
    if let Some(rx) = self.rx.take()
      && let Ok(mut slot) = self.slot.try_borrow_mut()
    {
      slot.get_or_insert(rx);
    }
  }
}

/// Thread-safe producer half of one [`PubSubInbox`].
pub struct PubSubPushHandle<W: RemoteWake = NoopWake> {
  tx: MeshTx,
  /// Shared admission accounting of every lane.
  budget: SharedBudgetRef,
  /// Sleep-gate pair of the owner core, cloned at handle time.
  remote: Option<(W, CoreState)>,
  /// Largest event byte width this handle may enqueue.
  event_max_byte: usize,
  /// Slot and byte limits of every admission lane.
  limits: MeshLimits,
}

/// Why one producer push did not fully deliver an event.
pub(crate) enum PushFailure {
  /// The event exceeds the per-event byte cap.
  Oversize,
  /// The byte budget or bounded ring is full.
  Full,
  /// The receiver half is gone.
  Closed,
  /// The event was enqueued but the remote sleep wake failed.
  Wake(IoError),
}

impl<W: RemoteWake> PubSubPushHandle<W> {
  /// Preflights one push without building or cloning the event.
  ///
  /// The caller uses this to skip a large payload clone when the event can
  /// never be accepted, while [`Self::deliver`] still handles races with
  /// concurrent consumers or producers.
  #[inline]
  pub(crate) fn precheck(&self, lane: MeshLane, byte: usize) -> CoreResult<(), PushFailure> {
    preflight(
      &self.tx,
      self.budget.data(),
      self.event_max_byte,
      &self.limits,
      lane,
      byte,
    )
  }

  /// Delivers one event and wakes the owner core while it is parked.
  ///
  /// # Errors
  ///
  /// Returns [`ErrorKind::MessageTooLong`] for an event larger than the
  /// per-event cap, [`ErrorKind::WouldBlock`] when the bounded inbox is full,
  /// [`ErrorKind::BrokenPipe`] when the receiver is gone, and forwards the
  /// remote wake failure. A silently dropped wake would leave a parked
  /// subscriber without the message until an unrelated event arrives.
  #[inline]
  pub fn push(&self, event: MeshEvent) -> IoResult<()> {
    match self.deliver(event) {
      Ok(()) => Ok(()),
      Err(PushFailure::Oversize) => Err(IoError::new(ErrorKind::MessageTooLong)),
      Err(PushFailure::Full) => Err(IoError::new(ErrorKind::WouldBlock)),
      Err(PushFailure::Closed) => Err(IoError::new(ErrorKind::BrokenPipe)),
      Err(PushFailure::Wake(err)) => Err(err),
    }
  }

  /// Delivers one event, classifying every non-delivery cause for the fan-out.
  pub(crate) fn deliver(&self, event: MeshEvent) -> CoreResult<(), PushFailure> {
    deliver_event(
      &self.tx,
      self.budget.data(),
      self.event_max_byte,
      &self.limits,
      self.remote.as_ref(),
      event,
    )
  }
}

impl<W: RemoteWake + Clone> Clone for PubSubPushHandle<W> {
  #[inline]
  fn clone(&self) -> Self {
    Self {
      tx: self.tx.clone(),
      budget: self.budget.clone(),
      remote: self.remote.clone(),
      event_max_byte: self.event_max_byte,
      limits: self.limits,
    }
  }
}

#[cfg(test)]
mod tests {
  use std::mem::size_of;

  use super::PubSubInbox;
  use crate::pubsub::MeshEvent;

  #[test]
  fn default_inbox_slot_array_is_bounded() {
    const SLOT_ARRAY_MAX_BYTE: usize = 1024 * 1024;
    let inbox = PubSubInbox::new();
    let (pub_slots, span) = inbox.slot_geometry_probe();
    assert_eq!(pub_slots, 4 * 1024);
    assert!(span <= 8 * 1024);
    assert!(span.saturating_mul(size_of::<MeshEvent>() + 16) <= SLOT_ARRAY_MAX_BYTE);
  }
}
