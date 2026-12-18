//! Lane quotas, admission accounting and delivery of one cross-core mesh inbox.

use core::{mem::size_of, result::Result as CoreResult};
use std::thread;

use hio::{
  chan::{InlineWaitGroup, TrySendErr, WaitGroup},
  rt::tuning::CoreState,
  r#trait::RemoteWake,
};
use hio_mesh::CoreWakeGate;

use super::{MeshLane, MeshTx, PushFailure};
use crate::pubsub::MeshEvent;

/// Maximum control-lane bytes reserved for replica-removal summaries.
const MESH_CONTROL_BUDGET_MAX: usize = 256 * 1024;
/// Maximum replication-progress-lane bytes reserved for peer summaries.
const MESH_REPL_BUDGET_MAX: usize = 4 * 1024 * 1024;
/// Upper bound on the power-of-two physical slot array of one inbox.
///
/// Default caps keep the array below one MiB: each slot holds one turn
/// stamp, one event and alignment padding.
const MESH_RING_SLOT_MAX: usize = 8 * 1024;
/// Upper bound on the shared ring slots available to pub/sub messages.
const MESH_PUB_SLOT_MAX: usize = MESH_RING_SLOT_MAX / 2;
/// Upper bound on the shared ring slots available to replica progress.
const MESH_REPL_SLOT_MAX: usize = MESH_RING_SLOT_MAX / 8;
/// Upper bound on the shared ring slots available to replica removals.
const MESH_CONTROL_SLOT_MAX: usize = MESH_RING_SLOT_MAX / 32;
/// Smallest slot quota of a non-empty lane.
const MESH_LANE_SLOT_MIN: usize = 4;

/// Maximum count a single hio wait-group counter can hold.
///
/// The counter packs its active count into the high bits of one atomic word,
/// so a byte budget above this cap would overflow its packed representation.
const COUNTER_MAX: usize = usize::MAX >> 3;
/// Maximum configured byte budget, leaving packed-counter headroom for
/// concurrent post-check overshoots at the largest admitted event width.
const BUDGET_MAX: usize = COUNTER_MAX / 16;
/// Bounded retries when a concurrent reservation makes a post-check overshoot.
const RESERVE_RETRY_MAX: usize = 8;

/// Slot and byte limits of one admission lane.
#[derive(Clone, Copy, Default)]
pub(super) struct LaneLimit {
  /// Maximum concurrently retained events of this lane.
  pub(super) slots: usize,
  /// Maximum concurrently retained encoded bytes of this lane.
  byte: usize,
}

/// Admission limits of every lane of one inbox.
#[derive(Clone, Copy)]
pub(super) struct MeshLimits {
  /// Limits of the discardable pub/sub lane.
  pub(super) pub_lane: LaneLimit,
  /// Limits of the replica progress lane.
  repl_lane: LaneLimit,
  /// Limits of the replica-removal lane.
  control_lane: LaneLimit,
}

impl MeshLimits {
  /// Admission limits of one lane.
  #[inline]
  fn lane(&self, lane: MeshLane) -> LaneLimit {
    match lane {
      MeshLane::Pub => self.pub_lane,
      MeshLane::Repl => self.repl_lane,
      MeshLane::Control => self.control_lane,
    }
  }

  /// Physical ring capacity covering every lane quota.
  #[inline]
  pub(super) fn total_slots(&self) -> usize {
    self
      .pub_lane
      .slots
      .saturating_add(self.repl_lane.slots)
      .saturating_add(self.control_lane.slots)
      .max(1)
  }
}

/// Cloneable shared ownership handle of the mesh inbox budget.
///
/// `WaitGroup` carries the shared budget in its embedded context and owns the
/// cross-core reference count, so sibling-core producer handles clone the
/// handle instead of an `Arc` and the budget is dropped with its last handle.
pub(super) type SharedBudgetRef = WaitGroup<MeshBudget>;

/// Live admission accounting of one lane.
struct LaneState {
  /// Number of events admitted into this lane and not consumed yet.
  slots: InlineWaitGroup,
  /// Encoded bytes admitted into this lane and not consumed yet.
  bytes: InlineWaitGroup,
}

impl LaneState {
  /// Builds an empty lane counter.
  fn new() -> Self {
    Self {
      slots: InlineWaitGroup::new(),
      bytes: InlineWaitGroup::new(),
    }
  }
}

/// Shared byte and slot accounting of all lanes of one inbox.
pub(super) struct MeshBudget {
  /// Accounting of the discardable pub/sub lane.
  pub_lane: LaneState,
  /// Accounting of the replica progress lane.
  repl_lane: LaneState,
  /// Accounting of the replica-removal lane.
  control_lane: LaneState,
}

impl MeshBudget {
  /// Builds an empty budget of all lanes.
  pub(super) fn new() -> Self {
    Self {
      pub_lane: LaneState::new(),
      repl_lane: LaneState::new(),
      control_lane: LaneState::new(),
    }
  }

  /// Accounting state of one lane.
  #[inline]
  fn lane(&self, lane: MeshLane) -> &LaneState {
    match lane {
      MeshLane::Pub => &self.pub_lane,
      MeshLane::Repl => &self.repl_lane,
      MeshLane::Control => &self.control_lane,
    }
  }

  /// Reserves one slot and `byte` bytes of a lane, or fails when over limit.
  fn reserve(&self, lane: MeshLane, limit: LaneLimit, byte: usize) -> bool {
    if limit.slots == 0 || byte > limit.byte {
      return false;
    }
    let state = self.lane(lane);
    if !reserve_count(&state.slots, 1, limit.slots) {
      return false;
    }
    if !reserve_count(&state.bytes, byte, limit.byte) {
      state.slots.done_many(1);
      return false;
    }
    true
  }

  /// Releases one consumed event of a lane.
  pub(super) fn release(&self, lane: MeshLane, byte: usize) {
    let state = self.lane(lane);
    state.slots.done();
    state.bytes.done_many(byte);
  }

  /// Total encoded bytes currently admitted across every lane.
  pub(super) fn total_byte(&self) -> usize {
    self
      .pub_lane
      .bytes
      .cnt()
      .saturating_add(self.repl_lane.bytes.cnt())
      .saturating_add(self.control_lane.bytes.cnt())
  }

  /// Reports whether one lane currently has room for a new event.
  #[inline]
  fn admits(&self, lane: MeshLane, limit: LaneLimit, byte: usize) -> bool {
    if limit.slots == 0 || byte > limit.byte {
      return false;
    }
    let state = self.lane(lane);
    state.slots.cnt() < limit.slots && state.bytes.cnt().saturating_add(byte) <= limit.byte
  }
}

/// Reserves `delta` units of a shared counter while keeping it within `limit`.
///
/// The counter primitive exposes atomic add and subtract instead of a compare
/// exchange, so a reservation adds first and verifies the post-state under
/// acquire ordering. A concurrent producer that temporarily pushes the count
/// past the limit rolls back, and this caller retries after yielding so the
/// transient oversubscription settles. Returning only after observing a count
/// within the limit means admitted units can never exceed `limit`.
fn reserve_count(counter: &InlineWaitGroup, delta: usize, limit: usize) -> bool {
  if delta == 0 {
    return counter.cnt() <= limit;
  }
  if delta > COUNTER_MAX || delta > limit {
    return false;
  }
  for attempt in 0..RESERVE_RETRY_MAX {
    let cur = counter.cnt();
    if cur > limit {
      if attempt + 1 < RESERVE_RETRY_MAX {
        thread::yield_now();
        continue;
      }
      return false;
    }
    if delta > limit - cur {
      return false;
    }
    counter.add(delta);
    if counter.cnt() <= limit {
      return true;
    }
    counter.done_many(delta);
    if attempt + 1 < RESERVE_RETRY_MAX {
      thread::yield_now();
    }
  }
  false
}

/// Derives the bounded ring capacity and effective lane limits from a budget.
///
/// The total byte budget is partitioned into a pub/sub lane, a replication
/// progress lane and a replica-removal control lane. Pub/sub backpressure can
/// therefore never consume the reserved bytes or slots that carry a disconnect
/// summary. Every lane also accounts its actual retained `byte_len`; the ring
/// slot quotas only bound the inline slot array.
pub(super) fn budget_geometry(
  max_byte: usize,
  event_max_byte: usize,
) -> (usize, MeshLimits, usize) {
  let budget = max_byte.clamp(1, BUDGET_MAX);
  let event_max = if budget >= 2 {
    event_max_byte.min(budget / 2).max(1)
  } else {
    1
  };
  let slot_floor = size_of::<MeshEvent>().max(1);
  let control_min = slot_floor.saturating_mul(2).min((budget / 8).max(1));
  let control_budget = (budget / 16)
    .max(control_min)
    .min(MESH_CONTROL_BUDGET_MAX)
    .min(budget);
  let remaining = budget.saturating_sub(control_budget);
  let repl_min = slot_floor.saturating_mul(4).min((remaining / 4).max(1));
  let repl_budget = (budget / 8)
    .max(repl_min)
    .min(MESH_REPL_BUDGET_MAX)
    .min(remaining);
  let pub_budget = remaining.saturating_sub(repl_budget);
  let lane_limit = |lane_budget: usize, max_slots: usize| {
    if lane_budget == 0 {
      LaneLimit::default()
    } else {
      LaneLimit {
        slots: (lane_budget / slot_floor).clamp(MESH_LANE_SLOT_MIN, max_slots),
        byte: lane_budget,
      }
    }
  };
  let limits = MeshLimits {
    pub_lane: lane_limit(pub_budget, MESH_PUB_SLOT_MAX),
    repl_lane: lane_limit(repl_budget, MESH_REPL_SLOT_MAX),
    control_lane: lane_limit(control_budget, MESH_CONTROL_SLOT_MAX),
  };
  (budget, limits, event_max)
}

/// Preflights one push against the ring, event cap and lane accounting.
pub(super) fn preflight(
  tx: &MeshTx,
  budget: &MeshBudget,
  event_max_byte: usize,
  limits: &MeshLimits,
  lane: MeshLane,
  byte: usize,
) -> CoreResult<(), PushFailure> {
  if byte > event_max_byte {
    return Err(PushFailure::Oversize);
  }
  if tx.is_closed() {
    return Err(PushFailure::Closed);
  }
  if !budget.admits(lane, limits.lane(lane), byte) {
    return Err(PushFailure::Full);
  }
  Ok(())
}

/// Reserves lane accounting, enqueues one event and wakes the peer if parked.
pub(super) fn deliver_event<W: RemoteWake>(
  tx: &MeshTx,
  budget: &MeshBudget,
  event_max_byte: usize,
  limits: &MeshLimits,
  remote: Option<&(W, CoreState)>,
  event: MeshEvent,
) -> CoreResult<(), PushFailure> {
  let lane = MeshLane::of_event(&event);
  let byte = event.byte_len();
  if byte > event_max_byte {
    return Err(PushFailure::Oversize);
  }
  if tx.is_closed() {
    return Err(PushFailure::Closed);
  }
  let limit = limits.lane(lane);
  if !budget.reserve(lane, limit, byte) {
    return Err(PushFailure::Full);
  }
  match tx.try_send(event) {
    Ok(()) => {}
    Err(TrySendErr::Full(_rejected)) => {
      budget.release(lane, byte);
      return Err(PushFailure::Full);
    }
    Err(TrySendErr::Closed(_rejected)) => {
      budget.release(lane, byte);
      return Err(PushFailure::Closed);
    }
  }
  match remote {
    Some((wake, state)) => CoreWakeGate::new_with_state(wake.clone(), state.clone())
      .notify()
      .map_err(PushFailure::Wake),
    None => Ok(()),
  }
}
