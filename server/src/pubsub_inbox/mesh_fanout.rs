//! Cross-core mesh fan-out targets and outcome counters of one worker core.

use core::{
  cell::{Cell, RefCell},
  result::Result as CoreResult,
};
#[cfg(test)]
use std::collections::VecDeque;
use std::rc::Rc;

use anydb_valkey_queue::NoopWake;
use hio::r#trait::RemoteWake;
use hio_sync::Notify;

use crate::{
  error::Result,
  pubsub::MeshEvent,
  pubsub_inbox::{MeshLane, PubSubInbox, PubSubPushHandle, PushFailure},
};

/// Mesh fan-out targets of one worker core.
///
/// The subscriber registry is wake-agnostic, so the typed peer handles live
/// here: a same-thread sibling listener is an inbox plus its local wake signal,
/// while a remote thread is a thread-safe producer handle.
/// One same-thread peer inbox and the local wake signal of its owner.
type PeerSlot<W> = (Rc<RefCell<PubSubInbox<W>>>, Rc<Notify>);

/// Cross-core fan-out outcome counters of one publishing core.
#[derive(Debug, Clone, Copy, Default)]
struct MeshDropStat {
  /// Events dropped because the peer inbox byte budget or ring was full.
  full: usize,
  /// Events dropped because they exceed the peer per-event byte cap.
  oversize: usize,
  /// Events dropped because the peer receiver is gone.
  closed: usize,
  /// Events enqueued on a peer whose remote sleep wake failed.
  wake_fail: usize,
}

impl MeshDropStat {
  /// Adds one classified failure into this tally.
  fn add(&mut self, failure: PushFailure) {
    match failure {
      PushFailure::Full => self.full = self.full.saturating_add(1),
      PushFailure::Oversize => self.oversize = self.oversize.saturating_add(1),
      PushFailure::Closed => self.closed = self.closed.saturating_add(1),
      PushFailure::Wake(_) => self.wake_fail = self.wake_fail.saturating_add(1),
    }
  }

  /// Adds another tally into this one.
  fn merge(&mut self, other: Self) {
    self.full = self.full.saturating_add(other.full);
    self.oversize = self.oversize.saturating_add(other.oversize);
    self.closed = self.closed.saturating_add(other.closed);
    self.wake_fail = self.wake_fail.saturating_add(other.wake_fail);
  }
}

/// Scripted preflight target used to observe single-pass rejection counting.
#[cfg(test)]
struct ScriptProbe {
  /// Remaining preflight results consumed one per precheck call.
  result_li: RefCell<VecDeque<CoreResult<(), PushFailure>>>,
  /// Number of preflight calls issued by the fan-out.
  probe_cnt: Cell<usize>,
}

#[cfg(test)]
impl ScriptProbe {
  /// Builds a probe yielding `result_li` in order.
  fn new(result_li: VecDeque<CoreResult<(), PushFailure>>) -> Self {
    Self {
      result_li: RefCell::new(result_li),
      probe_cnt: Cell::new(0),
    }
  }

  /// Consumes the next scripted result, or reports a closed target.
  fn precheck(&self) -> CoreResult<(), PushFailure> {
    self.probe_cnt.set(self.probe_cnt.get().saturating_add(1));
    match self.result_li.borrow_mut().pop_front() {
      Some(result) => result,
      None => Err(PushFailure::Closed),
    }
  }
}

pub(crate) struct MeshFanout<W: RemoteWake = NoopWake> {
  peer_li: Vec<PeerSlot<W>>,
  remote_peer_li: Vec<PubSubPushHandle<W>>,
  /// Scripted preflight targets for deterministic race probes.
  #[cfg(test)]
  probe_li: Vec<Rc<ScriptProbe>>,
  /// Cross-core push outcomes classified by failure cause.
  drop_stat: Cell<MeshDropStat>,
}

impl<W: RemoteWake> MeshFanout<W> {
  /// Builds an empty mesh target set.
  #[must_use]
  pub(crate) fn new() -> Self {
    Self {
      peer_li: Vec::new(),
      remote_peer_li: Vec::new(),
      #[cfg(test)]
      probe_li: Vec::new(),
      drop_stat: Cell::new(MeshDropStat::default()),
    }
  }

  /// Adds one peer core inbox and its local wake signal when not linked yet.
  pub(crate) fn add_peer(&mut self, peer: Rc<RefCell<PubSubInbox<W>>>, wake: Rc<Notify>) {
    if !self.peer_li.iter().any(|(held, _)| Rc::ptr_eq(held, &peer)) {
      self.peer_li.push((peer, wake));
    }
  }

  /// Registers one thread-safe producer handle of a remote worker core.
  pub(crate) fn add_remote_peer(&mut self, peer: PubSubPushHandle<W>) {
    self.remote_peer_li.push(peer);
  }

  /// Whether any sibling core is linked to this fan-out.
  #[inline]
  #[must_use]
  pub(crate) fn has_peer(&self) -> bool {
    !self.peer_li.is_empty() || !self.remote_peer_li.is_empty()
  }

  /// Fans one event out to every linked peer core.
  ///
  /// Cross-core overflow uses a drop-new policy: when a peer lane is full,
  /// its byte budget cannot hold the event, the event exceeds the per-event
  /// cap, or the peer receiver is gone, only that peer's copy is dropped and
  /// the matching counter advances. Every remaining peer still receives the
  /// event. Replica progress and removal summaries use their own reserved
  /// lanes, so pub/sub backpressure never drops them. A remote wake failure is
  /// counted separately because the event is already enqueued and remains
  /// readable by the owner core. The result is kept `Ok` so peer backpressure
  /// never aborts the publisher or becomes a fatal client connection error.
  pub(crate) fn publish(&self, event: &MeshEvent) -> Result<()> {
    let lane = MeshLane::of_event(event);
    let byte = event.byte_len();
    self.deliver_fanout(event, lane, byte);
    Ok(())
  }

  /// Fans one pub/sub payload out, building the event only when a peer admits.
  ///
  /// The caller supplies the precomputed event width and a builder so a core
  /// with no mesh peers, or with every peer already rejecting the payload,
  /// never clones the channel and payload into a discarded `MeshEvent`.
  pub(crate) fn publish_pub<F>(&self, byte: usize, build: F) -> Result<()>
  where
    F: FnOnce() -> MeshEvent,
  {
    let lane = MeshLane::Pub;
    let probe_li = self
      .peer_li
      .iter()
      .map(|(peer, _)| peer.borrow().precheck_local(lane, byte))
      .chain(
        self
          .remote_peer_li
          .iter()
          .map(|peer| peer.precheck(lane, byte)),
      );
    #[cfg(test)]
    let probe_li = probe_li.chain(self.probe_li.iter().map(|probe| probe.precheck()));
    if !self.admit_any(probe_li) {
      return Ok(());
    }
    let event = build();
    self.deliver_fanout(&event, lane, byte);
    Ok(())
  }

  /// Scans peer probes once, counting every rejection when none admits.
  ///
  /// Each target is probed exactly once per publish: a peer that would recover
  /// between two separate scans still counts as a drop of the event that was
  /// discarded, and every rejected peer's failure cause advances its counter.
  fn admit_any(&self, probe_li: impl Iterator<Item = CoreResult<(), PushFailure>>) -> bool {
    let mut rejected = MeshDropStat::default();
    for probe in probe_li {
      match probe {
        Ok(()) => return true,
        Err(failure) => rejected.add(failure),
      }
    }
    let mut stat = self.drop_stat.get();
    stat.merge(rejected);
    self.drop_stat.set(stat);
    false
  }

  /// Delivers one already-built event to every linked peer core.
  fn deliver_fanout(&self, event: &MeshEvent, lane: MeshLane, byte: usize) {
    for (peer, wake) in &self.peer_li {
      let inbox = peer.borrow();
      let enqueued = if let Err(failure) = inbox.precheck_local(lane, byte) {
        self.note_failure(failure)
      } else {
        match inbox.deliver_local(event.clone()) {
          Ok(()) => true,
          Err(failure) => self.note_failure(failure),
        }
      };
      drop(inbox);
      if enqueued {
        // A subscribed connection may be parked on its read side, so the mesh
        // arrival itself has to wake the peer core before any command reaches
        // it. The connection that drains the inbox resolves every local
        // subscriber and wakes its own session signal.
        wake.notify_waiter_li();
      }
    }
    for peer in &self.remote_peer_li {
      if let Err(failure) = peer.precheck(lane, byte) {
        self.note_failure(failure);
        continue;
      }
      if let Err(failure) = peer.deliver(event.clone()) {
        self.note_failure(failure);
      }
    }
  }

  /// Counts one failed peer delivery and reports whether the event enqueued.
  fn note_failure(&self, failure: PushFailure) -> bool {
    let enqueued = matches!(&failure, PushFailure::Wake(_));
    let mut stat = self.drop_stat.get();
    stat.add(failure);
    self.drop_stat.set(stat);
    enqueued
  }

  /// Total cross-core events dropped before reaching a peer inbox.
  #[inline]
  pub(crate) fn reject_cnt(&self) -> usize {
    let stat = self.drop_stat.get();
    stat
      .full
      .saturating_add(stat.oversize)
      .saturating_add(stat.closed)
  }

  /// Cross-core events dropped because a peer byte budget or ring was full.
  #[inline]
  pub(crate) fn full_cnt(&self) -> usize {
    self.drop_stat.get().full
  }

  /// Cross-core events dropped because they exceeded the peer event cap.
  #[inline]
  pub(crate) fn oversize_cnt(&self) -> usize {
    self.drop_stat.get().oversize
  }

  /// Cross-core events dropped because the peer receiver was gone.
  #[inline]
  pub(crate) fn closed_cnt(&self) -> usize {
    self.drop_stat.get().closed
  }

  /// Cross-core events enqueued while the remote sleep wake failed.
  #[inline]
  pub(crate) fn wake_fail_cnt(&self) -> usize {
    self.drop_stat.get().wake_fail
  }
}

impl Default for MeshFanout<NoopWake> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

#[cfg(test)]
mod tests {
  use core::{cell::Cell, result::Result as CoreResult};
  use std::{collections::VecDeque, mem::size_of, rc::Rc};

  use anydb_base::OrgId;
  use anydb_valkey_queue::NoopWake;
  use hio::ErrorKind;

  use super::{MeshFanout, PushFailure, ScriptProbe};
  use crate::{
    pubsub::{MeshEvent, MeshPub, ReplProg},
    pubsub_inbox::PubSubInbox,
  };

  fn pub_event(payload: Vec<u8>) -> MeshEvent {
    MeshEvent::Pub(MeshPub {
      org_id: OrgId::new(1),
      is_shard: false,
      channel: b"news".to_vec(),
      payload,
    })
  }

  fn repl(ack_cnt: usize, resolved_ts: u64) -> MeshEvent {
    MeshEvent::Repl(ReplProg {
      scope: (1, 2),
      from_core: 3,
      ack_offset_li: vec![0; ack_cnt],
      ack_ts_li: vec![0; ack_cnt],
      resolved_ts,
    })
  }

  fn pub_byte(channel_len: usize, payload_len: usize) -> usize {
    size_of::<MeshEvent>()
      .saturating_add(channel_len)
      .saturating_add(payload_len)
  }

  #[test]
  fn mesh_fanout_classifies_repl_rejection() {
    let mut fanout = MeshFanout::<NoopWake>::new();
    let inbox = PubSubInbox::with_byte_budget(4096, 1024);
    let handle = inbox.sender();
    let mut accepted = 0_u64;
    while handle.push(repl(8, accepted)).is_ok() {
      accepted = accepted.saturating_add(1);
    }
    assert!(accepted > 0, "replication lane admitted no event");
    fanout.add_remote_peer(inbox.sender());
    fanout.publish(&repl(8, 99)).expect("full repl publish");
    assert_eq!(fanout.full_cnt(), 1);
    assert_eq!(fanout.oversize_cnt(), 0);
    assert_eq!(fanout.reject_cnt(), 1);
    fanout
      .publish(&repl(128, 10))
      .expect("oversize repl publish");
    assert_eq!(fanout.full_cnt(), 1);
    assert_eq!(fanout.oversize_cnt(), 1);
    assert_eq!(fanout.reject_cnt(), 2);
  }

  #[test]
  fn mesh_fanout_repl_summaries_survive_full_pub_lane() {
    let mut fanout = MeshFanout::<NoopWake>::new();
    let inbox = PubSubInbox::with_byte_budget(4096, 1024);
    fanout.add_remote_peer(inbox.sender());
    for i in 0..64_u8 {
      fanout
        .publish(&pub_event(vec![i; 800]))
        .expect("pub event publish");
      if fanout.full_cnt() > 0 {
        break;
      }
    }
    let full_at_full = fanout.full_cnt();
    assert!(full_at_full > 0, "pub lane did not fill");
    fanout
      .publish(&repl(0, 77))
      .expect("removal summary publish");
    fanout
      .publish(&repl(1, 88))
      .expect("progress summary publish");
    assert_eq!(
      fanout.full_cnt(),
      full_at_full,
      "repl lanes must not be rejected by a full pub lane"
    );
    let mut saw_removal = false;
    let mut saw_progress = false;
    while let Some(event) = inbox.try_pop() {
      if let MeshEvent::Repl(prog) = event {
        match prog.resolved_ts {
          77 => {
            assert!(prog.ack_offset_li.is_empty());
            saw_removal = true;
          }
          88 => {
            assert!(!prog.ack_offset_li.is_empty());
            saw_progress = true;
          }
          _ => {}
        }
      }
    }
    assert!(saw_removal, "replica removal summary was dropped");
    assert!(saw_progress, "replica progress summary was dropped");
    assert_eq!(inbox.pending_byte(), 0);
    assert_eq!(inbox.pending_cnt(), 0);
  }

  #[test]
  fn mesh_fanout_publish_pub_skips_build_without_accepting_peer() {
    let mut fanout = MeshFanout::<NoopWake>::new();
    let built = Cell::new(0_usize);
    fanout
      .publish_pub(pub_byte(4, 1024), || {
        built.set(built.get().saturating_add(1));
        pub_event(vec![0; 1024])
      })
      .expect("empty fanout publishes");
    assert_eq!(built.get(), 0, "no-peer publish cloned the payload");

    let inbox = PubSubInbox::with_byte_budget(4096, 1024);
    let handle = inbox.sender();
    fanout.add_remote_peer(inbox.sender());
    fanout
      .publish_pub(pub_byte(4, 1024), || {
        built.set(built.get().saturating_add(1));
        pub_event(vec![1; 1024])
      })
      .expect("oversize fanout publishes");
    assert_eq!(built.get(), 0, "oversize publish cloned the payload");
    assert_eq!(fanout.oversize_cnt(), 1);

    while handle.push(pub_event(vec![2; 64])).is_ok() {}
    let full_before = fanout.full_cnt();
    fanout
      .publish_pub(pub_byte(4, 64), || {
        built.set(built.get().saturating_add(1));
        pub_event(vec![3; 64])
      })
      .expect("full fanout publishes");
    assert_eq!(built.get(), 0, "all-rejected publish cloned the payload");
    assert!(fanout.full_cnt() > full_before);

    while inbox.try_pop().is_some() {}
    fanout
      .publish_pub(pub_byte(4, 64), || {
        built.set(built.get().saturating_add(1));
        pub_event(vec![4; 64])
      })
      .expect("admitted fanout publishes");
    assert_eq!(built.get(), 1);
    assert!(inbox.try_pop().is_some());
  }

  #[test]
  fn publish_pub_counts_full_peer_without_building_event() {
    let mut fanout = MeshFanout::<NoopWake>::new();
    let inbox = PubSubInbox::with_byte_budget(4096, 1024);
    let handle = inbox.sender();
    while handle.push(pub_event(vec![2; 64])).is_ok() {}
    assert_eq!(
      handle
        .push(pub_event(vec![2; 64]))
        .err()
        .map(|err| err.kind()),
      Some(ErrorKind::WouldBlock)
    );
    fanout.add_remote_peer(inbox.sender());
    let built = Cell::new(0_usize);
    fanout
      .publish_pub(pub_byte(4, 64), || {
        built.set(built.get().saturating_add(1));
        pub_event(vec![3; 64])
      })
      .expect("full publish");
    assert_eq!(built.get(), 0, "rejected publish built the event");
    assert_eq!(fanout.full_cnt(), 1);
    assert_eq!(fanout.reject_cnt(), 1);

    while inbox.try_pop().is_some() {}
    fanout
      .publish_pub(pub_byte(4, 64), || {
        built.set(built.get().saturating_add(1));
        pub_event(vec![4; 64])
      })
      .expect("recovered publish");
    assert_eq!(built.get(), 1);
    assert_eq!(fanout.full_cnt(), 1);
    assert_eq!(fanout.reject_cnt(), 1);
    assert!(inbox.try_pop().is_some());
  }

  #[test]
  fn publish_pub_counts_peer_that_recovers_between_probe() {
    let built = Cell::new(0_usize);
    let script: VecDeque<CoreResult<(), PushFailure>> = [Err(ErrorKind::WouldBlock), Ok(())]
      .into_iter()
      .map(|result| match result {
        Ok(()) => Ok(()),
        Err(ErrorKind::WouldBlock) => Err(PushFailure::Full),
        Err(ErrorKind::BrokenPipe) => Err(PushFailure::Closed),
        Err(_) => Err(PushFailure::Oversize),
      })
      .collect();
    let probe = Rc::new(ScriptProbe::new(script));
    let mut fanout = MeshFanout::<NoopWake>::new();
    fanout.probe_li.push(Rc::clone(&probe));
    fanout
      .publish_pub(pub_byte(4, 64), || {
        built.set(built.get().saturating_add(1));
        pub_event(vec![1; 64])
      })
      .expect("scripted publish");
    assert_eq!(probe.probe_cnt.get(), 1, "each peer must be probed once");
    assert_eq!((fanout.full_cnt(), fanout.reject_cnt()), (1, 1));
    assert_eq!(built.get(), 0, "rejected event must not be built");
  }
}
