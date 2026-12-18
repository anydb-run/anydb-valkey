use core::{
  cell::RefCell,
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{collections::BTreeMap, rc::Rc};

use anydb_base::{EngineKind, KeyspaceId, KeyspaceSlot, Tso};
use anydb_cdc::SafePointRegistration;
use anydb_kv::{GcBarrier, GcCoordinator, GcPd, GcState, KvResult, TxnSafePointAdvance};
use anydb_valkey_repl::{BarrierState, Error, SnapshotBarrier};
use anydb_valkey_store::ValkeyKeyspace;

/// Test-only in-process PD 9 barrier mock.
#[derive(Debug, Clone, Default)]
struct LocalBarrierPd {
  state: Rc<RefCell<LocalBarrierState>>,
}

#[derive(Debug, Default)]
struct LocalBarrierState {
  barrier_map: BTreeMap<(u32, String), GcBarrier>,
}

impl LocalBarrierPd {
  fn new() -> Self {
    Self::default()
  }

  fn barrier_floor(&self, keyspace_id: u32) -> u64 {
    self
      .state
      .borrow()
      .barrier_map
      .iter()
      .filter(|((keyspace, _), _)| *keyspace == keyspace_id)
      .map(|(_, barrier)| barrier.barrier_ts)
      .min()
      .unwrap_or(0)
  }
}

impl GcPd for LocalBarrierPd {
  async fn get_gc_state(&self, keyspace_id: u32) -> KvResult<GcState> {
    let barrier_li = self
      .state
      .borrow()
      .barrier_map
      .iter()
      .filter(|((keyspace, _), _)| *keyspace == keyspace_id)
      .map(|(_, barrier)| barrier.clone())
      .collect();
    Ok(GcState {
      is_keyspace_level_gc: true,
      txn_safe_point: 0,
      gc_safe_point: 0,
      barrier_li,
    })
  }

  async fn advance_txn_safe_point(
    &self,
    _keyspace_id: u32,
    target: u64,
  ) -> KvResult<TxnSafePointAdvance> {
    Ok(TxnSafePointAdvance {
      old_txn_safe_point: target,
      new_txn_safe_point: target,
      blocker_description: String::from("local valkey snapshot barrier"),
    })
  }

  async fn set_gc_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    barrier_ts: u64,
    ttl_second: i64,
  ) -> KvResult<GcBarrier> {
    GcCoordinator::validate_service_id(keyspace_id, barrier_id)?;
    let barrier = GcBarrier {
      barrier_id: barrier_id.to_owned(),
      barrier_ts,
      ttl_second,
    };
    self
      .state
      .borrow_mut()
      .barrier_map
      .insert((keyspace_id, barrier_id.to_owned()), barrier.clone());
    Ok(barrier)
  }

  async fn delete_gc_barrier(&self, keyspace_id: u32, barrier_id: &str) -> KvResult<()> {
    GcCoordinator::validate_service_id(keyspace_id, barrier_id)?;
    self
      .state
      .borrow_mut()
      .barrier_map
      .remove(&(keyspace_id, barrier_id.to_owned()));
    Ok(())
  }
}

/// In-memory PD 9 barrier registry shared by one test.
#[derive(Clone, Default)]
struct MemoryPd {
  state: Rc<RefCell<PdState>>,
}

#[derive(Default)]
struct PdState {
  barrier_map: BTreeMap<(u32, String), GcBarrier>,
  txn_safe_point: BTreeMap<u32, u64>,
}

impl MemoryPd {
  fn barrier_ts(&self, keyspace_id: u32, service_id: &str) -> Option<u64> {
    self
      .state
      .borrow()
      .barrier_map
      .get(&(keyspace_id, service_id.to_owned()))
      .map(|barrier| barrier.barrier_ts)
  }
}

impl GcPd for MemoryPd {
  async fn get_gc_state(&self, keyspace_id: u32) -> KvResult<GcState> {
    let state = self.state.borrow();
    let barrier_li = state
      .barrier_map
      .iter()
      .filter(|((keyspace, _), _)| *keyspace == keyspace_id)
      .map(|(_, barrier)| barrier.clone())
      .collect();
    Ok(GcState {
      is_keyspace_level_gc: true,
      txn_safe_point: state.txn_safe_point.get(&keyspace_id).copied().unwrap_or(0),
      gc_safe_point: 0,
      barrier_li,
    })
  }

  async fn advance_txn_safe_point(
    &self,
    keyspace_id: u32,
    target: u64,
  ) -> KvResult<TxnSafePointAdvance> {
    let mut state = self.state.borrow_mut();
    let old = state
      .txn_safe_point
      .insert(keyspace_id, target)
      .unwrap_or(0);
    Ok(TxnSafePointAdvance {
      old_txn_safe_point: old,
      new_txn_safe_point: target,
      blocker_description: String::new(),
    })
  }

  async fn set_gc_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    barrier_ts: u64,
    ttl_second: i64,
  ) -> KvResult<GcBarrier> {
    GcCoordinator::validate_service_id(keyspace_id, barrier_id)?;
    let barrier = GcBarrier {
      barrier_id: barrier_id.to_owned(),
      barrier_ts,
      ttl_second,
    };
    self
      .state
      .borrow_mut()
      .barrier_map
      .insert((keyspace_id, barrier_id.to_owned()), barrier.clone());
    Ok(barrier)
  }

  async fn delete_gc_barrier(&self, keyspace_id: u32, barrier_id: &str) -> KvResult<()> {
    GcCoordinator::validate_service_id(keyspace_id, barrier_id)?;
    self
      .state
      .borrow_mut()
      .barrier_map
      .remove(&(keyspace_id, barrier_id.to_owned()));
    Ok(())
  }
}

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(value) = fut.as_mut().poll(&mut cx) {
      return value;
    }
  }
}

fn keyspace() -> ValkeyKeyspace {
  ValkeyKeyspace::new(KeyspaceId::new(6).unwrap(), "valkey")
}

#[test]
fn barrier_lifecycle_registers_advances_and_releases_on_pd() {
  let pd = MemoryPd::default();
  let mut barrier = SnapshotBarrier::new(&keyspace(), 9, 42, Tso::new(100)).unwrap();
  assert_eq!(barrier.state(), BarrierState::Idle);
  assert!(!barrier.is_pinned());

  assert_eq!(block_on(barrier.pin_pd(&pd)).unwrap(), Tso::new(100));
  assert_eq!(barrier.state(), BarrierState::Pinned);
  assert!(barrier.is_pinned());
  assert_eq!(barrier.pinned_ts(), Tso::new(100));
  let service_id = barrier.registration().service_id().to_owned();
  assert_eq!(pd.barrier_ts(6, &service_id), Some(100));

  assert_eq!(
    block_on(barrier.advance_pd(&pd, Tso::new(200))).unwrap(),
    Tso::new(200)
  );
  assert_eq!(barrier.pinned_ts(), Tso::new(200));
  assert_eq!(pd.barrier_ts(6, &service_id), Some(200));

  assert_eq!(block_on(barrier.release_pd(&pd)).unwrap(), Tso::ZERO);
  assert_eq!(barrier.state(), BarrierState::Released);
  assert_eq!(pd.barrier_ts(6, &service_id), None);
}

#[test]
fn illegal_transitions_never_touch_pd() {
  let pd = MemoryPd::default();
  let mut barrier = SnapshotBarrier::new(&keyspace(), 9, 42, Tso::new(100)).unwrap();
  assert!(matches!(
    block_on(barrier.advance_pd(&pd, Tso::new(200))),
    Err(Error::Barrier(_))
  ));
  assert!(matches!(
    block_on(barrier.release_pd(&pd)),
    Err(Error::Barrier(_))
  ));
  block_on(barrier.pin_pd(&pd)).unwrap();
  assert!(matches!(
    block_on(barrier.pin_pd(&pd)),
    Err(Error::Barrier(_))
  ));
  block_on(barrier.advance_pd(&pd, Tso::new(200))).unwrap();
  assert!(matches!(
    block_on(barrier.advance_pd(&pd, Tso::new(150))),
    Err(Error::Barrier(_))
  ));
  assert!(matches!(
    block_on(barrier.advance_pd(&pd, Tso::ZERO)),
    Err(Error::Barrier(_))
  ));
}

#[test]
fn cancel_releases_an_armed_barrier_from_pd() {
  let pd = MemoryPd::default();
  let mut barrier = SnapshotBarrier::new(&keyspace(), 9, 42, Tso::new(100)).unwrap();
  assert!(matches!(
    block_on(barrier.cancel_pd(&pd)),
    Err(Error::Barrier(_))
  ));
  block_on(barrier.pin_pd(&pd)).unwrap();
  let service_id = barrier.registration().service_id().to_owned();
  block_on(barrier.cancel_pd(&pd)).unwrap();
  assert_eq!(barrier.state(), BarrierState::Released);
  assert!(!barrier.is_pinned());
  assert_eq!(pd.barrier_ts(6, &service_id), None);
}

#[test]
fn registration_is_keyspace_slot_and_node_namespaced() {
  let keyspace = keyspace();
  let barrier = SnapshotBarrier::new(&keyspace, 9, 42, Tso::new(100)).unwrap();
  let registration = barrier.registration();
  assert_eq!(registration.keyspace_id(), 6);
  assert_eq!(registration.slot_id(), 9);
  assert_eq!(registration.node_nonce(), 42);
  assert_eq!(registration.engine(), Some(EngineKind::Valkey));
  assert_eq!(
    registration.slot(),
    KeyspaceSlot::Engine(EngineKind::Valkey)
  );
  assert!(registration.service_id().contains("valkey"));
  assert!(SafePointRegistration::is_namespaced(
    6,
    registration.service_id()
  ));
  assert!(!SafePointRegistration::is_namespaced(
    7,
    registration.service_id()
  ));
  assert!(registration.matches(keyspace.codec(), KeyspaceSlot::Engine(EngineKind::Valkey)));

  let other = SnapshotBarrier::new(&keyspace, 9, 43, Tso::new(100)).unwrap();
  assert_ne!(
    registration.service_id(),
    other.registration().service_id(),
    "two compute nodes must not share a barrier id"
  );
}

#[test]
fn zero_watermark_is_rejected_before_pin() {
  assert!(matches!(
    SnapshotBarrier::new(&keyspace(), 9, 42, Tso::ZERO),
    Err(Error::Barrier(_))
  ));
}

#[test]
fn registration_handoff_round_trips_the_real_registration() {
  let keyspace = keyspace();
  let registration = SafePointRegistration::new(
    keyspace.codec(),
    KeyspaceSlot::Engine(EngineKind::Valkey),
    9,
    42,
  );
  let barrier = SnapshotBarrier::from_registration(registration.clone(), Tso::new(10)).unwrap();
  assert_eq!(barrier.registration(), &registration);
  assert_eq!(barrier.safe_point(), Tso::new(10));
  assert_eq!(barrier.into_registration(), registration);
}

#[test]
fn foreign_or_zero_watermark_registrations_are_rejected() {
  let keyspace = keyspace();
  let sys = SafePointRegistration::new(keyspace.codec(), KeyspaceSlot::Sys, 1, 2);
  assert!(matches!(
    SnapshotBarrier::from_registration(sys, Tso::new(1)),
    Err(Error::Barrier(_))
  ));
  let valkey = SafePointRegistration::new(
    keyspace.codec(),
    KeyspaceSlot::Engine(EngineKind::Valkey),
    1,
    2,
  );
  assert!(matches!(
    SnapshotBarrier::from_registration(valkey, Tso::ZERO),
    Err(Error::Barrier(_))
  ));
}

#[test]
fn local_barrier_pd_pins_and_releases_the_snapshot_floor() {
  let pd = LocalBarrierPd::new();
  let keyspace = keyspace();
  let keyspace_id = keyspace.codec().id().get();
  assert_eq!(pd.barrier_floor(keyspace_id), 0);
  let mut barrier = SnapshotBarrier::new(&keyspace, 9, 42, Tso::new(100)).unwrap();
  block_on(barrier.pin_pd(&pd)).expect("pin");
  assert_eq!(pd.barrier_floor(keyspace_id), 100);
  assert!(barrier.is_pinned());
  block_on(barrier.release_pd(&pd)).expect("release");
  assert_eq!(pd.barrier_floor(keyspace_id), 0);
  assert_eq!(barrier.state(), BarrierState::Released);
}
