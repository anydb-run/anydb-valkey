//! Shared probe client and fixtures of streaming store tests.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_kv::{
  GetReq, KvClient, KvError, KvResult, MutOp, ScanReq,
  rpc::{CommitReq, CommitResp, FlushReq, KvTxnRpc, PrewriteReq, PrewriteResp, RollbackReq},
};
use anydb_kv_mock::{MockCluster, MockTiKvClient, PairLi, ValueLi};
use anydb_valkey_store::{
  GcDrain, SetCfg, ValkeyKeyspace, ValkeyStore, meta_key, parse_version_key,
};

use super::fixture::{block_on, db, now_ms, org, phys};
use crate::support::{KvClientHook, ProxyKvClient};

pub(super) const PROBE_BYTE_LIMIT: usize = 1 << 20;
pub(super) const INLINE_LIMIT: usize = 8 * 1_024;

/// Concurrent write injected while one streaming flush is in progress.
#[derive(Clone)]
pub(super) enum RaceWrite {
  /// Adds one set member to the destination.
  Sadd {
    /// Destination key.
    dst: Vec<u8>,
    /// Member written concurrently.
    member: Vec<u8>,
  },
  /// Replaces the destination string value.
  Set {
    /// Destination key.
    dst: Vec<u8>,
    /// New inline value.
    value: Vec<u8>,
  },
  /// Deletes the destination as lazy expiry cleanup would.
  Del {
    /// Destination key.
    dst: Vec<u8>,
  },
}

/// Concurrent write injected while one streaming flush is in progress.
#[derive(Clone)]
pub(super) struct FlushRace {
  /// Flush call number that triggers the competing write.
  pub(super) flush_at: u64,
  /// Competing write to run.
  pub(super) action: RaceWrite,
  /// Whether the competing write already ran.
  pub(super) done: bool,
}

#[derive(Default)]
pub(super) struct ProbeState {
  /// Keys carried by every prewrite request.
  pub(super) prewrite_key_li: Vec<Vec<u8>>,
  /// Primary key carried by every prewrite request.
  pub(super) prewrite_primary_li: Vec<Vec<u8>>,
  /// Keys carried by every flush request.
  pub(super) flush_key_li: Vec<Vec<u8>>,
  /// Primary key carried by every flush request.
  pub(super) flush_primary_li: Vec<Vec<u8>>,
  /// Optional concurrent write injected at one flush call.
  pub(super) race: Option<FlushRace>,
  pub(super) get_req_cnt: u64,
  pub(super) max_get_key_byte_cnt: usize,
  pub(super) max_get_value_byte_cnt: usize,
  pub(super) max_get_row_cnt: usize,
  pub(super) max_scan_byte_cnt: usize,
  pub(super) flush_req_cnt: u64,
  pub(super) commit_shared_lock_cnt: u64,
  pub(super) max_flush_mutation_cnt: usize,
  pub(super) max_flush_mutation_byte_cnt: usize,
  pub(super) rollback_req_cnt: u64,
  pub(super) commit_req_cnt: u64,
  pub(super) fail_flush_at: u64,
}

#[derive(Clone)]
pub(super) struct ProbeHook {
  pub(super) state: Rc<RefCell<ProbeState>>,
  pub(super) cluster: MockCluster,
  pub(super) keyspace: ValkeyKeyspace,
}

pub(super) type ProbeClient = ProxyKvClient<ProbeHook>;

impl ProbeClient {
  fn new_probe(inner: MockTiKvClient, cluster: MockCluster, keyspace: ValkeyKeyspace) -> Self {
    ProxyKvClient::new(
      inner,
      ProbeHook {
        state: Rc::new(RefCell::new(ProbeState::default())),
        cluster,
        keyspace,
      },
    )
  }

  pub(super) fn reset(&self) {
    let mut state = self.state.borrow_mut();
    state.get_req_cnt = 0;
    state.max_get_key_byte_cnt = 0;
    state.max_get_value_byte_cnt = 0;
    state.max_get_row_cnt = 0;
    state.max_scan_byte_cnt = 0;
    state.flush_req_cnt = 0;
    state.commit_shared_lock_cnt = 0;
    state.max_flush_mutation_cnt = 0;
    state.max_flush_mutation_byte_cnt = 0;
    state.rollback_req_cnt = 0;
    state.commit_req_cnt = 0;
    state.prewrite_key_li.clear();
    state.prewrite_primary_li.clear();
    state.flush_key_li.clear();
    state.flush_primary_li.clear();
    state.race = None;
  }

  /// Schedules a competing set member write at the requested flush call.
  pub(super) fn race_write_at_flush(&self, flush_at: u64, dst: &[u8], member: &[u8]) {
    self.schedule_race(
      flush_at,
      RaceWrite::Sadd {
        dst: dst.to_vec(),
        member: member.to_vec(),
      },
    );
  }

  /// Schedules a competing string replacement at the requested flush call.
  pub(super) fn race_set_at_flush(&self, flush_at: u64, dst: &[u8], value: &[u8]) {
    self.schedule_race(
      flush_at,
      RaceWrite::Set {
        dst: dst.to_vec(),
        value: value.to_vec(),
      },
    );
  }

  /// Schedules a competing destination delete at the requested flush call.
  pub(super) fn race_del_at_flush(&self, flush_at: u64, dst: &[u8]) {
    self.schedule_race(flush_at, RaceWrite::Del { dst: dst.to_vec() });
  }

  fn schedule_race(&self, flush_at: u64, action: RaceWrite) {
    self.state.borrow_mut().race = Some(FlushRace {
      flush_at,
      action,
      done: false,
    });
  }
}

impl KvClientHook for ProbeHook {
  async fn on_prewrite(&self, inner: &MockTiKvClient, req: PrewriteReq) -> KvResult<PrewriteResp> {
    {
      let mut state = self.state.borrow_mut();
      state
        .prewrite_key_li
        .extend(req.mutation_li.iter().map(|entry| entry.key.clone()));
      state.prewrite_primary_li.push(req.primary.clone());
    }
    if req
      .mutation_li
      .iter()
      .any(|entry| entry.op == MutOp::SharedLock)
    {
      let mut state = self.state.borrow_mut();
      state.commit_shared_lock_cnt = state.commit_shared_lock_cnt.saturating_add(1);
    }
    inner.prewrite(req).await
  }

  async fn on_commit(&self, inner: &MockTiKvClient, req: CommitReq) -> KvResult<CommitResp> {
    {
      let mut state = self.state.borrow_mut();
      state.commit_req_cnt = state.commit_req_cnt.saturating_add(1);
    }
    inner.commit(req).await
  }

  async fn on_rollback(&self, inner: &MockTiKvClient, req: RollbackReq) -> KvResult<()> {
    {
      let mut state = self.state.borrow_mut();
      state.rollback_req_cnt = state.rollback_req_cnt.saturating_add(1);
    }
    inner.rollback(req).await
  }

  async fn on_flush(&self, inner: &MockTiKvClient, req: FlushReq) -> KvResult<()> {
    let race = {
      let mut state = self.state.borrow_mut();
      state.flush_req_cnt = state.flush_req_cnt.saturating_add(1);
      let cnt = req.mutation_li.len();
      state.max_flush_mutation_cnt = state.max_flush_mutation_cnt.max(cnt);
      let byte_cnt: usize = req
        .mutation_li
        .iter()
        .map(|entry| entry.key.len().saturating_add(entry.value.len()))
        .sum();
      state.max_flush_mutation_byte_cnt = state.max_flush_mutation_byte_cnt.max(byte_cnt);
      state
        .flush_key_li
        .extend(req.mutation_li.iter().map(|entry| entry.key.clone()));
      state.flush_primary_li.push(req.primary.clone());
      if state.fail_flush_at != 0 && state.flush_req_cnt == state.fail_flush_at {
        return Err(KvError::Conflict);
      }
      let flush_cnt = state.flush_req_cnt;
      match state.race.as_mut() {
        Some(race) if race.flush_at == flush_cnt && !race.done => {
          race.done = true;
          Some(race.action.clone())
        }
        _ => None,
      }
    };
    if let Some(action) = race {
      let client = MockTiKvClient::new(self.cluster.clone(), self.keyspace.codec().clone());
      let store = ValkeyStore::new(client, self.keyspace.clone(), org(), db())
        .map_err(|_| KvError::RegionError("race store failed"))?;
      match action {
        RaceWrite::Sadd { dst, member } => store
          .sadd(&dst, &[member])
          .await
          .map(|_| ())
          .map_err(|_| KvError::RegionError("race write failed"))?,
        RaceWrite::Set { dst, value } => store
          .set(&dst, &value, SetCfg::default())
          .await
          .map(|_| ())
          .map_err(|_| KvError::RegionError("race write failed"))?,
        RaceWrite::Del { dst } => store
          .del(&[dst])
          .await
          .map(|_| ())
          .map_err(|_| KvError::RegionError("race write failed"))?,
      }
    }
    inner.flush(req).await
  }

  async fn on_get(&self, inner: &MockTiKvClient, req: GetReq) -> KvResult<ValueLi> {
    {
      let mut state = self.state.borrow_mut();
      state.get_req_cnt = state.get_req_cnt.saturating_add(1);
      let prefix_byte = self.keyspace.codec().prefix().len();
      let byte_cnt: usize = req
        .key_li
        .iter()
        .map(|key| key.len().saturating_add(prefix_byte))
        .sum();
      state.max_get_key_byte_cnt = state.max_get_key_byte_cnt.max(byte_cnt);
      state.max_get_row_cnt = state.max_get_row_cnt.max(req.key_li.len());
    }
    let value_li = inner.get(req).await?;
    let value_byte: usize = value_li.iter().flatten().map(Vec::len).sum();
    let mut state = self.state.borrow_mut();
    state.max_get_value_byte_cnt = state.max_get_value_byte_cnt.max(value_byte);
    drop(state);
    Ok(value_li)
  }

  async fn on_scan(&self, inner: &MockTiKvClient, req: ScanReq) -> KvResult<PairLi> {
    let pair_li = inner.scan(req).await?;
    let byte_cnt: usize = pair_li
      .iter()
      .map(|(key, value)| key.len() + value.len())
      .sum();
    let mut state = self.state.borrow_mut();
    state.max_scan_byte_cnt = state.max_scan_byte_cnt.max(byte_cnt);
    drop(state);
    Ok(pair_li)
  }

  async fn on_scan_reverse(&self, inner: &MockTiKvClient, req: ScanReq) -> KvResult<PairLi> {
    let pair_li = inner.scan_reverse(req).await?;
    let byte_cnt: usize = pair_li
      .iter()
      .map(|(key, value)| key.len() + value.len())
      .sum();
    let mut state = self.state.borrow_mut();
    state.max_scan_byte_cnt = state.max_scan_byte_cnt.max(byte_cnt);
    drop(state);
    Ok(pair_li)
  }

  async fn on_scan_byte(
    &self,
    inner: &MockTiKvClient,
    req: ScanReq,
    byte_max: usize,
  ) -> KvResult<PairLi> {
    let pair_li = inner.scan_byte(req, byte_max).await?;
    let byte_cnt: usize = pair_li
      .iter()
      .map(|(key, value)| key.len() + value.len())
      .sum();
    let mut state = self.state.borrow_mut();
    state.max_scan_byte_cnt = state.max_scan_byte_cnt.max(byte_cnt);
    drop(state);
    Ok(pair_li)
  }
}

pub(super) struct ProbeFixture {
  pub(super) store: ValkeyStore<ProbeClient>,
  pub(super) client: ProbeClient,
  pub(super) cluster: MockCluster,
  pub(super) keyspace: ValkeyKeyspace,
}

pub(super) fn probe_fixture() -> ProbeFixture {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let inner = MockTiKvClient::new(cluster.clone(), keyspace.codec().clone());
  let client = ProbeClient::new_probe(inner, cluster.clone(), keyspace.clone());
  let store = ValkeyStore::new(client.clone(), keyspace.clone(), org(), db())
    .unwrap()
    .with_clock(now_ms);
  ProbeFixture {
    store,
    client,
    cluster,
    keyspace,
  }
}

pub(super) fn probe_fixture_with_inline_max_byte(inline_max_byte: usize) -> ProbeFixture {
  let f = probe_fixture();
  let store = ValkeyStore::new(f.client.clone(), f.keyspace.clone(), org(), db())
    .unwrap()
    .with_clock(now_ms)
    .with_inline_max_byte(inline_max_byte);
  ProbeFixture { store, ..f }
}

pub(super) fn member_li(prefix: &str, cnt: usize) -> Vec<Vec<u8>> {
  (0..cnt)
    .map(|idx| format!("{prefix}{idx:05}").into_bytes())
    .collect()
}

pub(super) fn padded_member_li(prefix: &str, cnt: usize, byte_len: usize) -> Vec<Vec<u8>> {
  (0..cnt)
    .map(|idx| {
      let mut member = format!("{prefix}{idx:05}").into_bytes();
      member.resize(byte_len, b'x');
      member
    })
    .collect()
}

pub(super) fn sorted(mut member_li: Vec<Vec<u8>>) -> Vec<Vec<u8>> {
  member_li.sort();
  member_li
}

pub(super) fn drain_all(store: &ValkeyStore<ProbeClient>) -> GcDrain {
  let mut total = GcDrain::default();
  for _ in 0..64 {
    let drain = block_on(store.drain_gc(16)).unwrap();
    total.task_cnt += drain.task_cnt;
    if drain.task_cnt == 0 {
      break;
    }
  }
  total
}

pub(super) fn version_key_li(f: &ProbeFixture) -> Vec<Vec<u8>> {
  let ts = f.cluster.tso_one();
  let mut key_li: Vec<Vec<u8>> = f
    .cluster
    .key_li()
    .into_iter()
    .filter(|key| {
      f.cluster.get_value(key, ts).is_some()
        && f
          .keyspace
          .strip(key)
          .is_ok_and(|logical| parse_version_key(logical).is_some())
    })
    .collect();
  key_li.sort();
  key_li
}

pub(super) fn raw_meta(f: &ProbeFixture, key: &[u8]) -> Option<Vec<u8>> {
  let physical = f.keyspace.pack(&meta_key(org(), phys(), key));
  f.cluster.get_value(&physical, f.cluster.tso_one())
}

pub(super) fn raw_key(f: &ProbeFixture, key: &[u8]) -> Option<Vec<u8>> {
  let physical = f.keyspace.pack(key);
  f.cluster.get_value(&physical, f.cluster.tso_one())
}
