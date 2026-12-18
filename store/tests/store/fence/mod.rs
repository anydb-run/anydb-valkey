//! Deterministic prewrite pauses and tracing for sharded-counter conflicts.

mod counter;
mod retire;

use core::{
  cell::RefCell,
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::rc::Rc;

use anydb_base::DatabaseId;
use anydb_kv::{
  GetReq, KvClient, KvResult,
  rpc::{KvTxnRpc, PrewriteReq, PrewriteResp},
};
use anydb_kv_mock::{MockTiKvClient, ValueLi};
use anydb_valkey_store::{
  CounterDelta, DbMapEntry, KeyValue, SubTag, ValkeyStore, ZItem, counter_slot_key, db_map_encode,
  db_map_key, encode_meta, meta_key, parse_version_key, version_end, version_start,
};

use crate::{
  fixture::{Fixture, db, now_ms, org, phys},
  support::{KvClientHook, ProxyKvClient},
};

#[derive(Default)]
struct TraceState {
  read_key_li: Vec<Vec<u8>>,
  prewrite_key_li: Vec<Vec<u8>>,
  max_prewrite_batch_cnt: usize,
  pause_next_prewrite: bool,
  paused: bool,
  released: bool,
  waker: Option<Waker>,
}

/// Mock KV client wrapper recording reads/prewrites and supporting deterministic
/// pauses right before `prewrite` so two async commands overlap at one snapshot.
#[derive(Clone, Default)]
pub(super) struct TracingHook {
  state: Rc<RefCell<TraceState>>,
}

pub(super) type TracingClient = ProxyKvClient<TracingHook>;

impl KvClientHook for TracingHook {
  async fn on_prewrite(&self, inner: &MockTiKvClient, req: PrewriteReq) -> KvResult<PrewriteResp> {
    let should_pause = {
      let mut state = self.state.borrow_mut();
      state.max_prewrite_batch_cnt = state.max_prewrite_batch_cnt.max(req.mutation_li.len());
      for entry in req.mutation_li.iter() {
        state.prewrite_key_li.push(entry.key.clone());
      }
      if state.pause_next_prewrite {
        state.pause_next_prewrite = false;
        state.paused = true;
        if let Some(waker) = state.waker.take() {
          waker.wake();
        }
        true
      } else {
        false
      }
    };
    if should_pause {
      WaitFlag {
        state: Rc::clone(&self.state),
        check_paused: false,
      }
      .await;
    }
    inner.prewrite(req).await
  }

  async fn on_get(&self, inner: &MockTiKvClient, req: GetReq) -> KvResult<ValueLi> {
    {
      let mut state = self.state.borrow_mut();
      state.read_key_li.extend(req.key_li.iter().cloned());
    }
    inner.get(req).await
  }
}

impl TracingClient {
  fn new_tracing(inner: MockTiKvClient) -> Self {
    ProxyKvClient::new(inner, TracingHook::default())
  }

  fn reset_trace(&self) {
    let mut state = self.state.borrow_mut();
    state.read_key_li.clear();
    state.prewrite_key_li.clear();
    state.max_prewrite_batch_cnt = 0;
  }

  fn counter_read_cnt(&self, version: u64) -> usize {
    self
      .state
      .borrow()
      .read_key_li
      .iter()
      .filter(|key| {
        parse_version_key(key)
          .is_some_and(|parsed| parsed.version == version && parsed.sub_tag == SubTag::Counter)
      })
      .count()
  }

  fn has_meta_prewrite(&self, key: &[u8]) -> bool {
    let target = meta_key(org(), phys(), key);
    self.state.borrow().prewrite_key_li.contains(&target)
  }

  pub(super) fn prewrite_key_li(&self) -> Vec<Vec<u8>> {
    self.state.borrow().prewrite_key_li.clone()
  }

  pub(super) fn max_prewrite_batch_cnt(&self) -> usize {
    self.state.borrow().max_prewrite_batch_cnt
  }

  pub(super) fn pause_next_prewrite(&self) {
    let mut state = self.state.borrow_mut();
    state.pause_next_prewrite = true;
    state.paused = false;
    state.released = false;
    state.waker = None;
  }

  pub(super) async fn wait_until_paused(&self) {
    WaitFlag {
      state: Rc::clone(&self.state),
      check_paused: true,
    }
    .await;
  }

  pub(super) fn release_prewrite(&self) {
    let mut state = self.state.borrow_mut();
    state.released = true;
    if let Some(waker) = state.waker.take() {
      waker.wake();
    }
  }
}

struct WaitFlag {
  state: Rc<RefCell<TraceState>>,
  check_paused: bool,
}

impl Future for WaitFlag {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    let mut state = self.state.borrow_mut();
    let ready = if self.check_paused {
      state.paused
    } else {
      state.released
    };
    if ready {
      Poll::Ready(())
    } else {
      state.waker = Some(cx.waker().clone());
      Poll::Pending
    }
  }
}

impl Fixture {
  pub(super) fn tracing_store(&self) -> (ValkeyStore<TracingClient>, TracingClient) {
    let inner = MockTiKvClient::new(self.cluster.clone(), self.keyspace.codec().clone());
    let client = TracingClient::new_tracing(inner);
    let store = ValkeyStore::new(client.clone(), self.keyspace.clone(), org(), db())
      .unwrap()
      .with_clock(now_ms);
    (store, client)
  }

  fn plain_store(&self, db_id: DatabaseId) -> ValkeyStore<MockTiKvClient> {
    let inner = MockTiKvClient::new(self.cluster.clone(), self.keyspace.codec().clone());
    ValkeyStore::new(inner, self.keyspace.clone(), org(), db_id)
      .unwrap()
      .with_clock(now_ms)
  }

  fn force_promote(&self, key: &[u8], slot_li: &[(u8, i64)]) {
    let mut meta = self.meta(key).unwrap();
    assert!(meta.owns_external_rows());
    meta.len_mode = 1;
    meta.exact_len = -1;
    let mut write_li = vec![(
      self.keyspace.pack(&meta_key(org(), phys(), key)),
      Some(encode_meta(&meta).unwrap()),
    )];
    for &(slot, value) in slot_li {
      write_li.push((
        self
          .keyspace
          .pack(&counter_slot_key(org(), phys(), meta.version, slot)),
        Some(CounterDelta::encode(value).to_vec()),
      ));
    }
    let start_ts = self.cluster.tso_one();
    let commit_ts = self.cluster.tso_one();
    self.cluster.commit_write(write_li, start_ts, commit_ts, 0);
  }

  fn seed_db_map(&self, db_id: u64) {
    let key = self.keyspace.pack(&db_map_key(org(), db_id));
    let val = db_map_encode(DbMapEntry::identity(db_id));
    let start_ts = self.cluster.tso_one();
    let commit_ts = self.cluster.tso_one();
    self
      .cluster
      .commit_write(vec![(key, Some(val.to_vec()))], start_ts, commit_ts, 0);
  }

  fn version_row_cnt(&self, version: u64) -> usize {
    let begin = self.keyspace.pack(&version_start(org(), phys(), version));
    let end = self.keyspace.pack(&version_end(org(), phys(), version));
    self
      .cluster
      .scan_range(&begin, &end, self.cluster.tso_one(), 4_096)
      .len()
  }
}

fn wide_set_seed(cnt: usize) -> Vec<Vec<u8>> {
  (0..cnt)
    .map(|idx| {
      let mut member = vec![b's'; 1_024];
      member[..4].copy_from_slice(format!("{idx:04}").as_bytes());
      member
    })
    .collect()
}

fn wide_hash_seed(cnt: usize) -> Vec<KeyValue> {
  (0..cnt)
    .map(|idx| (format!("h{idx:04}").into_bytes(), vec![b'v'; 1_024]))
    .collect()
}

fn wide_zset_seed(cnt: usize) -> Vec<ZItem> {
  (0..cnt)
    .map(|idx| {
      let mut member = vec![b'z'; 1_024];
      member[..4].copy_from_slice(format!("{idx:04}").as_bytes());
      ZItem::new(idx as f64, member)
    })
    .collect()
}
