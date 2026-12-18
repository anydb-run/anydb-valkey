//! Acceptance tests for `r6v6`: concurrent `SPOP`/`SREM`/`SMOVE`/`DEL`
//! swap-with-tail conflicts, retry invariants, and `COPY`/`MOVE` version isolation.

use core::{
  cell::RefCell,
  future::Future,
  pin::Pin,
  slice,
  task::{Context, Poll, Waker},
};
use std::{collections::BTreeMap, rc::Rc};

use anydb_base::DatabaseId;
use anydb_kv::{
  KvError, KvResult,
  rpc::{KvTxnRpc, PrewriteReq, PrewriteResp},
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  COUNTER_SHARD_CNT, CounterDelta, DbMapEntry, Error, KeyValue, PhysDb, SET_ENC_EXTERNAL,
  SRandMember, SScanCfg, SScanCursor, ValkeyKeyspace, ValkeyMeta, ValkeyStore, counter_shard_of,
  counter_slot_key, db_map_encode, db_map_key, decode_meta, encode_meta, meta_key, set_data_end,
  set_data_start, set_index_key, set_index_member_end, set_index_start, set_pos_decode,
  set_slot_len_key,
};
use hio::spawn_local;

use super::fixture::{block_on, db, now_ms, org, phys};
use crate::support::{KvClientHook, ProxyKvClient};

#[derive(Default)]
struct PauseState {
  pause_next_prewrite: bool,
  paused: bool,
  released: bool,
  waker: Option<Waker>,
}

#[derive(Clone, Default)]
struct PauseHook {
  state: Rc<RefCell<PauseState>>,
}

type PausingClient = ProxyKvClient<PauseHook>;

impl KvClientHook for PauseHook {
  async fn on_prewrite(&self, inner: &MockTiKvClient, req: PrewriteReq) -> KvResult<PrewriteResp> {
    let should_pause = {
      let mut state = self.state.borrow_mut();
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
}

fn new_pausing_client(inner: MockTiKvClient) -> PausingClient {
  ProxyKvClient::new(inner, PauseHook::default())
}

impl PausingClient {
  fn pause_next_prewrite(&self) {
    let mut state = self.state.borrow_mut();
    state.pause_next_prewrite = true;
    state.paused = false;
    state.released = false;
    state.waker = None;
  }

  async fn wait_until_paused(&self) {
    WaitFlag {
      state: Rc::clone(&self.state),
      check_paused: true,
    }
    .await;
  }

  fn release_prewrite(&self) {
    let mut state = self.state.borrow_mut();
    state.released = true;
    if let Some(waker) = state.waker.take() {
      waker.wake();
    }
  }
}

struct WaitFlag {
  state: Rc<RefCell<PauseState>>,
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

struct Fixture {
  cluster: MockCluster,
  keyspace: ValkeyKeyspace,
}

impl Fixture {
  fn new() -> Self {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").unwrap();
    let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
    Self { cluster, keyspace }
  }

  fn pausing_store(&self, db_id: DatabaseId) -> (ValkeyStore<PausingClient>, PausingClient) {
    let inner = MockTiKvClient::new(self.cluster.clone(), self.keyspace.codec().clone());
    let client = new_pausing_client(inner);
    let store = ValkeyStore::new(client.clone(), self.keyspace.clone(), org(), db_id)
      .unwrap()
      .with_clock(now_ms)
      .with_inline_max_byte(1);
    (store, client)
  }

  fn plain_store(&self, db_id: DatabaseId) -> ValkeyStore<MockTiKvClient> {
    let inner = MockTiKvClient::new(self.cluster.clone(), self.keyspace.codec().clone());
    ValkeyStore::new(inner, self.keyspace.clone(), org(), db_id)
      .unwrap()
      .with_clock(now_ms)
      .with_inline_max_byte(1)
  }

  fn meta(&self, db_id: DatabaseId, key: &[u8]) -> Option<ValkeyMeta> {
    let phys = PhysDb::identity(db_id.get());
    let physical = self.keyspace.pack(&meta_key(org(), phys, key));
    self
      .cluster
      .get_value(&physical, self.cluster.tso_one())
      .map(|raw| decode_meta(&raw).unwrap())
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

  fn force_promote(&self, key: &[u8], slot_li: &[(u8, i64)]) {
    let mut meta = self.meta(db(), key).unwrap();
    assert_eq!(meta.encoding_tag(), SET_ENC_EXTERNAL);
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

  fn assert_bidirectional_map(&self, db_id: DatabaseId, key: &[u8]) -> Vec<Vec<u8>> {
    let phys = PhysDb::identity(db_id.get());
    let meta = self.meta(db_id, key).expect("live set meta");
    assert_eq!(meta.encoding_tag(), SET_ENC_EXTERNAL);
    let ts = self.cluster.tso_one();
    let data_begin = self
      .keyspace
      .pack(&set_data_start(org(), phys, meta.version));
    let data_end = self.keyspace.pack(&set_data_end(org(), phys, meta.version));
    let data_prefix = set_data_start(org(), phys, meta.version);
    let data_li: Vec<KeyValue> = self
      .cluster
      .scan_range(&data_begin, &data_end, ts, 10_000)
      .into_iter()
      .map(|(k, v)| (self.keyspace.strip(&k).unwrap().to_vec(), v))
      .collect();

    let idx_begin = self
      .keyspace
      .pack(&set_index_start(org(), phys, meta.version));
    let idx_end = self
      .keyspace
      .pack(&set_index_member_end(org(), phys, meta.version));
    let idx_li: Vec<KeyValue> = self
      .cluster
      .scan_range(&idx_begin, &idx_end, ts, 10_000)
      .into_iter()
      .map(|(k, v)| (self.keyspace.strip(&k).unwrap().to_vec(), v))
      .collect();

    let mut slot_len_li = [0_u64; COUNTER_SHARD_CNT as usize];
    for slot in 0..COUNTER_SHARD_CNT {
      let packed = self
        .keyspace
        .pack(&set_slot_len_key(org(), phys, meta.version, slot));
      slot_len_li[usize::from(slot)] = self
        .cluster
        .get_value(&packed, ts)
        .map(|raw| set_pos_decode(&raw).unwrap())
        .unwrap_or(0);
    }
    let total_len: u64 = slot_len_li.iter().sum();
    assert_eq!(total_len, u64::try_from(data_li.len()).unwrap());
    assert_eq!(idx_li.len(), data_li.len());

    let mut idx_map: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    for (k, v) in idx_li {
      idx_map.insert(k, v);
    }

    let mut member_li = Vec::with_capacity(data_li.len());
    for (data_key, raw_pos) in data_li {
      let member = data_key
        .strip_prefix(data_prefix.as_slice())
        .unwrap()
        .to_vec();
      let pos = set_pos_decode(&raw_pos).unwrap();
      let slot = counter_shard_of(&member);
      assert!(pos < slot_len_li[usize::from(slot)]);
      let expected_idx_key = set_index_key(org(), phys, meta.version, slot, pos);
      let reverse_member = idx_map
        .get(&expected_idx_key)
        .expect("reverse index row must match data row");
      assert_eq!(reverse_member, &member);
      member_li.push(member);
    }
    member_li
  }
}

fn scan_all(store: &ValkeyStore<MockTiKvClient>, key: &[u8]) -> Vec<Vec<u8>> {
  let mut cursor = SScanCursor::start();
  let mut out = Vec::new();
  let cfg = SScanCfg {
    pattern: None,
    count: 50,
  };
  for _ in 0..1_000 {
    let page = block_on(store.sscan(key, &cursor, &cfg)).unwrap();
    out.extend(page.member_li);
    if page.cursor.is_start() {
      break;
    }
    cursor = page.cursor;
  }
  out
}

fn list_of(result: SRandMember) -> Vec<Vec<u8>> {
  match result {
    SRandMember::Member(member) => member.into_iter().collect(),
    SRandMember::MemberList(member_li) => member_li,
  }
}

fn member_for_slot(target_slot: u8, tag: usize) -> Vec<u8> {
  for nonce in 0..10_000_u32 {
    let candidate = format!("s{target_slot:02}_{tag:04}_{nonce}").into_bytes();
    if counter_shard_of(&candidate) == target_slot {
      return candidate;
    }
  }
  unreachable!("64 shards must yield a member for any target slot")
}

#[test]
fn concurrent_spop_srem_smove_del_tail_swap_conflicts_retry_cleanly() {
  let fx = Fixture::new();
  let dst_db = DatabaseId::new(9);
  fx.seed_db_map(db().get());
  fx.seed_db_map(dst_db.get());

  // 1. Concurrent `SPOP` (popping pos=0, tail-swapping pos=2) vs `SREM` removing pos=2.
  let (node_a, client_a) = fx.pausing_store(db());
  let node_b = fx.plain_store(db());
  let m0 = member_for_slot(3, 0);
  let m1 = member_for_slot(3, 1);
  let m2 = member_for_slot(3, 2);
  block_on(node_b.sadd(b"s_race", &[m0.clone(), m1.clone(), m2.clone()])).unwrap();

  block_on(async {
    client_a.pause_next_prewrite();
    let fut_a = spawn_local(async move { node_a.spop_with(b"s_race", Some(1), |_| 0).await });
    client_a.wait_until_paused().await;
    assert_eq!(
      node_b.srem(b"s_race", slice::from_ref(&m2)).await.unwrap(),
      1
    );
    client_a.release_prewrite();
    let err = fut_a.await.unwrap().unwrap_err();
    assert!(matches!(err, Error::Kv(KvError::Conflict)));
  });

  let popped = list_of(block_on(node_b.spop_with(b"s_race", Some(1), |_| 0)).unwrap());
  assert_eq!(popped, vec![m0.clone()]);
  assert_eq!(
    fx.assert_bidirectional_map(db(), b"s_race"),
    vec![m1.clone()]
  );
  assert_eq!(block_on(node_b.scard(b"s_race")).unwrap(), 1);
  assert_eq!(scan_all(&node_b, b"s_race"), vec![m1.clone()]);

  // 2. Concurrent `SREM` (hole swap) vs `SPOP` popping the tail member in the same slot.
  let (node_a, client_a) = fx.pausing_store(db());
  let k0 = member_for_slot(4, 0);
  let k1 = member_for_slot(4, 1);
  let k2 = member_for_slot(4, 2);
  block_on(node_b.sadd(b"s_rev", &[k0.clone(), k1.clone(), k2.clone()])).unwrap();
  block_on(async {
    client_a.pause_next_prewrite();
    let k0_copy = k0.clone();
    let fut_a = spawn_local(async move { node_a.srem(b"s_rev", &[k0_copy]).await });
    client_a.wait_until_paused().await;
    let tail_pop = list_of(node_b.spop_with(b"s_rev", Some(1), |_| 2).await.unwrap());
    assert_eq!(tail_pop, vec![k2.clone()]);
    client_a.release_prewrite();
    assert!(matches!(
      fut_a.await.unwrap().unwrap_err(),
      Error::Kv(KvError::Conflict)
    ));
  });
  assert_eq!(block_on(node_b.srem(b"s_rev", &[k0])).unwrap(), 1);
  assert_eq!(
    fx.assert_bidirectional_map(db(), b"s_rev"),
    vec![k1.clone()]
  );
  assert_eq!(scan_all(&node_b, b"s_rev"), vec![k1]);

  // 3. Concurrent `SPOP` (hole swap) vs `SMOVE` of the tail member in the same slot.
  let (node_a, client_a) = fx.pausing_store(db());
  let n0 = member_for_slot(5, 0);
  let n1 = member_for_slot(5, 1);
  let n2 = member_for_slot(5, 2);
  block_on(node_b.sadd(b"mv_src", &[n0.clone(), n1.clone(), n2.clone()])).unwrap();
  block_on(node_b.sadd(b"mv_dst", &[b"keep".to_vec()])).unwrap();

  block_on(async {
    client_a.pause_next_prewrite();
    let fut_a = spawn_local(async move { node_a.spop_with(b"mv_src", Some(1), |_| 0).await });
    client_a.wait_until_paused().await;
    assert!(node_b.smove(b"mv_src", b"mv_dst", &n2).await.unwrap());
    client_a.release_prewrite();
    assert!(matches!(
      fut_a.await.unwrap().unwrap_err(),
      Error::Kv(KvError::Conflict)
    ));
  });
  let popped = list_of(block_on(node_b.spop_with(b"mv_src", Some(1), |_| 0)).unwrap());
  assert_eq!(popped, vec![n0]);
  assert_eq!(fx.assert_bidirectional_map(db(), b"mv_src"), vec![n1]);
  let mut dst_member_li = fx.assert_bidirectional_map(db(), b"mv_dst");
  dst_member_li.sort();
  let mut expected_dst = vec![b"keep".to_vec(), n2];
  expected_dst.sort();
  assert_eq!(dst_member_li, expected_dst);

  // 4. Concurrent `SPOP` vs `DEL` on a sharded set conflicts and leaves no orphan rows.
  let (node_a, client_a) = fx.pausing_store(db());
  let del_seed: Vec<Vec<u8>> = (0..70)
    .map(|idx| format!("d{idx:03}").into_bytes())
    .collect();
  block_on(node_b.sadd(b"s_del", &del_seed)).unwrap();
  fx.force_promote(b"s_del", &[(0, 70)]);
  block_on(async {
    client_a.pause_next_prewrite();
    let fut_a = spawn_local(async move { node_a.spop(b"s_del", Some(1)).await });
    client_a.wait_until_paused().await;
    assert_eq!(node_b.del(&[b"s_del".to_vec()]).await.unwrap(), 1);
    client_a.release_prewrite();
    assert!(matches!(
      fut_a.await.unwrap().unwrap_err(),
      Error::Kv(KvError::Conflict)
    ));
  });
  assert_eq!(block_on(node_b.scard(b"s_del")).unwrap(), 0);
  for _ in 0..16 {
    if block_on(node_b.drain_gc(16)).unwrap().task_cnt == 0 {
      break;
    }
  }

  // 5. Concurrent last-two `SPOP` across distinct slots conflicts and drops on retry.
  let (node_a, client_a) = fx.pausing_store(db());
  let last_a = member_for_slot(1, 0);
  let last_b = member_for_slot(9, 0);
  block_on(node_b.sadd(b"s_last", &[last_a, last_b])).unwrap();
  fx.force_promote(b"s_last", &[(1, 1), (9, 1)]);
  block_on(async {
    client_a.pause_next_prewrite();
    let fut_a = spawn_local(async move { node_a.spop_with(b"s_last", Some(1), |_| 0).await });
    client_a.wait_until_paused().await;
    assert_eq!(
      list_of(node_b.spop_with(b"s_last", Some(1), |_| 0).await.unwrap()).len(),
      1
    );
    client_a.release_prewrite();
    assert!(matches!(
      fut_a.await.unwrap().unwrap_err(),
      Error::Kv(KvError::Conflict)
    ));
  });
  let final_pop = list_of(block_on(node_b.spop(b"s_last", Some(1))).unwrap());
  assert_eq!(final_pop.len(), 1);
  assert_eq!(block_on(node_b.scard(b"s_last")).unwrap(), 0);
  assert!(fx.meta(db(), b"s_last").is_none());
}

#[test]
fn copy_and_move_preserve_bidirectional_slot_mapping_and_isolate_versions() {
  let fx = Fixture::new();
  let dst_db = DatabaseId::new(11);
  fx.seed_db_map(db().get());
  fx.seed_db_map(dst_db.get());
  let src = fx.plain_store(db());
  let dst = fx.plain_store(dst_db);

  let seed_li: Vec<Vec<u8>> = (0..80)
    .map(|idx| format!("c{idx:03}").into_bytes())
    .collect();
  block_on(src.sadd(b"orig", &seed_li)).unwrap();
  let orig_ver = fx.meta(db(), b"orig").unwrap().version;

  assert!(block_on(src.copy(b"orig", b"copied", true)).unwrap());
  let copied_ver = fx.meta(db(), b"copied").unwrap().version;
  assert_ne!(copied_ver, orig_ver);
  fx.assert_bidirectional_map(db(), b"copied");

  let popped = list_of(block_on(src.spop(b"copied", Some(10))).unwrap());
  assert_eq!(popped.len(), 10);
  assert_eq!(
    block_on(src.srem(b"copied", &[popped[0].clone()])).unwrap(),
    0
  );
  assert_eq!(
    block_on(src.sadd(b"copied", &[b"fresh_copy_member".to_vec()])).unwrap(),
    1
  );
  fx.assert_bidirectional_map(db(), b"copied");
  assert_eq!(block_on(src.scard(b"copied")).unwrap(), 71);
  assert_eq!(block_on(src.scard(b"orig")).unwrap(), 80);
  assert_eq!(fx.assert_bidirectional_map(db(), b"orig").len(), 80);

  assert!(block_on(src.copy_to_db(b"orig", dst_db, b"cross_cp", true)).unwrap());
  let cross_ver = fx.meta(dst_db, b"cross_cp").unwrap().version;
  assert_ne!(cross_ver, orig_ver);
  fx.assert_bidirectional_map(dst_db, b"cross_cp");
  assert_eq!(
    list_of(block_on(dst.spop(b"cross_cp", Some(5))).unwrap()).len(),
    5
  );
  fx.assert_bidirectional_map(dst_db, b"cross_cp");

  assert!(block_on(src.move_to_db(b"orig", dst_db, b"moved", true)).unwrap());
  assert!(fx.meta(db(), b"orig").is_none());
  let moved_ver = fx.meta(dst_db, b"moved").unwrap().version;
  assert_ne!(moved_ver, orig_ver);
  fx.assert_bidirectional_map(dst_db, b"moved");
  let sampled = list_of(block_on(dst.srandmember(b"moved", Some(15))).unwrap());
  assert_eq!(sampled.len(), 15);
  assert_eq!(
    list_of(block_on(dst.spop(b"moved", Some(20))).unwrap()).len(),
    20
  );
  fx.assert_bidirectional_map(dst_db, b"moved");
  assert_eq!(block_on(dst.scard(b"moved")).unwrap(), 60);
}
