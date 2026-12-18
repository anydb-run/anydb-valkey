//! Acceptance tests for `r6v6`: uniform dense-slot set sampling, sparse and
//! skewed slots, negative repeats, negative counter shards, and 1M-member scale.

use core::cell::RefCell;
use std::{
  collections::{BTreeMap, BTreeSet},
  rc::Rc,
};

use anydb_kv::{
  GetReq, KvClient, KvResult, ScanReq,
  rpc::{KvTxnRpc, PrewriteReq, PrewriteResp},
};
use anydb_kv_mock::{MockCluster, MockTiKvClient, PairLi, ValueLi};
use anydb_valkey_store::{
  COUNTER_SHARD_CNT, CounterDelta, SET_ENC_EXTERNAL, SRandMember, ValkeyKeyspace, ValkeyMeta,
  ValkeyStore, counter_shard_of, counter_slot_key, decode_meta, encode_meta, meta_key,
  set_index_key, set_pos_encode, set_slot_len_key,
};

use super::fixture::{block_on, db, now_ms, org, phys};
use crate::support::{KvClientHook, ProxyKvClient};

#[derive(Default)]
struct TraceState {
  get_batch_li: Vec<usize>,
  scan_cnt: usize,
  read_byte: usize,
  write_byte: usize,
  region_id_set: BTreeSet<u64>,
}

#[derive(Clone)]
struct TracingHook {
  cluster: MockCluster,
  state: Rc<RefCell<TraceState>>,
}

type TracingClient = ProxyKvClient<TracingHook>;

impl TracingHook {
  fn record_key_region_li(&self, inner: &MockTiKvClient, key_li: &[Vec<u8>]) {
    let mut state = self.state.borrow_mut();
    for key in key_li {
      let packed = inner.keyspace().pack_key(key);
      let mut end = packed.clone();
      end.push(0);
      for route in self.cluster.route(&packed, &end) {
        state.region_id_set.insert(route.region_id);
      }
    }
  }
}

impl KvClientHook for TracingHook {
  async fn on_prewrite(&self, inner: &MockTiKvClient, req: PrewriteReq) -> KvResult<PrewriteResp> {
    {
      let mut state = self.state.borrow_mut();
      for entry in req.mutation_li.iter() {
        state.write_byte = state
          .write_byte
          .saturating_add(entry.key.len())
          .saturating_add(entry.value.len());
      }
    }
    inner.prewrite(req).await
  }

  async fn on_get(&self, inner: &MockTiKvClient, req: GetReq) -> KvResult<ValueLi> {
    self.record_key_region_li(inner, &req.key_li);
    let key_cnt = req.key_li.len();
    let req_key_byte: usize = req.key_li.iter().map(Vec::len).sum();
    let val_li = inner.get(req).await?;
    let val_byte: usize = val_li.iter().flatten().map(Vec::len).sum();
    let mut state = self.state.borrow_mut();
    state.get_batch_li.push(key_cnt);
    state.read_byte = state
      .read_byte
      .saturating_add(req_key_byte)
      .saturating_add(val_byte);
    Ok(val_li)
  }

  async fn on_scan(&self, inner: &MockTiKvClient, req: ScanReq) -> KvResult<PairLi> {
    {
      let mut state = self.state.borrow_mut();
      state.scan_cnt = state.scan_cnt.saturating_add(1);
    }
    let pair_li = inner.scan(req).await?;
    let byte_cnt: usize = pair_li
      .iter()
      .map(|(key, val)| key.len().saturating_add(val.len()))
      .sum();
    let mut state = self.state.borrow_mut();
    state.read_byte = state.read_byte.saturating_add(byte_cnt);
    Ok(pair_li)
  }
}

impl TracingClient {
  fn new_tracing(inner: MockTiKvClient, cluster: MockCluster) -> Self {
    ProxyKvClient::new(
      inner,
      TracingHook {
        cluster,
        state: Rc::new(RefCell::new(TraceState::default())),
      },
    )
  }

  fn reset_trace(&self) {
    let mut state = self.state.borrow_mut();
    state.get_batch_li.clear();
    state.scan_cnt = 0;
    state.read_byte = 0;
    state.write_byte = 0;
    state.region_id_set.clear();
  }

  fn snapshot_trace(&self) -> (Vec<usize>, usize, usize, usize, usize) {
    let state = self.state.borrow();
    (
      state.get_batch_li.clone(),
      state.scan_cnt,
      state.read_byte,
      state.write_byte,
      state.region_id_set.len(),
    )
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

  fn external_store(&self) -> (ValkeyStore<TracingClient>, TracingClient) {
    let inner = MockTiKvClient::new(self.cluster.clone(), self.keyspace.codec().clone());
    let client = TracingClient::new_tracing(inner, self.cluster.clone());
    let store = ValkeyStore::new(client.clone(), self.keyspace.clone(), org(), db())
      .unwrap()
      .with_clock(now_ms)
      .with_inline_max_byte(1);
    (store, client)
  }

  fn meta(&self, key: &[u8]) -> Option<ValkeyMeta> {
    let physical = self.keyspace.pack(&meta_key(org(), phys(), key));
    self
      .cluster
      .get_value(&physical, self.cluster.tso_one())
      .map(|raw| decode_meta(&raw).unwrap())
  }

  fn force_promote(&self, key: &[u8], slot_li: &[(u8, i64)]) {
    let mut meta = self.meta(key).unwrap();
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
fn enumerable_draws_reach_all_six_pairs_and_all_permutations_in_fixed_external_set() {
  let fx = Fixture::new();
  let (store, _client) = fx.external_store();
  let seed_li = vec![
    b"alpha".to_vec(),
    b"beta".to_vec(),
    b"gamma".to_vec(),
    b"delta".to_vec(),
  ];
  assert_eq!(block_on(store.sadd(b"s", &seed_li)).unwrap(), 4);
  let meta = fx.meta(b"s").unwrap();
  assert_eq!(meta.encoding_tag(), SET_ENC_EXTERNAL);
  let fixed_version = meta.version;

  let mut single_set: BTreeSet<Vec<u8>> = BTreeSet::new();
  for idx in 0..4_u64 {
    let SRandMember::Member(Some(member)) =
      block_on(store.srandmember_with(b"s", None, |_| idx)).unwrap()
    else {
      panic!("expected single member");
    };
    single_set.insert(member);
  }
  assert_eq!(single_set.len(), 4);

  type MemberPair = (Vec<u8>, Vec<u8>);
  let mut ordered_set: BTreeSet<MemberPair> = BTreeSet::new();
  let mut pair_cnt: BTreeMap<MemberPair, usize> = BTreeMap::new();
  for r0 in 0..4_u64 {
    for r1 in 0..3_u64 {
      let draw_seq = [r0, r1];
      let mut step = 0_usize;
      let pair = list_of(
        block_on(store.srandmember_with(b"s", Some(2), |bound| {
          let val = draw_seq[step];
          step += 1;
          assert!(val < bound);
          val
        }))
        .unwrap(),
      );
      assert_eq!(pair.len(), 2);
      assert_ne!(pair[0], pair[1]);
      ordered_set.insert((pair[0].clone(), pair[1].clone()));
      let unordered = if pair[0] < pair[1] {
        (pair[0].clone(), pair[1].clone())
      } else {
        (pair[1].clone(), pair[0].clone())
      };
      *pair_cnt.entry(unordered).or_insert(0) += 1;
    }
  }
  assert_eq!(ordered_set.len(), 12);
  assert_eq!(pair_cnt.len(), 6);
  assert!(pair_cnt.values().all(|&cnt| cnt == 2));

  let mut perm_set: BTreeSet<Vec<Vec<u8>>> = BTreeSet::new();
  for r0 in 0..4_u64 {
    for r1 in 0..3_u64 {
      for r2 in 0..2_u64 {
        let draw_seq = [r0, r1, r2, 0];
        let mut step = 0_usize;
        let full = list_of(
          block_on(store.srandmember_with(b"s", Some(10), |_| {
            let val = draw_seq[step];
            step += 1;
            val
          }))
          .unwrap(),
        );
        assert_eq!(full.len(), 4);
        let uniq: BTreeSet<Vec<u8>> = full.iter().cloned().collect();
        assert_eq!(uniq.len(), 4);
        perm_set.insert(full);
      }
    }
  }
  assert_eq!(perm_set.len(), 24);
  assert_eq!(fx.meta(b"s").unwrap().version, fixed_version);
}

#[test]
fn sparse_skewed_negative_repeat_and_negative_counter_shard_stay_unbiased() {
  let fx = Fixture::new();
  let (store, client) = fx.external_store();

  // 1. Sparse slots: 4 members all placed in slot 7; 63 other slots are empty.
  let sparse_li: Vec<Vec<u8>> = (0..4).map(|tag| member_for_slot(7, tag)).collect();
  block_on(store.sadd(b"sparse", &sparse_li)).unwrap();
  for idx in 0..4_u64 {
    let SRandMember::Member(Some(member)) =
      block_on(store.srandmember_with(b"sparse", None, |_| idx)).unwrap()
    else {
      panic!("expected member");
    };
    assert!(sparse_li.contains(&member));
  }

  client.reset_trace();
  let seq_li = [0_u64, 3, 0, 1, 3, 2, 0, 1, 2, 3];
  let mut idx = 0_usize;
  let repeated = list_of(
    block_on(store.srandmember_with(b"sparse", Some(-10), |_| {
      let val = seq_li[idx];
      idx += 1;
      val
    }))
    .unwrap(),
  );
  assert_eq!(repeated.len(), 10);
  let (batch_li, scan_cnt, ..) = client.snapshot_trace();
  assert_eq!(scan_cnt, 0);
  assert_eq!(batch_li.len(), 3);
  assert_eq!(batch_li[0], 1);
  assert_eq!(batch_li[1], 64);
  assert!(batch_li[2] <= 4);

  // 2. Severely skewed slots: 200 members in slot 11 and 1 member each in slots 2, 19, 45.
  let mut skew_li: Vec<Vec<u8>> = (0..200).map(|tag| member_for_slot(11, tag)).collect();
  skew_li.extend([
    member_for_slot(2, 0),
    member_for_slot(19, 0),
    member_for_slot(45, 0),
  ]);
  block_on(store.sadd(b"skew", &skew_li)).unwrap();

  let mut heavy_hit = 0_usize;
  let mut light_hit = 0_usize;
  for idx in 0..203_u64 {
    let SRandMember::Member(Some(member)) =
      block_on(store.srandmember_with(b"skew", None, |_| idx)).unwrap()
    else {
      panic!("expected member");
    };
    if counter_shard_of(&member) == 11 {
      heavy_hit += 1;
    } else {
      light_hit += 1;
    }
  }
  assert_eq!(heavy_hit, 200);
  assert_eq!(light_hit, 3);

  // 3. Negative `SubTag::Counter` shard balance must never corrupt or bias sampling.
  let promo_li: Vec<Vec<u8>> = (0..70)
    .map(|idx| format!("promo_{idx:03}").into_bytes())
    .collect();
  block_on(store.sadd(b"neg_shard", &promo_li)).unwrap();
  fx.force_promote(b"neg_shard", &[(0, 70)]);
  let victim = promo_li
    .iter()
    .find(|member| counter_shard_of(member) != 0)
    .unwrap()
    .clone();
  assert_eq!(block_on(store.srem(b"neg_shard", &[victim])).unwrap(), 1);
  let mut seen: BTreeSet<Vec<u8>> = BTreeSet::new();
  for idx in 0..69_u64 {
    let SRandMember::Member(Some(member)) =
      block_on(store.srandmember_with(b"neg_shard", None, |_| idx)).unwrap()
    else {
      panic!("expected member");
    };
    seen.insert(member);
  }
  assert_eq!(seen.len(), 69);
  let popped = list_of(block_on(store.spop(b"neg_shard", Some(10))).unwrap());
  assert_eq!(popped.len(), 10);
  assert_eq!(block_on(store.scard(b"neg_shard")).unwrap(), 59);
}

#[test]
fn million_member_scale_and_byte_budget_record_batches_regions_and_bytes() {
  let fx = Fixture::new();
  let (store, client) = fx.external_store();

  block_on(store.sadd(b"big_set", &[b"seed".to_vec()])).unwrap();
  let mut meta = fx.meta(b"big_set").unwrap();
  meta.len_mode = 1;
  meta.exact_len = -1;

  let mut slot_len_li = [0_u64; COUNTER_SHARD_CNT as usize];
  slot_len_li[0] = 500_000;
  let rest_per_slot = 500_000 / 63;
  let rem = 500_000 % 63;
  for (slot, len_cell) in slot_len_li.iter_mut().enumerate().skip(1) {
    *len_cell = rest_per_slot + u64::from(slot <= rem);
  }
  assert_eq!(slot_len_li.iter().sum::<u64>(), 1_000_000);

  let mut prefix_li = [0_u64; 65];
  for idx in 0..64 {
    prefix_li[idx + 1] = prefix_li[idx] + slot_len_li[idx];
  }

  let mut txn = block_on(store.begin_txn()).unwrap();
  txn
    .put(
      &meta_key(org(), phys(), b"big_set"),
      &encode_meta(&meta).unwrap(),
    )
    .unwrap();
  for (slot, &len) in slot_len_li.iter().enumerate() {
    let slot_u8 = u8::try_from(slot).unwrap();
    txn
      .put(
        &set_slot_len_key(org(), phys(), meta.version, slot_u8),
        &set_pos_encode(len),
      )
      .unwrap();
    txn
      .put(
        &counter_slot_key(org(), phys(), meta.version, slot_u8),
        &CounterDelta::encode(i64::try_from(len).unwrap()),
      )
      .unwrap();
  }
  let mut target_global_li = Vec::with_capacity(2_600);
  for idx in 0..2_600_u64 {
    let slot = usize::try_from(idx % 64).unwrap();
    let local_pos = (idx / 64) % slot_len_li[slot];
    let global_idx = prefix_li[slot] + local_pos;
    let member = format!("big_{idx:06}").into_bytes();
    txn
      .put(
        &set_index_key(
          org(),
          phys(),
          meta.version,
          u8::try_from(slot).unwrap(),
          local_pos,
        ),
        &member,
      )
      .unwrap();
    target_global_li.push((global_idx, member));
  }
  target_global_li.sort_unstable_by_key(|(g, _)| *g);
  block_on(txn.commit()).unwrap();

  for split_slot in [8_u8, 24, 40, 56] {
    let packed = fx
      .keyspace
      .pack(&set_index_key(org(), phys(), meta.version, split_slot, 0));
    fx.cluster.split_region(&packed);
  }

  // Single draw from 1,000,000 members: 1 slot-stats batch + 1 point batch.
  client.reset_trace();
  let SRandMember::Member(Some(one)) =
    block_on(store.srandmember_with(b"big_set", None, |_| target_global_li[0].0)).unwrap()
  else {
    panic!("expected single member");
  };
  assert_eq!(one, target_global_li[0].1);
  let (batch_li, scan_cnt, read_byte, write_byte, _) = client.snapshot_trace();
  assert_eq!(scan_cnt, 0);
  assert_eq!(write_byte, 0);
  assert_eq!(batch_li, vec![1, 64, 1]);
  assert!(read_byte < 8_192);

  // `k = 2_500` distinct draws from 1,000,000 members.
  client.reset_trace();
  let mut step = 0_usize;
  let distinct_li = list_of(
    block_on(store.srandmember_with(b"big_set", Some(2_500), |rem| {
      let chosen_global = target_global_li[step].0;
      let offset = chosen_global - u64::try_from(step).unwrap();
      step += 1;
      assert!(offset < rem);
      offset
    }))
    .unwrap(),
  );
  assert_eq!(distinct_li.len(), 2_500);
  for (got, (_, expected)) in distinct_li.iter().zip(target_global_li.iter()) {
    assert_eq!(got, expected);
  }
  let (batch_li, scan_cnt, read_byte, write_byte, region_cnt) = client.snapshot_trace();
  assert_eq!(scan_cnt, 0);
  assert_eq!(write_byte, 0);
  assert_eq!(batch_li, vec![1, 64, 64, 1_024, 1_024, 388]);
  assert!(region_cnt >= 4, "expected >=4 regions, got {region_cnt}");
  assert!(
    read_byte < 200_000,
    "unexpectedly large read_byte={read_byte}"
  );

  // `k = -3_000` with heavy repetition fetches unique keys in O(ceil(unique/B)).
  client.reset_trace();
  let mut step = 0_usize;
  let repeat_li = list_of(
    block_on(store.srandmember_with(b"big_set", Some(-3_000), |_| {
      let chosen_global = target_global_li[step % 200].0;
      step += 1;
      chosen_global
    }))
    .unwrap(),
  );
  assert_eq!(repeat_li.len(), 3_000);
  for (idx, got) in repeat_li.iter().enumerate() {
    assert_eq!(got, &target_global_li[idx % 200].1);
  }
  let (batch_li, scan_cnt, ..) = client.snapshot_trace();
  assert_eq!(scan_cnt, 0);
  assert_eq!(batch_li, vec![1, 64, 64, 136]);

  // Real 8 KiB members trigger byte-budget splitting (`SAMPLE_BATCH_BYTES = 1 MiB`).
  let wide_li: Vec<Vec<u8>> = (0..320)
    .map(|idx| {
      let mut m = vec![b'w'; 8_192];
      m[..4].copy_from_slice(format!("{idx:04}").as_bytes());
      m
    })
    .collect();
  block_on(store.sadd(b"wide", &wide_li)).unwrap();
  client.reset_trace();
  let sampled_wide = list_of(block_on(store.srandmember(b"wide", Some(260))).unwrap());
  assert_eq!(sampled_wide.len(), 260);
  let (batch_li, scan_cnt, read_byte, ..) = client.snapshot_trace();
  assert_eq!(scan_cnt, 0);
  assert!(
    batch_li.len() >= 3,
    "8 KiB members should split by byte budget: {batch_li:?}"
  );
  assert!(read_byte >= 260 * 8_192);
}
