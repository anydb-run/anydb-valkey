//! Schema-generation fence of the search write hooks.
//!
//! A hook that read one schema generation must fail its prewrite when a
//! concurrent `FT.CREATE`/`FT.DROP`/`FT.ALTER` commits a newer generation, so a
//! retried write observes the new schema instead of writing missing or orphan
//! index rows.

use core::{
  cell::Cell,
  future::Future,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};
use std::{collections::BTreeMap, rc::Rc, thread};

use anydb_base::TimeoutBudget;
use anydb_kv::{
  KvError, KvResult, TiKvTxn, TxnCfg,
  rpc::{KvTxnRpc, PrewriteReq, PrewriteResp},
};
use anydb_kv_mock::MockTiKvClient;
use anydb_kv_proto::kvrpcpb::Op;
use anydb_valkey_search::{
  EPOCH_SHARD_CNT, FieldValue, ParamBag, SchemaEpoch, SearchEngine, SearchEngineScope,
  parse_schema_gen_key,
};
use anydb_valkey_store::DbMapEntry;
use hio::spawn_blocking;

use crate::common::{
  Fixture, HASH_TITLE, JSON_TITLE, KvClientHook, ProxyKvClient, TestSchemaEpoch, begin, block_on,
  db, org, phys,
};

fn hash_field(title: &str) -> BTreeMap<Box<str>, FieldValue> {
  let mut field_map = BTreeMap::new();
  field_map.insert(Box::from("title"), FieldValue::Text(Box::from(title)));
  field_map
}

/// Shared switch that pauses the first prewrite of one transaction.
struct PrewriteGate {
  pause: Cell<bool>,
  released: Cell<bool>,
}

impl PrewriteGate {
  fn new() -> Rc<Self> {
    Rc::new(Self {
      pause: Cell::new(true),
      released: Cell::new(false),
    })
  }
}

/// Completes once the test releases the paused prewrite.
struct WaitRelease {
  gate: Rc<PrewriteGate>,
}

impl Future for WaitRelease {
  type Output = ();

  fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
    if self.gate.released.get() {
      Poll::Ready(())
    } else {
      Poll::Pending
    }
  }
}

#[derive(Clone)]
struct GatedHook {
  gate: Rc<PrewriteGate>,
}

type GatedClient = ProxyKvClient<GatedHook>;

impl KvClientHook for GatedHook {
  async fn on_prewrite(&self, inner: &MockTiKvClient, req: PrewriteReq) -> KvResult<PrewriteResp> {
    if !self.gate.pause.get() {
      return inner.prewrite(req).await;
    }
    let resp = inner.prewrite(req).await?;
    self.gate.pause.set(false);
    WaitRelease {
      gate: Rc::clone(&self.gate),
    }
    .await;
    Ok(resp)
  }
}

fn new_gated_client(inner: MockTiKvClient, gate: Rc<PrewriteGate>) -> GatedClient {
  ProxyKvClient::new(inner, GatedHook { gate })
}

/// Polls one future to completion without needing a real wake source.
fn poll_ready<F: Future>(mut fut: Pin<&mut F>, cx: &mut Context<'_>) -> F::Output {
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(cx) {
      return out;
    }
  }
}

/// Engine bound to one gated client over the shared fixture cluster.
fn gated_engine(fixture: &Fixture, client: GatedClient) -> SearchEngine<GatedClient> {
  SearchEngine::with_scope(
    client,
    fixture.keyspace.clone(),
    SearchEngineScope::new(
      org(),
      db().get(),
      DbMapEntry {
        phys: phys(),
        db_epoch: 0,
      },
      1,
      TestSchemaEpoch,
    ),
  )
}

#[test]
fn hash_hook_write_conflicts_with_concurrent_index_create() {
  let fixture = Fixture::new();
  let engine = fixture.engine();
  block_on(async {
    // Seed an existing unrelated index so `schema_gen_key` exists and carries SharedLock.
    engine
      .ft_create(&[
        "seed_idx", "PREFIX", "1", "seed:", "SCHEMA", "title", "TEXT",
      ])
      .await
      .unwrap();
    let field_map = hash_field("late document");
    let mut stale = begin(&fixture);
    engine
      .on_hash_write(&mut stale, b"doc:1", &field_map)
      .await
      .unwrap();
    stale.put(b"main:doc:1", b"payload").unwrap();
    engine.ft_create(HASH_TITLE).await.unwrap();
    // The hook read an older generation before `FT.CREATE` committed, so its
    // stale prewrite must conflict instead of committing an unindexed document.
    assert!(matches!(stale.commit().await, Err(KvError::Conflict)));

    // A retried transaction observes the new generation and indexes the key.
    let mut retry = begin(&fixture);
    engine
      .on_hash_write(&mut retry, b"doc:1", &field_map)
      .await
      .unwrap();
    retry.put(b"main:doc:1", b"payload").unwrap();
    retry.commit().await.unwrap();
    let index = engine.index("idx").await.unwrap();
    engine.flush_index(&index).await.unwrap();
    assert_eq!(
      engine
        .ft_search("idx", "late", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      1
    );
  });
}

#[test]
fn json_hook_write_conflicts_with_concurrent_index_drop() {
  let fixture = Fixture::new();
  let engine = fixture.engine();
  block_on(async {
    engine.ft_create(JSON_TITLE).await.unwrap();
    let mut stale = begin(&fixture);
    engine
      .on_json_write(&mut stale, b"doc:1", br#"{"title":"orphan row"}"#)
      .await
      .unwrap();
    engine.ft_dropindex(&["jit"]).await.unwrap();
    let keys = fixture.cluster.key_li();
    // The dropped index bumped the generation, so the in-flight JSON write
    // cannot commit rows under the retired index version.
    assert!(matches!(stale.commit().await, Err(KvError::Conflict)));
    assert_eq!(fixture.cluster.key_li(), keys);
  });
}

#[test]
fn hash_hook_write_conflicts_with_concurrent_schema_alter() {
  let fixture = Fixture::new();
  let engine = fixture.engine();
  block_on(async {
    engine.ft_create(HASH_TITLE).await.unwrap();
    let mut field_map = hash_field("altered schema");
    field_map.insert(Box::from("extra"), FieldValue::Text(Box::from("beta")));
    let mut stale = begin(&fixture);
    engine
      .on_hash_write(&mut stale, b"doc:1", &field_map)
      .await
      .unwrap();
    engine
      .ft_alter(&["idx", "SCHEMA", "ADD", "extra", "TEXT"])
      .await
      .unwrap();
    assert!(matches!(stale.commit().await, Err(KvError::Conflict)));

    let mut retry = begin(&fixture);
    engine
      .on_hash_write(&mut retry, b"doc:1", &field_map)
      .await
      .unwrap();
    retry.commit().await.unwrap();
    let index = engine.index("idx").await.unwrap();
    engine.flush_index(&index).await.unwrap();
    assert_eq!(
      engine
        .ft_search("idx", "@extra:beta", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      1
    );
  });
}

#[test]
fn json_hook_write_conflicts_with_concurrent_index_create() {
  let fixture = Fixture::new();
  let engine = fixture.engine();
  block_on(async {
    engine
      .ft_create(&[
        "seed_jit", "PREFIX", "1", "seed:", "SCHEMA", "title", "TEXT",
      ])
      .await
      .unwrap();
    let raw = br#"{"title":"late json"}"#;
    let mut stale = begin(&fixture);
    engine
      .on_json_write(&mut stale, b"doc:1", raw)
      .await
      .unwrap();
    stale.put(b"main:doc:1", b"payload").unwrap();
    engine.ft_create(JSON_TITLE).await.unwrap();
    // The hook read an older generation before `FT.CREATE` committed, so its
    // stale prewrite must conflict instead of committing an unindexed document.
    assert!(matches!(stale.commit().await, Err(KvError::Conflict)));

    // A retried transaction observes the new generation and indexes the key.
    let mut retry = begin(&fixture);
    engine
      .on_json_write(&mut retry, b"doc:1", raw)
      .await
      .unwrap();
    retry.put(b"main:doc:1", b"payload").unwrap();
    retry.commit().await.unwrap();
    let index = engine.index("jit").await.unwrap();
    engine.flush_index(&index).await.unwrap();
    assert_eq!(
      engine
        .ft_search("jit", "late", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      1
    );
  });
}

#[test]
fn hash_hook_write_conflicts_with_concurrent_index_drop() {
  let fixture = Fixture::new();
  let engine = fixture.engine();
  block_on(async {
    engine.ft_create(HASH_TITLE).await.unwrap();
    let mut stale = begin(&fixture);
    engine
      .on_hash_write(&mut stale, b"doc:1", &hash_field("orphan hash"))
      .await
      .unwrap();
    engine.ft_dropindex(&["idx"]).await.unwrap();
    let key_li = fixture.cluster.key_li();
    // The dropped index bumped the generation, so the in-flight hash write
    // cannot commit rows under the retired index version.
    assert!(matches!(stale.commit().await, Err(KvError::Conflict)));
    assert_eq!(fixture.cluster.key_li(), key_li);
  });
}

#[test]
fn concurrent_write_hooks_share_the_generation_fence() {
  let fixture = Fixture::new();
  let engine = fixture.engine();
  block_on(async {
    engine
      .ft_create(&["idx_a", "PREFIX", "1", "a:", "SCHEMA", "title", "TEXT"])
      .await
      .unwrap();
    engine
      .ft_create(&["idx_b", "PREFIX", "1", "b:", "SCHEMA", "title", "TEXT"])
      .await
      .unwrap();
    let gate = PrewriteGate::new();
    let client_a = new_gated_client(fixture.client(), Rc::clone(&gate));
    let engine_a = gated_engine(&fixture, client_a.clone());
    let mut txn_a = TiKvTxn::begin(client_a, TxnCfg::optimistic(), TimeoutBudget::empty())
      .await
      .unwrap();
    let mut txn_b = begin(&fixture);
    let a_start = txn_a.start_ts();
    engine_a
      .on_hash_write(&mut txn_a, b"a:1", &hash_field("alpha"))
      .await
      .unwrap();
    engine
      .on_hash_write(&mut txn_b, b"b:1", &hash_field("beta"))
      .await
      .unwrap();

    let mut cx = Context::from_waker(Waker::noop());
    let mut fut_a = pin!(txn_a.commit());
    // The first transaction pauses after prewrite, leaving its shared fence
    // lock live while the second transaction prewrites.
    assert!(fut_a.as_mut().poll(&mut cx).is_pending());
    assert!(
      fixture
        .cluster
        .txn_lock_li(a_start)
        .iter()
        .any(|lock| lock.lock_type == Op::SharedLock as i32)
    );
    let mut fut_b = pin!(txn_b.commit());
    assert!(poll_ready(fut_b.as_mut(), &mut cx).is_ok());

    gate.released.set(true);
    assert!(poll_ready(fut_a.as_mut(), &mut cx).is_ok());
    for name in ["idx_a", "idx_b"] {
      let index = engine.index(name).await.unwrap();
      engine.flush_index(&index).await.unwrap();
    }
    assert_eq!(
      engine
        .ft_search("idx_a", "alpha", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      1
    );
    assert_eq!(
      engine
        .ft_search("idx_b", "beta", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      1
    );
  });
}

#[test]
fn zero_index_skips_shared_lock_and_invalidates_across_threads() {
  let fixture = Fixture::new();
  let engine_a = fixture.engine();
  let engine_b = fixture.engine();
  let schema_gen_key = engine_a.key().schema_gen_key();
  assert_eq!(parse_schema_gen_key(&schema_gen_key), Some((org(), phys())));

  block_on(async {
    // 1. Zero-index warm-up stages no SharedLock.
    let mut warm = begin(&fixture);
    let warm_start = warm.start_ts();
    engine_a
      .on_hash_write(&mut warm, b"warm", &hash_field("warm"))
      .await
      .unwrap();
    warm.put(b"main:warm", b"v").unwrap();
    assert!(
      !fixture
        .cluster
        .txn_lock_li(warm_start)
        .iter()
        .any(|lock| lock.lock_type == Op::SharedLock as i32)
    );
    warm.commit().await.unwrap();

    // 2. Another engine instance creates an index (`engine_a` was warmed zero-index).
    engine_b.ft_create(HASH_TITLE).await.unwrap();
    let mut doc = begin(&fixture);
    engine_a
      .on_hash_write(&mut doc, b"doc:1", &hash_field("crossinstance"))
      .await
      .unwrap();
    doc.commit().await.unwrap();
    let index = engine_b.index("idx").await.unwrap();
    engine_b.flush_index(&index).await.unwrap();
    assert_eq!(
      engine_b
        .ft_search("idx", "crossinstance", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      1
    );
  });

  // 3. Verify another OS thread running `ft_create` bumps the process-wide epoch.
  let f2 = Fixture::new();
  let gate = PrewriteGate::new();
  gate.pause.set(false);
  gate.released.set(true);
  let gated_client = new_gated_client(f2.client(), Rc::clone(&gate));
  let e2 = gated_engine(&f2, gated_client.clone());
  block_on(async {
    let mut warm = TiKvTxn::begin(
      gated_client.clone(),
      TxnCfg::optimistic(),
      TimeoutBudget::empty(),
    )
    .await
    .unwrap();
    e2.on_hash_write(&mut warm, b"warm", &hash_field("warm"))
      .await
      .unwrap();
    warm.put(b"main:warm", b"v").unwrap();
    warm.commit().await.unwrap();
  });
  block_on(async {
    spawn_blocking(|| {
      let remote = Fixture::new();
      let remote_engine = remote.engine();
      block_on(remote_engine.ft_create(HASH_TITLE)).unwrap();
    })
    .await
    .unwrap();
  });

  // Seed a schema_gen row directly on `f2` without bumping on this thread: because
  // Thread 2 already bumped `BUMP_EPOCH`, `e2` must re-read `schema_gen_key`!
  block_on(async {
    let mut seed = begin(&f2);
    seed
      .put(&e2.key().schema_gen_key(), &1_u64.to_be_bytes())
      .unwrap();
    seed.commit().await.unwrap();

    gate.pause.set(true);
    gate.released.set(false);
    let mut check = TiKvTxn::begin(
      gated_client.clone(),
      TxnCfg::optimistic(),
      TimeoutBudget::empty(),
    )
    .await
    .unwrap();
    let check_start = check.start_ts();
    e2.on_hash_write(&mut check, b"doc:2", &hash_field("thread"))
      .await
      .unwrap();
    check.put(b"main:doc:2", b"v").unwrap();

    let mut cx = Context::from_waker(Waker::noop());
    let mut fut = pin!(check.commit());
    assert!(fut.as_mut().poll(&mut cx).is_pending());
    assert!(
      f2.cluster
        .txn_lock_li(check_start)
        .iter()
        .any(|lock| lock.lock_type == Op::SharedLock as i32),
      "cross-thread FT.CREATE must invalidate cached zero-index state"
    );
    gate.released.set(true);
    assert!(poll_ready(fut.as_mut(), &mut cx).is_ok());
  });
}

#[test]
fn zero_index_invalidates_when_remote_thread_drops_last_index() {
  let fixture = Fixture::new();
  let gate = PrewriteGate::new();
  gate.pause.set(false);
  gate.released.set(true);
  let gated_client = new_gated_client(fixture.client(), Rc::clone(&gate));
  let engine = gated_engine(&fixture, gated_client.clone());
  block_on(async {
    let mut warm = TiKvTxn::begin(
      gated_client.clone(),
      TxnCfg::optimistic(),
      TimeoutBudget::empty(),
    )
    .await
    .unwrap();
    engine
      .on_hash_write(&mut warm, b"warm", &hash_field("warm"))
      .await
      .unwrap();
    warm.put(b"main:warm", b"v").unwrap();
    warm.commit().await.unwrap();
  });

  // The remote create/drop pair models another core deleting the last index.
  block_on(async {
    spawn_blocking(|| {
      let remote = Fixture::new();
      let remote_engine = remote.engine();
      block_on(async {
        remote_engine.ft_create(HASH_TITLE).await.unwrap();
        remote_engine.ft_dropindex(&["idx"]).await.unwrap();
      });
    })
    .await
    .unwrap();
  });

  block_on(async {
    let mut seed = begin(&fixture);
    seed
      .put(&engine.key().schema_gen_key(), &1_u64.to_be_bytes())
      .unwrap();
    seed.commit().await.unwrap();

    gate.pause.set(true);
    gate.released.set(false);
    let mut check = TiKvTxn::begin(
      gated_client.clone(),
      TxnCfg::optimistic(),
      TimeoutBudget::empty(),
    )
    .await
    .unwrap();
    let check_start = check.start_ts();
    engine
      .on_hash_write(&mut check, b"doc:3", &hash_field("drop"))
      .await
      .unwrap();
    check.put(b"main:doc:3", b"v").unwrap();

    let mut cx = Context::from_waker(Waker::noop());
    let mut fut = pin!(check.commit());
    assert!(fut.as_mut().poll(&mut cx).is_pending());
    assert!(
      fixture
        .cluster
        .txn_lock_li(check_start)
        .iter()
        .any(|lock| lock.lock_type == Op::SharedLock as i32),
      "cross-thread FT.DROPINDEX must invalidate cached zero-index state"
    );
    gate.released.set(true);
    assert!(poll_ready(fut.as_mut(), &mut cx).is_ok());
  });
}

#[test]
fn concurrent_schema_epoch_bumps_are_monotonic() {
  const THREAD_CNT: usize = 4;
  const BUMPS_PER_THREAD: usize = 128;
  let epoch = TestSchemaEpoch;
  let shard = EPOCH_SHARD_CNT - 1;
  let before = epoch.current(shard);
  thread::scope(|scope| {
    for _ in 0..THREAD_CNT {
      scope.spawn(|| {
        for _ in 0..BUMPS_PER_THREAD {
          epoch.bump(shard);
        }
      });
    }
  });
  let after = epoch.current(shard);
  assert!(
    after >= before + (THREAD_CNT * BUMPS_PER_THREAD) as u64,
    "concurrent bumps must not lose updates: {before} -> {after}"
  );
}
