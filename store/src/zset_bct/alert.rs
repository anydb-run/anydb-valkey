//! Test-only out-of-band observation and deterministic interleaving of
//! post-commit sorted-set tree maintenance.

use core::{
  cell::{Cell, RefCell},
  future::poll_fn,
  mem,
  task::Poll,
};

use anydb_kv::KvClient;

use crate::ValkeyStore;

/// One drained maintenance alert: key, container version and kind.
type Alert = (Vec<u8>, u64, &'static str);

/// Alert raised when the anchor rows hold malformed records.
pub(super) const ALERT_CORRUPT: &str = "corrupt";
/// Alert raised when maintenance fails for a non-corruption reason.
pub(super) const ALERT_FAILED: &str = "failed";
/// Alert raised when every bounded maintenance attempt lost a conflict.
pub(super) const ALERT_RETRY_EXHAUSTED: &str = "retry_exhausted";
/// Alert raised when the quarantine pass that disables an untrusted tree fails.
pub(super) const ALERT_QUARANTINE_FAILED: &str = "quarantine_failed";

/// Largest number of undrained alerts kept per thread.
const ALERT_MAX: usize = 64;

const PAUSE_OFF: u8 = 0;
const PAUSE_ARMED: u8 = 1;
const PAUSE_WAITING: u8 = 2;
const PAUSE_RELEASED: u8 = 3;

thread_local! {
  static ALERT_LI: RefCell<Vec<Alert>> = const { RefCell::new(Vec::new()) };
  static PAUSE_STATE: Cell<u8> = const { Cell::new(PAUSE_OFF) };
}

/// Records one maintenance alert without touching the command result.
pub(super) fn push_alert(key: &[u8], version: u64, kind: &'static str) {
  ALERT_LI.with(|slot| {
    let mut alert_li = slot.borrow_mut();
    if alert_li.len() >= ALERT_MAX {
      alert_li.remove(0);
    }
    alert_li.push((key.to_vec(), version, kind));
  });
}

/// Waits at the one-shot post-commit pause seam when a test armed it.
pub(super) async fn pause_gate() {
  poll_fn(|cx| match PAUSE_STATE.get() {
    PAUSE_ARMED => {
      PAUSE_STATE.set(PAUSE_WAITING);
      cx.waker().wake_by_ref();
      Poll::Pending
    }
    PAUSE_WAITING => {
      cx.waker().wake_by_ref();
      Poll::Pending
    }
    PAUSE_RELEASED => {
      PAUSE_STATE.set(PAUSE_OFF);
      Poll::Ready(())
    }
    _ => Poll::Ready(()),
  })
  .await;
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Drains the sorted-set maintenance alerts recorded on this thread.
  pub(super) fn zset_bct_alert_take(&self) -> Vec<Alert> {
    ALERT_LI.with(|slot| mem::take(&mut *slot.borrow_mut()))
  }

  /// Arms the one-shot pause before the next post-commit maintenance pass.
  pub(super) fn zset_bct_pause_arm(&self) {
    PAUSE_STATE.set(PAUSE_ARMED);
  }

  /// Whether the armed maintenance pass is currently paused.
  pub(super) fn zset_bct_pause_observed(&self) -> bool {
    PAUSE_STATE.get() == PAUSE_WAITING
  }

  /// Releases an armed or paused maintenance pass.
  pub(super) fn zset_bct_pause_release(&self) {
    PAUSE_STATE.set(PAUSE_RELEASED);
  }
}

#[cfg(test)]
mod tests {
  use core::{
    future::Future,
    pin::Pin,
    task::{Context, Poll, Waker},
  };

  use anydb_base::{DatabaseId, OrgId, TimeoutBudget};
  use anydb_kv::{KvClient, KvError, TiKvTxn, TxnCfg};
  use anydb_kv_mock::{MockCluster, MockTiKvClient, begin_mock};
  use hio::MockRuntime;

  use crate::{
    Error, KeyValue, PhysDb, Result, SetCfg, SubTag, ValkeyKeyspace, ValkeyMeta, ValkeyStore,
    ValkeyType, ZAddCfg, ZItem, decode_meta, encode_meta, meta_key, sub_key, version_end,
    zset_index_start,
  };

  type EmptyAttach<'a> = Pin<Box<dyn Future<Output = Result<Vec<Box<str>>>> + 'a>>;
  type EmptyAfter<'a> = Pin<Box<dyn Future<Output = Result<()>> + 'a>>;

  struct Fixture {
    store: ValkeyStore<MockTiKvClient>,
    cluster: MockCluster,
    keyspace: ValkeyKeyspace,
  }

  fn org() -> OrgId {
    OrgId::new(1)
  }

  fn db() -> DatabaseId {
    DatabaseId::new(2)
  }

  fn phys() -> PhysDb {
    PhysDb::identity(db().get())
  }

  fn block_on<F: Future>(fut: F) -> F::Output {
    let rt = MockRuntime::new().expect("mock runtime");
    rt.block_on(async {
      let out = fut.await;
      hio::yield_now().await;
      out
    })
  }

  fn empty_attach<'a, B: KvClient + 'static>(
    _txn: &'a mut TiKvTxn<B>,
    _key_li: &'a [&'a [u8]],
  ) -> EmptyAttach<'a> {
    Box::pin(async { Ok(Vec::new()) })
  }

  fn empty_after<'a>(_name_li: &'a [Box<str>]) -> EmptyAfter<'a> {
    Box::pin(async { Ok(()) })
  }

  fn fixture() -> Fixture {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").unwrap();
    let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
    let client = MockTiKvClient::new(cluster.clone(), codec);
    let store = ValkeyStore::new(client, keyspace.clone(), org(), db()).unwrap();
    store.install_expire_hook(empty_attach, empty_after);
    Fixture {
      store,
      cluster,
      keyspace,
    }
  }

  impl Fixture {
    fn meta(&self, key: &[u8]) -> Option<ValkeyMeta> {
      let raw = self
        .cluster
        .get_value(&self.keyspace.pack(&meta_key(org(), phys(), key)), u64::MAX)?;
      Some(decode_meta(&raw).unwrap())
    }

    fn tag_pair_li(&self, version: u64, tag: SubTag) -> Vec<KeyValue> {
      let logical_begin = sub_key(org(), phys(), version, tag, &[]);
      let begin = self.keyspace.pack(&logical_begin);
      let end = self.keyspace.pack(&version_end(org(), phys(), version));
      let tag_pos = logical_begin.len().saturating_sub(1);
      self
        .cluster
        .scan_range(&begin, &end, u64::MAX, 4096)
        .into_iter()
        .filter_map(|(key, value)| {
          let logical = self.keyspace.strip(&key).ok()?.to_vec();
          (logical.get(tag_pos) == Some(&tag.tag())).then_some((logical, value))
        })
        .collect()
    }
  }

  fn poll_once<F: Future>(fut: &mut Pin<Box<F>>) -> Poll<F::Output> {
    let mut cx = Context::from_waker(Waker::noop());
    fut.as_mut().poll(&mut cx)
  }

  fn poll_until_paused<F: Future>(fut: &mut Pin<Box<F>>, f: &Fixture) {
    for _ in 0..64 {
      if f.store.zset_bct_pause_observed() {
        return;
      }
      match poll_once(fut) {
        Poll::Pending => {}
        Poll::Ready(_) => panic!("command finished before the maintenance pause"),
      }
    }
    panic!("maintenance pause was not observed");
  }

  fn scale_li(cnt: usize) -> Vec<ZItem> {
    (0..cnt)
      .map(|idx| ZItem::new(idx as f64, format!("q{idx:05}").into_bytes()))
      .collect()
  }

  fn direct_txn(f: &Fixture) -> TiKvTxn<MockTiKvClient> {
    block_on(begin_mock(
      f.cluster.clone(),
      f.cluster.codec("anydb").unwrap(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    ))
    .unwrap()
  }

  fn commit_put(f: &Fixture, key: &[u8], value: &[u8]) {
    let mut txn = direct_txn(f);
    txn.put(key, value).unwrap();
    block_on(txn.commit()).unwrap();
  }

  fn commit_delete(f: &Fixture, key: &[u8]) {
    let mut txn = direct_txn(f);
    txn.delete(key).unwrap();
    block_on(txn.commit()).unwrap();
  }

  #[test]
  fn maintain_reports_corruption_without_overriding_the_committed_add() {
    let f = fixture();
    block_on(f.store.zadd(b"z", &scale_li(8_200), ZAddCfg::default())).unwrap();
    let mut meta = f.meta(b"z").unwrap();
    assert!(!meta.bct_enabled());
    meta.set_bct_enabled(true);
    let key = meta_key(org(), phys(), b"z");
    let broken = zset_index_start(org(), phys(), meta.version);
    commit_put(&f, &key, &encode_meta(&meta).unwrap());
    commit_put(&f, &broken, &[]);

    let out = block_on(f.store.zadd(
      b"z",
      &[ZItem::new(9_000.0, b"fresh".to_vec())],
      ZAddCfg::default(),
    ))
    .unwrap();
    assert_eq!(out.added, 1);
    assert_eq!(
      block_on(f.store.zscore(b"z", b"fresh")).unwrap(),
      Some(9_000.0)
    );
    let alert_li = f.store.zset_bct_alert_take();
    assert!(
      alert_li
        .iter()
        .any(|(alert_key, alert_version, kind)| alert_key == b"z"
          && *alert_version == meta.version
          && *kind == "corrupt"),
      "missing corruption alert: {alert_li:?}"
    );
    assert!(!f.meta(b"z").unwrap().bct_enabled());

    commit_delete(&f, &broken);
    assert_eq!(
      block_on(f.store.zrank(b"z", b"fresh"))
        .unwrap()
        .unwrap()
        .rank,
      8_200
    );
    assert!(f.meta(b"z").unwrap().bct_enabled());
  }

  #[test]
  fn post_commit_set_fences_off_the_old_maintenance() {
    let f = fixture();
    block_on(f.store.zadd(b"z", &scale_li(8_200), ZAddCfg::default())).unwrap();
    block_on(f.store.zrank(b"z", b"q00001")).unwrap();
    let old_meta = f.meta(b"z").unwrap();
    assert!(old_meta.bct_enabled());

    f.store.zset_bct_pause_arm();
    let fresh_li = [ZItem::new(9_000.0, b"fresh".to_vec())];
    let mut add = Box::pin(f.store.zadd(b"z", &fresh_li, ZAddCfg::default()));
    poll_until_paused(&mut add, &f);
    assert_eq!(
      block_on(f.store.zscore(b"z", b"fresh")).unwrap(),
      Some(9_000.0)
    );
    let tree_before = f.tag_pair_li(old_meta.version, SubTag::Bct);

    block_on(f.store.set(b"z", b"scalar", SetCfg::default())).unwrap();
    f.store.zset_bct_pause_release();
    let out = block_on(add).unwrap();
    assert_eq!(out.added, 1);

    let new_meta = f.meta(b"z").unwrap();
    assert_eq!(new_meta.kind, ValkeyType::String);
    assert_ne!(new_meta.version, old_meta.version);
    assert_eq!(
      block_on(f.store.get(b"z")).unwrap(),
      Some(b"scalar".to_vec())
    );
    assert_eq!(f.tag_pair_li(old_meta.version, SubTag::Bct), tree_before);
    assert!(f.store.zset_bct_alert_take().is_empty());
  }

  #[test]
  fn post_commit_delete_and_recreate_keep_the_new_object_intact() {
    let f = fixture();
    block_on(f.store.zadd(b"z", &scale_li(8_200), ZAddCfg::default())).unwrap();
    block_on(f.store.zrank(b"z", b"q00001")).unwrap();
    let old_meta = f.meta(b"z").unwrap();

    f.store.zset_bct_pause_arm();
    let fresh_li = [ZItem::new(9_000.0, b"fresh".to_vec())];
    let mut add = Box::pin(f.store.zadd(b"z", &fresh_li, ZAddCfg::default()));
    poll_until_paused(&mut add, &f);
    let tree_before = f.tag_pair_li(old_meta.version, SubTag::Bct);

    assert_eq!(block_on(f.store.del(&[b"z".to_vec()])).unwrap(), 1);
    let rebuilt = block_on(f.store.zadd(
      b"z",
      &[ZItem::new(1.0, b"new".to_vec())],
      ZAddCfg::default(),
    ))
    .unwrap();
    assert_eq!(rebuilt.added, 1);
    let new_meta = f.meta(b"z").unwrap();
    assert_ne!(new_meta.version, old_meta.version);

    f.store.zset_bct_pause_release();
    let out = block_on(add).unwrap();
    assert_eq!(out.added, 1);
    assert_eq!(block_on(f.store.zscore(b"z", b"new")).unwrap(), Some(1.0));
    assert_eq!(block_on(f.store.zscore(b"z", b"fresh")).unwrap(), None);
    assert_eq!(f.tag_pair_li(old_meta.version, SubTag::Bct), tree_before);
  }

  #[test]
  fn precommit_conflict_keeps_the_score_at_zero_writes() {
    let f = fixture();
    block_on(f.store.zadd(b"z", &scale_li(8_200), ZAddCfg::default())).unwrap();
    block_on(f.store.zrank(b"z", b"q00001")).unwrap();
    let before = block_on(f.store.zscore(b"z", b"q00001")).unwrap();

    f.cluster.inject_prewrite_conflict();
    assert!(matches!(
      block_on(f.store.zincrby(b"z", b"q00001", 10.0)),
      Err(Error::Kv(KvError::Conflict))
    ));
    assert_eq!(block_on(f.store.zscore(b"z", b"q00001")).unwrap(), before);

    assert_eq!(
      block_on(f.store.zincrby(b"z", b"q00001", 10.0)).unwrap(),
      before.unwrap() + 10.0
    );
    assert_eq!(
      block_on(f.store.zscore(b"z", b"q00001")).unwrap(),
      before.map(|score| score + 10.0)
    );
  }

  #[test]
  fn maintenance_read_failure_reports_one_increment_and_recovers() {
    let f = fixture();
    block_on(f.store.zadd(b"z", &scale_li(8_200), ZAddCfg::default())).unwrap();
    block_on(f.store.zrank(b"z", b"q00001")).unwrap();
    let old_meta = f.meta(b"z").unwrap();

    f.store.zset_bct_pause_arm();
    let mut incr = Box::pin(f.store.zincrby(b"z", b"fresh", 9_000.0));
    poll_until_paused(&mut incr, &f);
    assert_eq!(
      block_on(f.store.zscore(b"z", b"fresh")).unwrap(),
      Some(9_000.0)
    );
    let broken_key = f
      .tag_pair_li(old_meta.version, SubTag::Bct)
      .first()
      .map(|(key, _)| key.clone())
      .expect("materialized tree rows");
    commit_put(&f, &broken_key, b"bad anchor");

    f.store.zset_bct_pause_release();
    assert_eq!(block_on(incr).unwrap(), 9_000.0);
    assert_eq!(
      block_on(f.store.zscore(b"z", b"fresh")).unwrap(),
      Some(9_000.0)
    );
    let alert_li = f.store.zset_bct_alert_take();
    assert!(
      alert_li
        .iter()
        .any(|(alert_key, alert_version, kind)| alert_key == b"z"
          && *alert_version == old_meta.version
          && *kind == "corrupt"),
      "missing read-failure alert: {alert_li:?}"
    );
    assert!(!f.meta(b"z").unwrap().bct_enabled());

    assert_eq!(
      block_on(f.store.zrank(b"z", b"fresh"))
        .unwrap()
        .unwrap()
        .rank,
      8_200
    );
    assert!(f.meta(b"z").unwrap().bct_enabled());
  }
}
