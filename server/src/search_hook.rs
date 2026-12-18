//! Secondary-index maintenance inside one data transaction.
//!
//! A data command opens one optimistic transaction and stages its container
//! mutations. Before that transaction commits, [`SearchHook`] reconciles every
//! affected key with the registered indexes through the same transaction, so
//! the data and its index rows become visible at one timestamp. Even when no
//! matching index exists, the reconciliation stages a shared lock fence on the
//! per-database schema generation key, so the data transaction is never
//! read-only, cannot use one-phase commit and must be discarded on failure
//! instead of committing the staged fence.

use core::{future::Future, mem, pin::Pin, result::Result as CoreResult};
use std::{cell::RefCell, rc::Rc};

use anydb_base::{Error as BaseError, JsonbDoc, tso_physical_ms};
use anydb_kv::{KvClient, MutOp, TiKvTxn};
use anydb_valkey_search::{Error as SearchError, OnKind};
use anydb_valkey_store::{
  Error as StoreError, Result as StoreResult, TxnHook, ValkeyStore, ValkeyType,
};
use ihash::{HashSet, HashSetExt};

use crate::backend::SearchHandle;

/// Pending index flush state shared by every hook of one store.
///
/// A failed post-commit flush of these indexes keeps its names here so the
/// next hook attempt retries them; HNSW merges stay persisted until flushed.
struct ExpireState<B: KvClient + 'static> {
  engine: SearchHandle<B>,
  pending_flush_li: RefCell<Vec<Box<str>>>,
}

impl<B: KvClient + 'static> ExpireState<B> {
  /// Binds one pending queue to a search engine.
  fn new(engine: SearchHandle<B>) -> Self {
    Self {
      engine,
      pending_flush_li: RefCell::new(Vec::new()),
    }
  }

  /// Removes expired keys from every matching index inside `txn`.
  async fn attach(&self, txn: &mut TiKvTxn<B>, key_li: &[&[u8]]) -> StoreResult<Vec<Box<str>>> {
    self
      .engine
      .on_key_li_delete(txn, key_li)
      .await
      .map_err(index_err)
  }

  /// Flushes pending merges, retaining the indexes whose flush failed.
  ///
  /// The merged list is written back before the first await, so a cancelled
  /// command keeps every unflushed name for the next attempt.
  async fn after_commit(&self, name_li: &[Box<str>]) -> StoreResult<()> {
    let pending = mem::take(&mut *self.pending_flush_li.borrow_mut());
    let mut merged = Vec::new();
    let mut seen = HashSet::new();
    for name in pending.into_iter().chain(name_li.iter().cloned()) {
      if seen.insert(name.clone()) {
        merged.push(name);
      }
    }
    *self.pending_flush_li.borrow_mut() = merged.clone();
    let mut failed_li = Vec::new();
    let mut first_err = None;
    for name in merged {
      match self.engine.index(&name).await {
        Ok(index) => {
          if let Err(err) = self.engine.flush_index(&index).await {
            failed_li.push(name);
            if first_err.is_none() {
              first_err = Some(index_err(err));
            }
          }
        }
        Err(SearchError::IndexMissing(_)) => {}
        Err(err) => {
          failed_li.push(name);
          if first_err.is_none() {
            first_err = Some(index_err(err));
          }
        }
      }
    }
    *self.pending_flush_li.borrow_mut() = failed_li.clone();
    match first_err {
      Some(err) => Err(flush_error(err, failed_li)),
      None => Ok(()),
    }
  }
}

/// Type-erased attach future of one expire hook call.
type AttachFuture<'a> = Pin<Box<dyn Future<Output = StoreResult<Vec<Box<str>>>> + 'a>>;
/// Type-erased post-commit future of one expire hook call.
type AfterFuture<'a> = Pin<Box<dyn Future<Output = StoreResult<()>> + 'a>>;

/// Builds the attach future of one expire hook call.
fn attach_future<'a, B: KvClient + 'static>(
  state: Rc<ExpireState<B>>,
  txn: &'a mut TiKvTxn<B>,
  key_li: &'a [&'a [u8]],
) -> AttachFuture<'a> {
  Box::pin(async move { state.attach(txn, key_li).await })
}

/// Builds the post-commit future of one expire hook call.
fn after_future<'a, B: KvClient + 'static>(
  state: Rc<ExpireState<B>>,
  name_li: &'a [Box<str>],
) -> AfterFuture<'a> {
  Box::pin(async move { state.after_commit(name_li).await })
}

/// Installs the lazy-expiry search cleanup hook on one store once.
pub(crate) fn ensure_expire_hook<B: KvClient + 'static>(
  store: &ValkeyStore<B>,
  engine: &SearchHandle<B>,
) {
  if store.has_expire_hook() {
    return;
  }
  let state = Rc::new(ExpireState::new(Rc::clone(engine)));
  let attach_state = Rc::clone(&state);
  let after_state = state;
  store.install_expire_hook(
    move |txn, key_li| attach_future(Rc::clone(&attach_state), txn, key_li),
    move |name_li| after_future(Rc::clone(&after_state), name_li),
  );
}

/// Reconciles the search indexes of the keys one data transaction wrote.
pub(crate) struct SearchHook<B: KvClient + 'static> {
  store: Rc<ValkeyStore<B>>,
  engine: SearchHandle<B>,
}

impl<B: KvClient + 'static> SearchHook<B> {
  /// Binds one hook to the store and search engine of a database.
  pub(crate) fn new(store: Rc<ValkeyStore<B>>, engine: SearchHandle<B>) -> Self {
    ensure_expire_hook(&store, &engine);
    Self { store, engine }
  }

  /// Reconciles the search indexes of the keys one data transaction wrote.
  ///
  /// `doc_li` is aligned with `key_li` and carries the validated post-write
  /// JSON document of the edit path, so a JSON write does not reread or copy
  /// the document bytes. An empty slot marks an unchanged document of that
  /// edit path and stages no index work. A missing document list keeps the
  /// read fallback for mutations that produced a JSON key through another
  /// container command.
  async fn attach_key_li<'a>(
    &'a self,
    txn: &'a mut TiKvTxn<B>,
    key_li: &'a [&'a [u8]],
    doc_li: Option<&'a [Option<&'a JsonbDoc>]>,
  ) -> CoreResult<Vec<Box<str>>, StoreError> {
    let claim_li = self
      .engine
      .claim_key_li(txn, key_li)
      .await
      .map_err(index_err)?;
    if claim_li.iter().all(|claim| claim.is_empty()) {
      return Ok(Vec::new());
    }
    let mut flush_li = Vec::new();
    for (pos, (key, &claim)) in key_li.iter().zip(claim_li.iter()).enumerate() {
      if claim.is_empty() {
        continue;
      }
      match self.store.type_of_txn(txn, key).await? {
        Some(ValkeyType::Hash) => {
          // A rename or copy can replace a JSON document with a hash under the
          // same key, so the stale document of the other kind is removed first.
          // The hash index is rewritten in place, so it is never deleted here.
          if claim.json {
            flush_li.extend(
              self
                .engine
                .on_key_delete_kind(txn, key, OnKind::Json)
                .await
                .map_err(index_err)?,
            );
          }
          if claim.hash {
            if let Some(patch_li) = self.collect_hash_patch_li(txn, key).await?
              && let Some(patched_flush_li) = self
                .engine
                .on_hash_raw_patch(txn, key, &patch_li)
                .await
                .map_err(index_err)?
            {
              flush_li.extend(patched_flush_li);
              continue;
            }
            let field_li = self.store.hash_pair_li_txn(txn, key).await?;
            flush_li.extend(
              self
                .engine
                .on_hash_raw_write(txn, key, &field_li)
                .await
                .map_err(index_err)?,
            );
          }
        }
        Some(ValkeyType::Json) => {
          // The mirror case: a hash that was replaced by this document must
          // leave every hash index before the JSON document is written.
          if claim.hash {
            flush_li.extend(
              self
                .engine
                .on_key_delete_kind(txn, key, OnKind::Hash)
                .await
                .map_err(index_err)?,
            );
          }
          if claim.json {
            match doc_li.and_then(|slot_li| slot_li.get(pos)).copied() {
              Some(Some(doc)) => {
                flush_li.extend(
                  self
                    .engine
                    .on_json_ref_write(txn, key, doc.as_ref())
                    .await
                    .map_err(index_err)?,
                );
              }
              // The edit path marks an unchanged document with an empty slot,
              // so it stages no index writes and never rereads the payload.
              Some(None) => {}
              None => {
                if let Some(raw) = self.store.json_byte_txn(txn, key).await? {
                  flush_li.extend(
                    self
                      .engine
                      .on_json_write(txn, key, &raw)
                      .await
                      .map_err(index_err)?,
                  );
                }
              }
            }
          }
        }
        _ => flush_li.extend(
          self
            .engine
            .on_key_delete(txn, key)
            .await
            .map_err(index_err)?,
        ),
      }
    }
    // A batch transaction may touch the same vector index through several
    // keys or through both an old and a new kind. Flush each index once.
    let mut seen = HashSet::new();
    flush_li.retain(|name| seen.insert(name.clone()));
    Ok(flush_li)
  }

  /// Extracts staged external field patches for `key` when the transaction modified
  /// existing hash field rows without replacing the container.
  async fn collect_hash_patch_li(
    &self,
    txn: &TiKvTxn<B>,
    key: &[u8],
  ) -> CoreResult<Option<Vec<(Vec<u8>, Option<Vec<u8>>)>>, StoreError> {
    let meta_key = anydb_valkey_store::meta_key(self.store.org_id(), self.store.phys_db(), key);
    let meta = {
      let mutation_li = txn.state().mutation_li();
      if mutation_li
        .iter()
        .any(|entry| entry.key.starts_with(anydb_valkey_store::SYS_VALKEY_GC))
      {
        return Ok(None);
      }
      match mutation_li.iter().rev().find(|entry| entry.key == meta_key) {
        Some(entry) if entry.op == MutOp::Delete => return Ok(None),
        Some(entry) if entry.op == MutOp::Put => {
          let meta = anydb_valkey_store::decode_meta(&entry.value)?;
          if self
            .store
            .recorded_ext_hash_version(txn.start_ts(), &meta_key)
            != Some(meta.version)
          {
            return Ok(None);
          }
          meta
        }
        _ => match self.store.hash_meta_txn(txn, key).await? {
          Some((meta, _inline)) => meta,
          None => return Ok(None),
        },
      }
    };
    if meta.kind != ValkeyType::Hash || meta.encoding_tag() != anydb_valkey_store::HASH_ENC_EXTERNAL
    {
      return Ok(None);
    }
    let prefix = self.store.hash_row_prefix(meta.version);
    let now_ms = tso_physical_ms(txn.start_ts());
    let mut patch_li = Vec::new();
    for entry in txn.state().mutation_li() {
      let Some(field) = entry.key.strip_prefix(prefix.as_slice()) else {
        continue;
      };
      match entry.op {
        MutOp::Put => {
          let val = self.store.hash_row_decode_live(&entry.value, now_ms)?;
          patch_li.push((field.to_vec(), val));
        }
        MutOp::Delete => patch_li.push((field.to_vec(), None)),
        MutOp::Lock | MutOp::SharedLock => {}
      }
    }
    Ok((!patch_li.is_empty()).then_some(patch_li))
  }
}

impl<B: KvClient + 'static> TxnHook<B> for SearchHook<B> {
  type Error = StoreError;

  async fn attach<'a>(
    &'a self,
    txn: &'a mut TiKvTxn<B>,
    key_li: &'a [&'a [u8]],
  ) -> CoreResult<Vec<Box<str>>, StoreError> {
    self.attach_key_li(txn, key_li, None).await
  }

  async fn attach_json<'a>(
    &'a self,
    txn: &'a mut TiKvTxn<B>,
    key_li: &'a [&'a [u8]],
    doc_li: &'a [Option<&'a JsonbDoc>],
  ) -> CoreResult<Vec<Box<str>>, StoreError> {
    self.attach_key_li(txn, key_li, Some(doc_li)).await
  }

  async fn after_commit<'a>(&'a self, name_li: &'a [Box<str>]) -> CoreResult<(), StoreError> {
    self.store.flush_expire_hook(name_li).await
  }

  fn pending_name_li(&self, err: &StoreError) -> Vec<Box<str>> {
    match err {
      StoreError::IndexPending { name_li, .. } => name_li.clone(),
      _ => Vec::new(),
    }
  }
}

/// Wraps one search failure as a store-level index error.
fn index_err(err: SearchError) -> StoreError {
  match err {
    SearchError::Base(BaseError::CpuLimit)
    | SearchError::Store(StoreError::Base(BaseError::CpuLimit)) => {
      StoreError::Base(BaseError::CpuLimit)
    }
    other => StoreError::Index(other.to_string().into_boxed_str()),
  }
}

/// Wraps a failed post-commit flush while preserving a CPU-limit failure.
///
/// Callers classify a CPU-limit error as a request-level retry, so only other
/// failures carry the pending index compensation list.
fn flush_error(err: StoreError, failed_li: Vec<Box<str>>) -> StoreError {
  match err {
    err @ StoreError::Base(BaseError::CpuLimit) => err,
    other => {
      let message = match &other {
        StoreError::Index(message) => message.clone(),
        other => Box::from(other.to_string()),
      };
      StoreError::IndexPending {
        message,
        name_li: failed_li,
      }
    }
  }
}

#[cfg(test)]
mod test {
  use core::{cell::Cell, future::Future};
  use std::{rc::Rc, time::Instant};

  use anydb_base::{AdaptiveWindow, DatabaseId, Error as BaseError, OrgId, TimeoutBudget};
  use anydb_kv::{
    CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvResult,
    Route, ScanReq,
    rpc::{
      BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
      CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
      PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
    },
  };
  use anydb_kv_mock::{MockCluster, MockTiKvClient, PairLi, ValueLi};
  use anydb_valkey_search::{SearchEngine, SearchEngineScope};
  use anydb_valkey_store::{DbMapEntry, Error as StoreError, PhysDb, ValkeyKeyspace, ValkeyStore};
  use hio::MockRuntime;

  use super::{ExpireState, SearchHook, after_future, attach_future, flush_error};
  use crate::backend_core::ValkeySchemaEpoch;

  /// Client whose data reads can be failed to make one index lookup fail.
  #[derive(Clone)]
  struct FailReadClient {
    inner: MockTiKvClient,
    fail_get: Rc<Cell<bool>>,
  }

  impl KvIdentity for FailReadClient {
    fn keyspace(&self) -> &KeyspaceCodec {
      self.inner.keyspace()
    }

    fn cluster_id(&self) -> u64 {
      self.inner.cluster_id()
    }
  }

  impl KvTxnRpc for FailReadClient {
    async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
      self.inner.prewrite(req).await
    }

    async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
      self.inner.commit(req).await
    }

    async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
      self.inner.rollback(req).await
    }

    async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
      self.inner.pessimistic_lock(req).await
    }

    async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
      self.inner.pessimistic_rollback(req).await
    }

    async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
      self.inner.check_secondary_lock(req).await
    }

    async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
      self.inner.check_txn_status(req).await
    }

    async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
      self.inner.resolve_lock(req).await
    }

    async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
      self.inner.heartbeat(req).await
    }

    async fn flush(&self, req: FlushReq) -> KvResult<()> {
      self.inner.flush(req).await
    }

    async fn buffer_get(&self, req: BufferGetReq) -> KvResult<ValueLi> {
      self.inner.buffer_get(req).await
    }
  }

  impl KvClient for FailReadClient {
    async fn tso(&self) -> KvResult<u64> {
      self.inner.tso().await
    }

    async fn get(&self, req: GetReq) -> KvResult<ValueLi> {
      let hits_index = req
        .key_li
        .iter()
        .any(|key| key.windows(4).any(|window| window == b"vidx"));
      if self.fail_get.get() && hits_index {
        return Err(KvError::RegionError("injected read failure"));
      }
      self.inner.get(req).await
    }

    async fn scan(&self, req: ScanReq) -> KvResult<PairLi> {
      self.inner.scan(req).await
    }

    async fn scan_reverse(&self, req: ScanReq) -> KvResult<PairLi> {
      self.inner.scan_reverse(req).await
    }

    async fn get_store_safe_ts(
      &self,
      store_id: u64,
      start: &[u8],
      end: &[u8],
      budget: TimeoutBudget,
      now: Instant,
    ) -> KvResult<u64> {
      self
        .inner
        .get_store_safe_ts(store_id, start, end, budget, now)
        .await
    }

    async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
      self.inner.coprocessor(req).await
    }

    async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
      self.inner.destroy_range(req).await
    }

    fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
      self.inner.route(start, end)
    }

    fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
      self.inner.window(store_id)
    }

    fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
      self.inner.route_prefix(start, end, max_region)
    }

    fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
      self.inner.route_suffix(lower, upper, max_region)
    }

    async fn warm_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> KvResult<()> {
      self.inner.warm_prefix(start, end, max_region).await
    }

    async fn warm_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> KvResult<()> {
      self.inner.warm_suffix(lower, upper, max_region).await
    }

    fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
      self.inner.region_cnt(key_li)
    }

    async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
      self.inner.warm_region_cnt(key_li).await
    }
  }

  fn block_on<F: Future>(fut: F) -> F::Output {
    let rt = MockRuntime::new().expect("mock runtime");
    rt.block_on(fut)
  }

  fn vector() -> Vec<u8> {
    let mut raw = Vec::with_capacity(8);
    for value in [1.0_f32, 2.0] {
      raw.extend_from_slice(&value.to_le_bytes());
    }
    raw
  }

  #[test]
  fn expire_state_keeps_pending_flush_and_recovers_on_the_next_write() {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").unwrap();
    let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
    let fail_get = Rc::new(Cell::new(false));
    let client = FailReadClient {
      inner: MockTiKvClient::new(cluster, codec),
      fail_get: Rc::clone(&fail_get),
    };
    let store = Rc::new(
      ValkeyStore::new(
        client.clone(),
        keyspace.clone(),
        OrgId::new(1),
        DatabaseId::new(0),
      )
      .unwrap(),
    );
    let engine = Rc::new(SearchEngine::with_scope(
      client,
      keyspace,
      SearchEngineScope::new(
        OrgId::new(1),
        0,
        DbMapEntry {
          phys: PhysDb::identity(0),
          db_epoch: 0,
        },
        1,
        ValkeySchemaEpoch,
      ),
    ));
    block_on(engine.ft_create(&[
      "vidx",
      "PREFIX",
      "1",
      "doc:",
      "SCHEMA",
      "title",
      "TEXT",
      "vec",
      "VECTOR",
      "HNSW",
      "6",
      "TYPE",
      "FLOAT32",
      "DIM",
      "2",
      "DISTANCE_METRIC",
      "L2",
    ]))
    .unwrap();
    let state = Rc::new(ExpireState::new(Rc::clone(&engine)));
    let attach_state = Rc::clone(&state);
    let after_state = Rc::clone(&state);
    store.install_expire_hook(
      move |txn, key_li| attach_future(Rc::clone(&attach_state), txn, key_li),
      move |name_li| after_future(Rc::clone(&after_state), name_li),
    );
    let hook = SearchHook::new(Rc::clone(&store), Rc::clone(&engine));
    let raw = vector();
    let pair_li = vec![
      (b"title".to_vec(), b"kept".to_vec()),
      (b"vec".to_vec(), raw.clone()),
    ];

    fail_get.set(true);
    let res: Result<u64, StoreError> = block_on(store.hset_with_hook(b"doc:1", &pair_li, &hook));
    assert_eq!(
      res.unwrap(),
      2,
      "a post-commit flush failure is not a write failure"
    );
    assert_eq!(store.commit_warn_cnt(), 2);
    assert_eq!(store.commit_warn_name_li(), vec![Box::from("vidx")]);
    assert_eq!(
      state.pending_flush_li.borrow().as_slice(),
      &[Box::from("vidx")],
      "the failed flush must stay pending"
    );

    fail_get.set(false);
    let res: Result<u64, StoreError> = block_on(store.hset_with_hook(b"doc:2", &pair_li, &hook));
    assert_eq!(res.unwrap(), 2);
    assert_eq!(
      state.pending_flush_li.borrow().len(),
      0,
      "the next successful write must flush the pending index list"
    );
    assert_eq!(
      store.commit_warn_cnt(),
      2,
      "a recovered flush must not add another warning"
    );
  }

  #[test]
  fn flush_error_preserves_cpu_limit_and_wraps_other_failures() {
    let cpu = flush_error(
      StoreError::Base(BaseError::CpuLimit),
      vec![Box::from("vidx")],
    );
    assert!(matches!(cpu, StoreError::Base(BaseError::CpuLimit)));
    let pending = flush_error(
      StoreError::Index(Box::from("merge failed")),
      vec![Box::from("vidx")],
    );
    assert!(matches!(&pending, StoreError::IndexPending { .. }));
    if let StoreError::IndexPending { message, name_li } = pending {
      assert_eq!(message.as_ref(), "merge failed");
      assert_eq!(name_li, vec![Box::from("vidx")]);
    }
  }
}
