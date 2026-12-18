//! Shared `KvClient` test proxy eliminating per-test boilerplate.

use core::{cell::Cell, future::Future, ops::Deref};
use std::{rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, TimeoutBudget};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvResult,
  Route, ScanLockReq, ScanLockResp, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockTiKvClient, PairLi, ValueLi};
use anydb_valkey_store::SYS_VALKEY_DROP_TS;

/// Interception hook for [`ProxyKvClient`].
pub trait KvClientHook: Clone + 'static {
  fn on_tso(&self, inner: &MockTiKvClient) -> impl Future<Output = KvResult<u64>> {
    inner.tso()
  }

  fn on_get(&self, inner: &MockTiKvClient, req: GetReq) -> impl Future<Output = KvResult<ValueLi>> {
    inner.get(req)
  }

  fn on_scan(
    &self,
    inner: &MockTiKvClient,
    req: ScanReq,
  ) -> impl Future<Output = KvResult<PairLi>> {
    inner.scan(req)
  }

  fn on_scan_byte(
    &self,
    inner: &MockTiKvClient,
    req: ScanReq,
    byte_max: usize,
  ) -> impl Future<Output = KvResult<PairLi>> {
    inner.scan_byte(req, byte_max)
  }

  fn on_scan_reverse(
    &self,
    inner: &MockTiKvClient,
    req: ScanReq,
  ) -> impl Future<Output = KvResult<PairLi>> {
    inner.scan_reverse(req)
  }

  fn store_safe_ts(&self, _end: &[u8], observed: u64) -> u64 {
    observed
  }

  fn on_flush(&self, inner: &MockTiKvClient, req: FlushReq) -> impl Future<Output = KvResult<()>> {
    inner.flush(req)
  }

  fn on_commit(
    &self,
    inner: &MockTiKvClient,
    req: CommitReq,
  ) -> impl Future<Output = KvResult<CommitResp>> {
    inner.commit(req)
  }

  fn on_rollback(
    &self,
    inner: &MockTiKvClient,
    req: RollbackReq,
  ) -> impl Future<Output = KvResult<()>> {
    inner.rollback(req)
  }

  fn on_prewrite(
    &self,
    inner: &MockTiKvClient,
    req: PrewriteReq,
  ) -> impl Future<Output = KvResult<PrewriteResp>> {
    inner.prewrite(req)
  }
}

/// Generic `KvClient` wrapper delegating unmodified operations to `MockTiKvClient`.
#[derive(Clone)]
pub struct ProxyKvClient<H: KvClientHook> {
  inner: MockTiKvClient,
  hook: H,
}

impl<H: KvClientHook> ProxyKvClient<H> {
  #[must_use]
  pub fn new(inner: MockTiKvClient, hook: H) -> Self {
    Self { inner, hook }
  }
}

impl<H: KvClientHook> Deref for ProxyKvClient<H> {
  type Target = H;

  fn deref(&self) -> &Self::Target {
    &self.hook
  }
}

impl<H: KvClientHook> KvIdentity for ProxyKvClient<H> {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl<H: KvClientHook> KvTxnRpc for ProxyKvClient<H> {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self.hook.on_prewrite(&self.inner, req).await
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    self.hook.on_commit(&self.inner, req).await
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.hook.on_rollback(&self.inner, req).await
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
    self.hook.on_flush(&self.inner, req).await
  }

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<ValueLi> {
    self.inner.buffer_get(req).await
  }
}

impl<H: KvClientHook> KvClient for ProxyKvClient<H> {
  async fn tso(&self) -> KvResult<u64> {
    self.hook.on_tso(&self.inner).await
  }

  async fn get(&self, req: GetReq) -> KvResult<ValueLi> {
    self.hook.on_get(&self.inner, req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<PairLi> {
    self.hook.on_scan(&self.inner, req).await
  }

  async fn scan_byte(&self, req: ScanReq, byte_max: usize) -> KvResult<PairLi> {
    self.hook.on_scan_byte(&self.inner, req, byte_max).await
  }

  async fn scan_lock(&self, req: ScanLockReq) -> KvResult<ScanLockResp> {
    self.inner.scan_lock(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<PairLi> {
    self.hook.on_scan_reverse(&self.inner, req).await
  }

  async fn get_store_safe_ts(
    &self,
    store_id: u64,
    start: &[u8],
    end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<u64> {
    let observed = self
      .inner
      .get_store_safe_ts(store_id, start, end, budget, now)
      .await?;
    Ok(self.hook.store_safe_ts(end, observed))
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

/// Fail the first stamp lookup after commit, then allow recovery reads.
#[derive(Clone, Default)]
pub struct NoGcFinaliseHook {
  failed: Rc<Cell<bool>>,
}

impl KvClientHook for NoGcFinaliseHook {
  async fn on_get(&self, inner: &MockTiKvClient, req: GetReq) -> KvResult<ValueLi> {
    if req.key_li.iter().any(|key| {
      key
        .windows(SYS_VALKEY_DROP_TS.len())
        .any(|win| win == SYS_VALKEY_DROP_TS)
    }) && !self.failed.replace(true)
    {
      return Err(KvError::RegionError(
        "simulated crash before gc stamp finalise",
      ));
    }
    inner.get(req).await
  }
}

/// Builds a [`ProxyKvClient`] that drops post-commit GC stamp finalisation.
#[must_use]
pub fn no_gc_finalise_client(inner: MockTiKvClient) -> ProxyKvClient<NoGcFinaliseHook> {
  ProxyKvClient::new(inner, NoGcFinaliseHook::default())
}
