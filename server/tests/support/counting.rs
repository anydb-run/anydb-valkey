//! Instrumented storage client shared by batch and protocol tests.

use core::{cell::Cell, hint::spin_loop};
use std::{
  rc::Rc,
  thread,
  time::{Duration, Instant},
};

use anydb_base::{
  AdaptiveWindow, TimeoutBudget,
  cpu::{CpuClock, ThreadClock},
};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvResult,
  MutOp, Route, ScanLockReq, ScanLockResp, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockTiKvClient, PairLi, ValueLi};
use anydb_valkey_store::SYS_VALKEY_GC_QUARANTINE;

/// Shared counters of the counting key-value client.
#[derive(Default)]
pub struct Metric {
  /// Number of storage `get` calls observed.
  pub get_call: Cell<u64>,
  /// Widest key count one observed `get` call carried.
  pub max_batch: Cell<usize>,
  /// Artificial delay added to every storage `get` call.
  pub delay_ms: Cell<u64>,
  /// Artificial thread-CPU burn added to every storage `get` call.
  pub cpu_burn_ms: Cell<u64>,
  /// Number of storage `prewrite` calls observed.
  pub prewrite_call: Cell<u64>,
  /// Number of storage `commit` calls observed.
  pub commit_call: Cell<u64>,
  /// Fail the next prewrite carrying more than one `Put` mutation.
  pub fail_multi_prewrite: Cell<bool>,
  /// Number of storage scan calls observed.
  pub scan_call: Cell<u64>,
  /// Number of GC queue scans, excluding foreground reads.
  pub gc_scan_call: Cell<u64>,
  /// Number of byte-capped GC scans observed.
  pub scan_byte_call: Cell<u64>,
  /// Total rows returned by GC scans.
  pub scan_row_total: Cell<usize>,
  /// Largest page limit requested by a GC scan.
  pub max_scan_limit: Cell<u32>,
  /// Largest byte cap passed to a GC scan.
  pub max_scan_byte_cap: Cell<usize>,
  /// Total key and value bytes returned by GC scans.
  pub scan_byte_total: Cell<usize>,
  /// Largest key and value byte width of one GC scan row.
  pub max_scan_row_byte: Cell<usize>,
  /// Fail the next prewrite carrying a quarantine row.
  pub fail_quarantine_prewrite: Cell<bool>,
  /// Fail every GC queue page scan.
  pub fail_gc_queue_scan: Cell<bool>,
  /// Fail every quarantine retention scan.
  pub fail_gc_quarantine_scan: Cell<bool>,
}

impl Metric {
  /// Clears the storage request counters before one measured phase.
  pub fn reset(&self) {
    self.get_call.set(0);
    self.max_batch.set(0);
    self.delay_ms.set(0);
    self.cpu_burn_ms.set(0);
    self.prewrite_call.set(0);
    self.commit_call.set(0);
    self.fail_multi_prewrite.set(false);
    self.scan_call.set(0);
    self.gc_scan_call.set(0);
    self.scan_byte_call.set(0);
    self.scan_row_total.set(0);
    self.max_scan_limit.set(0);
    self.max_scan_byte_cap.set(0);
    self.scan_byte_total.set(0);
    self.max_scan_row_byte.set(0);
    self.fail_quarantine_prewrite.set(false);
    self.fail_gc_queue_scan.set(false);
    self.fail_gc_quarantine_scan.set(false);
  }
}

/// Key-value client that forwards every call and records batch read width.
#[derive(Clone)]
pub struct CountingClient {
  inner: MockTiKvClient,
  metric: Rc<Metric>,
}

impl CountingClient {
  /// Wraps one simulator client with shared measurement counters.
  pub fn new(inner: MockTiKvClient, metric: Rc<Metric>) -> Self {
    Self { inner, metric }
  }

  fn record_get(&self, key_cnt: usize) {
    self
      .metric
      .get_call
      .set(self.metric.get_call.get().saturating_add(1));
    if key_cnt > self.metric.max_batch.get() {
      self.metric.max_batch.set(key_cnt);
    }
    let delay = self.metric.delay_ms.get();
    if delay != 0 {
      thread::sleep(Duration::from_millis(delay));
    }
    let burn_ms = self.metric.cpu_burn_ms.get();
    if burn_ms != 0 {
      let target_ns = burn_ms.saturating_mul(1_000_000);
      if let Ok(start_ns) = ThreadClock::thread_ns() {
        while ThreadClock::thread_ns()
          .is_ok_and(|now_ns| now_ns.saturating_sub(start_ns) < target_ns)
        {
          spin_loop();
        }
      }
    }
  }

  fn record_scan(&self, limit: u32, row_li: &PairLi, byte_cap: usize, is_gc: bool) {
    self
      .metric
      .scan_call
      .set(self.metric.scan_call.get().saturating_add(1));
    // Page limits and byte budgets are specific to the GC queue.
    if !is_gc {
      return;
    }
    self
      .metric
      .gc_scan_call
      .set(self.metric.gc_scan_call.get().saturating_add(1));
    if byte_cap > 0 {
      self
        .metric
        .scan_byte_call
        .set(self.metric.scan_byte_call.get().saturating_add(1));
      if byte_cap > self.metric.max_scan_byte_cap.get() {
        self.metric.max_scan_byte_cap.set(byte_cap);
      }
    }
    if limit > self.metric.max_scan_limit.get() {
      self.metric.max_scan_limit.set(limit);
    }
    let prefix_len = self.inner.keyspace().prefix().len();
    let mut bytes = self.metric.scan_byte_total.get();
    let mut largest = self.metric.max_scan_row_byte.get();
    for (key, value) in row_li {
      let len = key
        .len()
        .saturating_add(prefix_len)
        .saturating_add(value.len());
      bytes = bytes.saturating_add(len);
      largest = largest.max(len);
    }
    self.metric.scan_row_total.set(
      self
        .metric
        .scan_row_total
        .get()
        .saturating_add(row_li.len()),
    );
    self.metric.scan_byte_total.set(bytes);
    self.metric.max_scan_row_byte.set(largest);
  }
}

impl KvIdentity for CountingClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for CountingClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self
      .metric
      .prewrite_call
      .set(self.metric.prewrite_call.get().saturating_add(1));
    if self.metric.fail_multi_prewrite.get()
      && req
        .mutation_li
        .iter()
        .filter(|entry| entry.op == MutOp::Put)
        .count()
        >= 2
    {
      self.metric.fail_multi_prewrite.set(false);
      return Err(KvError::Conflict);
    }
    if self.metric.fail_quarantine_prewrite.get()
      && req
        .mutation_li
        .iter()
        .any(|entry| entry.key.starts_with(SYS_VALKEY_GC_QUARANTINE))
    {
      self.metric.fail_quarantine_prewrite.set(false);
      return Err(KvError::Conflict);
    }
    self.inner.prewrite(req).await
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    self
      .metric
      .commit_call
      .set(self.metric.commit_call.get().saturating_add(1));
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

impl KvClient for CountingClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<ValueLi> {
    self.record_get(req.key_li.len());
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<PairLi> {
    let limit = req.limit;
    let is_gc = req
      .request_source
      .as_str()
      .starts_with("internal_valkey_gc");
    let row_li = self.inner.scan(req).await?;
    self.record_scan(limit, &row_li, 0, is_gc);
    Ok(row_li)
  }

  async fn scan_byte(&self, req: ScanReq, byte_max: usize) -> KvResult<PairLi> {
    let source = req.request_source.as_str();
    if source == "internal_valkey_gc_queue" && self.metric.fail_gc_queue_scan.get() {
      return Err(KvError::RegionError("injected gc queue scan failure"));
    }
    if source == "internal_valkey_gc_quarantine" && self.metric.fail_gc_quarantine_scan.get() {
      return Err(KvError::RegionError("injected gc quarantine scan failure"));
    }
    let limit = req.limit;
    let is_gc = source.starts_with("internal_valkey_gc");
    let row_li = self.inner.scan_byte(req, byte_max).await?;
    self.record_scan(limit, &row_li, byte_max, is_gc);
    Ok(row_li)
  }

  async fn scan_lock(&self, req: ScanLockReq) -> KvResult<ScanLockResp> {
    self.inner.scan_lock(req).await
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
