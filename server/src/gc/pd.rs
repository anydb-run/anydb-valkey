//! Production PD handle wrapper for [`crate::backend::ValkeyBackend`].

use std::rc::Rc;

use anydb_kv::{
  GcBarrier, GcPd, GcSafePointAdvance, GcState, KvError, KvResult, PdClient, TxnSafePointAdvance,
};
use anydb_valkey_store::SharedGcPd;

/// Production keyspace PD handle wrapping [`SharedGcPd<PdClient>`].
///
/// Always attached in daemon deployments via `ValkeyBackend::from_parts_with_pd`
/// using the live TiKV transport's [`PdClient`]. If left unattached in a bare
/// unit fixture, every [`GcPd`] call fails closed instead of permitting unsafe
/// physical deletion.
#[derive(Clone, Default)]
pub struct ProductionGcPd(Option<SharedGcPd<PdClient>>);

impl ProductionGcPd {
  /// Wraps a live [`PdClient`] handle for keyspace-level GC coordination.
  #[inline]
  #[must_use]
  pub fn attached(pd: &Rc<PdClient>) -> Self {
    Self(Some(SharedGcPd::from_rc(pd)))
  }

  /// Creates an unattached PD placeholder that fails closed on every GC gate.
  #[inline]
  #[must_use]
  pub const fn unattached() -> Self {
    Self(None)
  }

  /// Whether a live [`PdClient`] is bound to this handle.
  #[inline]
  #[must_use]
  pub const fn is_attached(&self) -> bool {
    self.0.is_some()
  }

  fn inner(&self) -> KvResult<&SharedGcPd<PdClient>> {
    self
      .0
      .as_ref()
      .ok_or(KvError::RegionError("valkey GC PD handle is unattached"))
  }
}

impl GcPd for ProductionGcPd {
  async fn get_gc_state(&self, keyspace_id: u32) -> KvResult<GcState> {
    self.inner()?.get_gc_state(keyspace_id).await
  }

  async fn advance_txn_safe_point(
    &self,
    keyspace_id: u32,
    target: u64,
  ) -> KvResult<TxnSafePointAdvance> {
    self
      .inner()?
      .advance_txn_safe_point(keyspace_id, target)
      .await
  }

  async fn advance_gc_safe_point(
    &self,
    keyspace_id: u32,
    target: u64,
  ) -> KvResult<GcSafePointAdvance> {
    self
      .inner()?
      .advance_gc_safe_point(keyspace_id, target)
      .await
  }

  async fn set_gc_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    barrier_ts: u64,
    ttl_second: i64,
  ) -> KvResult<GcBarrier> {
    self
      .inner()?
      .set_gc_barrier(keyspace_id, barrier_id, barrier_ts, ttl_second)
      .await
  }

  async fn delete_gc_barrier(&self, keyspace_id: u32, barrier_id: &str) -> KvResult<()> {
    self
      .inner()?
      .delete_gc_barrier(keyspace_id, barrier_id)
      .await
  }
}
