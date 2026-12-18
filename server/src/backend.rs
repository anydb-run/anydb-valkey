//! Storage backend bridge, active session kill tracking and per-org Lua state.

use core::ops::Deref;
use std::rc::Rc;

use anydb_base::KeyspaceId;
pub use anydb_kv::TiKvClient;
use anydb_kv::{GcPd, KvClient};
use anydb_valkey_lua::{FunctionRegistry, ScriptStore};
use anydb_valkey_queue::{KeyWakeHandle, KeyWakeInbox};
use anydb_valkey_store::{MemPolicy, NotifyFlags, ValkeyKeyspace};

pub(crate) use crate::backend_core::{
  JsonHandle, PhysKey, QueueHandle, SearchHandle, StoreKey, ValkeyCoreBackend,
};
use crate::gc::ProductionGcPd;

/// Per-org Lua function registry and `EVAL` script cache.
#[derive(Default)]
pub(crate) struct OrgLuaState {
  pub(crate) registry: Rc<FunctionRegistry>,
  pub(crate) script_store: Rc<ScriptStore>,
  pub(crate) func_epoch: u64,
  pub(crate) func_sync_gen: u64,
  pub(crate) last_sync_ms: u64,
}

/// Per-core store configuration shared by wire commands and Lua `redis.call`.
///
/// The client and keyspace PD handle are static generics with production defaults,
/// so the wire, Lua and GC paths keep static dispatch with zero virtual calls.
pub struct ValkeyBackend<B: KvClient + 'static, P: GcPd + Clone + 'static = ProductionGcPd> {
  pub(crate) core: ValkeyCoreBackend<B>,
  gc_pd: P,
}

impl<B: KvClient + 'static, P: GcPd + Clone + 'static> Deref for ValkeyBackend<B, P> {
  type Target = ValkeyCoreBackend<B>;

  #[inline]
  fn deref(&self) -> &Self::Target {
    &self.core
  }
}

impl<B: KvClient + 'static> ValkeyBackend<B, ProductionGcPd> {
  /// Wraps one key-value client, keyspace codec and inline value bound.
  #[must_use]
  pub fn new(client: B, keyspace: ValkeyKeyspace, inline_max_byte: usize) -> Self {
    Self::new_with_pd(
      client,
      keyspace,
      inline_max_byte,
      ProductionGcPd::unattached(),
    )
  }

  /// Wraps one key-value client, keyspace id, prefix and inline value bound.
  #[must_use]
  pub fn from_parts(
    client: B,
    keyspace_id: KeyspaceId,
    prefix: &str,
    inline_max_byte: usize,
  ) -> Self {
    Self::new(
      client,
      ValkeyKeyspace::new(keyspace_id, prefix),
      inline_max_byte,
    )
  }
}

impl<B: KvClient + 'static, P: GcPd + Clone + 'static> ValkeyBackend<B, P> {
  /// Wraps one key-value client, keyspace codec, inline bound and GC PD handle.
  #[must_use]
  pub fn new_with_pd(
    client: B,
    keyspace: ValkeyKeyspace,
    inline_max_byte: usize,
    gc_pd: P,
  ) -> Self {
    Self {
      core: ValkeyCoreBackend::new(client, keyspace, inline_max_byte),
      gc_pd,
    }
  }

  /// Wraps one key-value client, keyspace id, prefix, inline bound and GC PD handle.
  #[must_use]
  pub fn from_parts_with_pd(
    client: B,
    keyspace_id: KeyspaceId,
    prefix: &str,
    inline_max_byte: usize,
    gc_pd: P,
  ) -> Self {
    Self::new_with_pd(
      client,
      ValkeyKeyspace::new(keyspace_id, prefix),
      inline_max_byte,
      gc_pd,
    )
  }

  /// Replaces the GC PD handle while keeping all other backend state.
  #[must_use]
  pub fn with_gc_pd<P2: GcPd + Clone + 'static>(self, gc_pd: P2) -> ValkeyBackend<B, P2> {
    ValkeyBackend {
      core: self.core,
      gc_pd,
    }
  }

  /// Keyspace GC PD handle shared across listeners and background GC.
  #[inline]
  #[must_use]
  pub(crate) const fn gc_pd(&self) -> &P {
    &self.gc_pd
  }

  /// Binds the key-wake inbox shared with this core's pump task.
  #[must_use]
  pub fn with_wake_inbox(mut self, inbox: Rc<KeyWakeInbox>) -> Self {
    self.core.wake_inbox = Some(inbox);
    self
  }

  /// Installs the producer handles of the other worker cores.
  #[must_use]
  pub fn with_wake_fanout(mut self, fanout: Vec<KeyWakeHandle>) -> Self {
    self.core.wake_fanout = fanout;
    self
  }

  /// Bounds the logical database space to `0..max_databases - 1`.
  #[must_use]
  pub fn with_max_databases(mut self, max_databases: u64) -> Self {
    self.core.max_databases = max_databases;
    self
  }

  /// Sets the keyspace notification flags shared with every cache store.
  #[must_use]
  pub fn with_notify_flags(self, raw: &str) -> Self {
    self
      .core
      .set_notify_flags(NotifyFlags::parse(raw).unwrap_or_default());
    self
  }

  /// Sets the per-org logical memory limit and eviction policy name.
  ///
  /// An unknown policy name is rejected by configuration validation before a
  /// backend is built and falls back to `noeviction` here.
  #[must_use]
  pub fn with_max_memory(mut self, max_memory: u64, policy: &str) -> Self {
    self.core.max_memory = max_memory;
    self.core.max_memory_policy = MemPolicy::parse(policy).unwrap_or_default();
    self
  }
}
