//! Lua function registry synchronization and epoch-CAS mutations.

use core::result::Result as CoreResult;
use std::{rc::Rc, time::Instant};

use anydb_base::{Error as BaseError, OrgId, TimeoutBudget, cas_backoff_wait, cpu, now_ms};
use anydb_kv::{GcPd, KvClient, MutationEntry};
use anydb_valkey_lua::{CompiledLibrary, Error as LuaError, FunctionRegistry, LuaVm};
use hio::{Either, select, sync::AbortToken, r#trait::RemoteWake};
use ihash::{HashSet, HashSetExt};

use super::server_err_to_lua;
use crate::{
  error::{Error, Result},
  function_restore::{FunctionRestoreMode, decode_function_restore},
  lua_reply::FunctionLoadHost,
  meta_codec::{func_entry_key, func_entry_name, func_epoch_key, func_range},
  meta_kv::{CasOutcome, EpochScan, within_cooldown},
  server::ValkeyServer,
};

/// Minimum interval between cold-start function-registry probes.
///
/// A zero window keeps every `FCALL` observing a peer `FUNCTION DELETE` before
/// its CDC event arrives; the local registry is still reset eagerly by CDC.
const FUNC_SYNC_COOLDOWN_MS: u64 = 0;
/// Bounded retries for concurrent `StaleEpoch` races in `FUNCTION LOAD`/`RESTORE`/`DELETE`.
const FUNC_CAS_STALE_RETRY: u32 = 64;

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Synchronizes `org_id`'s local [`FunctionRegistry`] from KV if its epoch changed.
  ///
  /// # Errors
  ///
  /// Returns storage, decoding, abort, or Lua compilation failures without mutating local state.
  pub(crate) async fn sync_func_if_stale(
    &self,
    org_id: OrgId,
    budget: TimeoutBudget,
    abort: &AbortToken,
    force: bool,
  ) -> Result<bool> {
    loop {
      if abort.is_aborted() {
        return Err(Error::Base(BaseError::Canceled));
      }
      cpu::checkpoint()?;
      budget.check(Instant::now())?;
      let before_gen = self
        .lua
        .borrow()
        .get(&org_id)
        .map_or(0, |state| state.func_sync_gen);
      if let Some(_lead) = self.func_sync_flight.enter(org_id) {
        return self
          .sync_func_if_stale_lead(org_id, budget, abort, force)
          .await;
      }
      match select(abort.aborted(), self.func_sync_flight.wait(&org_id)).await {
        Either::Left(()) => return Err(Error::Base(BaseError::Canceled)),
        Either::Right(()) => {
          let after_gen = self
            .lua
            .borrow()
            .get(&org_id)
            .map_or(0, |state| state.func_sync_gen);
          if after_gen != before_gen {
            return Ok(false);
          }
        }
      }
    }
  }

  async fn sync_func_if_stale_lead(
    &self,
    org_id: OrgId,
    budget: TimeoutBudget,
    abort: &AbortToken,
    force: bool,
  ) -> Result<bool> {
    if abort.is_aborted() {
      return Err(Error::Base(BaseError::Canceled));
    }
    let start_resync_gen = self.acl_sync.borrow().resync_gen;
    let backend = &self.backend;
    let now = now_ms();
    let (local_epoch, last_sync_ms) = self
      .lua
      .borrow()
      .get(&org_id)
      .map_or((0, 0), |state| (state.func_epoch, state.last_sync_ms));
    // A CDC invalidation clears the local epoch, so the cooldown only suppresses
    // repeated cold-start probes; a peer change still reaches the registry even
    // inside the window because the next force sync observes the new epoch.
    if !force && within_cooldown(last_sync_ms, FUNC_SYNC_COOLDOWN_MS, now) {
      return Ok(false);
    }
    let (begin, end) = func_range(org_id);
    let epoch_key = func_epoch_key(org_id);
    let Some((remote_epoch, raw_li)) = backend
      .sync_org_raw_li(
        EpochScan {
          epoch_key: epoch_key.clone(),
          begin,
          end,
        },
        local_epoch,
      )
      .await?
    else {
      if self.acl_sync.borrow().resync_gen == start_resync_gen {
        let mut map = self.lua.borrow_mut();
        let state = map.entry(org_id).or_default();
        state.last_sync_ms = now;
        state.func_sync_gen = state.func_sync_gen.wrapping_add(1);
      }
      return Ok(false);
    };
    let existing = self.registry_rc(org_id);
    let mut fresh = FunctionRegistry::new();
    let mut vm = LuaVm::with_shared_env(&self.lua_env, FunctionLoadHost);
    vm.set_timeout(budget);
    let mut seen_lib = HashSet::with_capacity(raw_li.len());
    for (raw_key, code) in raw_li {
      cpu::checkpoint()?;
      if abort.is_aborted() {
        return Err(Error::Base(BaseError::Canceled));
      }
      if raw_key == epoch_key {
        continue;
      }
      let lib_name = func_entry_name(org_id, &raw_key)?.to_vec();
      if !seen_lib.insert(lib_name.clone()) {
        return Err(Error::Protocol("duplicate lua library entry in KV"));
      }
      let reused = fresh
        .reuse_lib(&existing, &lib_name, &code)
        .map_err(|err| match err {
          LuaError::Base(base) => Error::Base(base),
          _ => Error::Protocol("corrupt lua library entry in KV"),
        })?;
      if !reused {
        let compiled = vm
          .compile_function(&code, abort)
          .await
          .map_err(|err| match err {
            LuaError::Base(base) => Error::Base(base),
            _ => Error::Protocol("corrupt lua library entry in KV"),
          })?;
        if compiled.name() != lib_name.as_slice() {
          return Err(Error::Protocol("mismatched lua library name in KV"));
        }
        fresh
          .install_compiled(compiled, false)
          .map_err(|err| match err {
            LuaError::Base(base) => Error::Base(base),
            _ => Error::Protocol("corrupt lua library entry in KV"),
          })?;
      }
    }
    let mut map = self.lua.borrow_mut();
    let state = map.entry(org_id).or_default();
    state.last_sync_ms = now;
    // A delayed scan may pair an older snapshot with a registry that already
    // holds a newer commit, so only a strictly newer epoch may replace it.
    if remote_epoch <= state.func_epoch {
      return Ok(false);
    }
    state.registry = Rc::new(fresh);
    state.func_epoch = remote_epoch;
    if self.acl_sync.borrow().resync_gen == start_resync_gen {
      state.func_sync_gen = state.func_sync_gen.wrapping_add(1);
    }
    Ok(true)
  }

  /// Atomically validates, persists to KV under epoch CAS, and installs one Lua library.
  pub(crate) async fn apply_function_load(
    &self,
    org_id: OrgId,
    code: &[u8],
    replace: bool,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> CoreResult<Vec<u8>, LuaError> {
    cpu::checkpoint()?;
    let mut vm = LuaVm::with_shared_env(&self.lua_env, FunctionLoadHost);
    vm.set_timeout(budget);
    let compiled = vm.compile_function(code, abort).await?;
    let lib_name = compiled.name().to_vec();
    let item_key = func_entry_key(org_id, &lib_name);
    let mutation_li = [MutationEntry::put(&item_key, code)];
    let backend = &self.backend;
    for attempt in 0..FUNC_CAS_STALE_RETRY {
      cpu::checkpoint()?;
      budget
        .check(Instant::now())
        .map_err(|err| server_err_to_lua(Error::Base(err)))?;
      if let Err(err) = self.sync_func_if_stale(org_id, budget, abort, true).await {
        return Err(server_err_to_lua(err));
      }
      let local_epoch = self
        .lua
        .borrow()
        .get(&org_id)
        .map_or(0, |state| state.func_epoch);
      let mut candidate = (*self.registry_rc(org_id)).clone();
      candidate.install_compiled(compiled.clone(), replace)?;
      match backend
        .cas_mutate_epoch(&func_epoch_key(org_id), Some(local_epoch), &mutation_li)
        .await
      {
        Ok(CasOutcome::Committed { next_epoch, .. }) => {
          self.finish_func_cas(org_id, next_epoch, candidate).await?;
          return Ok(lib_name);
        }
        Ok(CasOutcome::StaleEpoch) => {
          if let Err(err) = cas_backoff_wait(attempt, budget).await {
            return Err(server_err_to_lua(Error::Base(err)));
          }
        }
        Err(err) => return Err(server_err_to_lua(err)),
      }
    }
    Err(LuaError::Runtime("metadata CAS retry exhausted"))
  }

  /// Atomically deletes one Lua library in KV under epoch CAS before updating local state.
  pub(crate) async fn apply_function_delete(
    &self,
    org_id: OrgId,
    lib_name: &[u8],
    abort: &AbortToken,
  ) -> CoreResult<(), LuaError> {
    let backend = &self.backend;
    for attempt in 0..FUNC_CAS_STALE_RETRY {
      cpu::checkpoint()?;
      if let Err(err) = self
        .sync_func_if_stale(org_id, TimeoutBudget::empty(), abort, true)
        .await
      {
        return Err(server_err_to_lua(err));
      }
      let local_epoch = self
        .lua
        .borrow()
        .get(&org_id)
        .map_or(0, |state| state.func_epoch);
      let mut candidate = (*self.registry_rc(org_id)).clone();
      candidate.delete(lib_name)?;
      let item_key = func_entry_key(org_id, lib_name);
      let mutation_li = [MutationEntry::delete(&item_key)];
      match backend
        .cas_mutate_epoch(&func_epoch_key(org_id), Some(local_epoch), &mutation_li)
        .await
      {
        Ok(CasOutcome::Committed { next_epoch, .. }) => {
          return self.finish_func_cas(org_id, next_epoch, candidate).await;
        }
        Ok(CasOutcome::StaleEpoch) => {
          if let Err(err) = cas_backoff_wait(attempt, TimeoutBudget::empty()).await {
            return Err(server_err_to_lua(Error::Base(err)));
          }
        }
        Err(err) => return Err(server_err_to_lua(err)),
      }
    }
    Err(LuaError::Runtime("metadata CAS retry exhausted"))
  }

  /// Installs the candidate registry of one committed function CAS.
  ///
  /// The CAS was issued with the exact local epoch it read, so a `Committed`
  /// outcome is always installable here and no reload branch is reachable.
  async fn finish_func_cas(
    &self,
    org_id: OrgId,
    next_epoch: u64,
    candidate: FunctionRegistry,
  ) -> CoreResult<(), LuaError> {
    let mut map = self.lua.borrow_mut();
    let state = map.entry(org_id).or_default();
    state.last_sync_ms = now_ms();
    // The CAS already advanced the persisted epoch; a delayed CDC invalidation
    // may have zeroed the local one, so the install must win. An epoch that is
    // not strictly newer than the local one is a stale observation and keeps
    // the current registry.
    if next_epoch > state.func_epoch {
      state.registry = Rc::new(candidate);
      state.func_epoch = next_epoch;
    }
    Ok(())
  }

  /// Atomically flushes all Lua libraries for `org_id` in KV before clearing memory.
  pub(crate) async fn apply_function_flush(&self, org_id: OrgId) -> Result<()> {
    let backend = &self.backend;
    let (begin, end) = func_range(org_id);
    let next_epoch = backend
      .cas_clear_entry_li(&func_epoch_key(org_id), &begin, &end)
      .await?;
    let now = now_ms();
    let mut map = self.lua.borrow_mut();
    let state = map.entry(org_id).or_default();
    state.last_sync_ms = now;
    // A flush that committed under a newer epoch is the only one allowed to
    // replace the local registry, so a stale observation cannot clear a load
    // that a peer committed afterwards.
    if next_epoch > state.func_epoch {
      state.registry = Rc::new(FunctionRegistry::new());
      state.func_epoch = next_epoch;
    }
    Ok(())
  }

  /// Restores one serialized function snapshot under an epoch CAS.
  ///
  /// The serialized payload is a sequence of `(u32 big-endian length, source)`
  /// records, matching the library bodies persisted in `SYS_VALKEY_FUNC`.
  /// `FLUSH` replaces the whole registry, `REPLACE` overwrites matching
  /// libraries and `APPEND` requires every library to be new. All new rows and
  /// deletions commit in one CAS transaction, so a peer never observes a
  /// partially restored registry.
  ///
  /// # Errors
  ///
  /// Returns a malformed payload, Lua compilation failure or storage error
  /// without mutating the local registry.
  pub(crate) async fn apply_function_restore(
    &self,
    org_id: OrgId,
    serialized: &[u8],
    mode: FunctionRestoreMode,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> CoreResult<(), LuaError> {
    let src_li = decode_function_restore(serialized)?;
    let mut vm = LuaVm::with_shared_env(&self.lua_env, FunctionLoadHost);
    vm.set_timeout(budget);
    let mut compiled_li: Vec<(CompiledLibrary, &[u8])> = Vec::with_capacity(src_li.len());
    for src in &src_li {
      cpu::checkpoint()?;
      let compiled = vm.compile_function(src, abort).await?;
      compiled_li.push((compiled, src));
    }
    let backend = &self.backend;
    for attempt in 0..FUNC_CAS_STALE_RETRY {
      cpu::checkpoint()?;
      budget
        .check(Instant::now())
        .map_err(|err| server_err_to_lua(Error::Base(err)))?;
      if let Err(err) = self.sync_func_if_stale(org_id, budget, abort, true).await {
        return Err(server_err_to_lua(err));
      }
      let local_epoch = self
        .lua
        .borrow()
        .get(&org_id)
        .map_or(0, |state| state.func_epoch);
      let existing = self.registry_rc(org_id);
      let mut mutation_li = Vec::new();
      let (mut candidate, replace) = match mode {
        FunctionRestoreMode::Flush => {
          // `lib_name_li` also covers a library that registers no function, so
          // `FUNCTION RESTORE ... FLUSH` never leaves a stale row behind.
          for name in existing.lib_name_li() {
            mutation_li.push(MutationEntry::delete(&func_entry_key(org_id, name)));
          }
          (FunctionRegistry::new(), false)
        }
        FunctionRestoreMode::Append => ((*existing).clone(), false),
        FunctionRestoreMode::Replace => ((*existing).clone(), true),
      };
      for (compiled, src) in &compiled_li {
        cpu::checkpoint()?;
        candidate.install_compiled(compiled.clone(), replace)?;
        mutation_li.push(MutationEntry::put(
          &func_entry_key(org_id, compiled.name()),
          src,
        ));
      }
      match backend
        .cas_mutate_epoch(&func_epoch_key(org_id), Some(local_epoch), &mutation_li)
        .await
      {
        Ok(CasOutcome::Committed { next_epoch, .. }) => {
          self.finish_func_cas(org_id, next_epoch, candidate).await?;
          return Ok(());
        }
        Ok(CasOutcome::StaleEpoch) => {
          if let Err(err) = cas_backoff_wait(attempt, budget).await {
            return Err(server_err_to_lua(Error::Base(err)));
          }
        }
        Err(err) => return Err(server_err_to_lua(err)),
      }
    }
    Err(LuaError::Runtime("metadata CAS retry exhausted"))
  }
}
