//! Cross-database container moves.

use core::{
  cell::{Cell, RefCell},
  marker::PhantomData,
  result::Result as CoreResult,
};

use anydb_base::DatabaseId;
use anydb_kv::{KvClient, MutationEntry, TiKvTxn};

use crate::{
  DbFence, Error, NoHook, Result, TxnHook, ValkeyStore, ValkeyType, container_copy::live_dst_meta,
  container_stream::RowRemap, encode_meta, key::meta_key, store::View,
  store_mutation::CommitResolution,
};

/// Attempts of one external move before a concurrent source change is reported.
///
/// A move copies the source rows in separate page transactions before it
/// publishes the metadata, so a writer that changed the source in between
/// restarts the whole move instead of silently losing that update.
const MOVE_RETRY: u32 = 4;

/// Hooks and replacement policy of one cross-database move.
pub struct MoveCfg<'a, Hs, Hd> {
  /// Whether a live destination container may be replaced.
  pub replace: bool,
  /// Hook bound to the source database.
  pub src_hook: &'a Hs,
  /// Hook bound to the destination database.
  pub dst_hook: &'a Hd,
}

/// Result of one move attempt.
enum MoveOutcome {
  /// The move finished with the reported boolean.
  Done(bool),
  /// The source changed between the copy and the metadata commit.
  SourceChanged,
}

/// Source and destination hooks of one cross-database move.
///
/// Ownership of every affected key is recorded explicitly by the move as it
/// stages the mutation, so a source key whose bytes happen to equal the
/// destination name is never misrouted to the destination hook, and a source
/// and destination that share one name still reach both sides.
struct MoveHook<'a, Hs, Hd, E> {
  /// Hook bound to the source database.
  src_hook: &'a Hs,
  /// Hook bound to the destination database.
  dst_hook: &'a Hd,
  /// Keys owned by the source side of the move.
  src_key_li: RefCell<Vec<Vec<u8>>>,
  /// Keys owned by the destination side of the move.
  dst_key_li: RefCell<Vec<Vec<u8>>>,
  /// Number of leading flush names produced by the source hook.
  src_name_cnt: Cell<usize>,
  /// Index names a failed post-commit flush left pending.
  pending_flush_li: RefCell<Vec<Box<str>>>,
  /// Combined error type of both hooks.
  error: PhantomData<E>,
}

impl<Hs, Hd, E> MoveHook<'_, Hs, Hd, E> {
  /// Records one key owned by the source database.
  fn touch_src(&self, key: &[u8]) {
    push_unique(&mut self.src_key_li.borrow_mut(), key);
  }

  /// Records one key owned by the destination database.
  fn touch_dst(&self, key: &[u8]) {
    push_unique(&mut self.dst_key_li.borrow_mut(), key);
  }

  /// Appends pending flush names without duplicating an already listed index.
  fn push_pending(&self, name_li: Vec<Box<str>>) {
    let mut pending = self.pending_flush_li.borrow_mut();
    for name in name_li {
      if !pending.contains(&name) {
        pending.push(name);
      }
    }
  }
}

/// Appends `key` unless the list already holds it.
fn push_unique(key_li: &mut Vec<Vec<u8>>, key: &[u8]) {
  if !key_li.iter().any(|held| held == key) {
    key_li.push(key.to_vec());
  }
}

impl<B, Hs, Hd, E> TxnHook<B> for MoveHook<'_, Hs, Hd, E>
where
  B: KvClient + 'static,
  Hs: TxnHook<B>,
  Hd: TxnHook<B>,
  E: From<Hs::Error> + From<Hd::Error>,
{
  type Error = E;

  async fn attach<'a>(
    &'a self,
    txn: &'a mut TiKvTxn<B>,
    _key_li: &'a [&'a [u8]],
  ) -> CoreResult<Vec<Box<str>>, E> {
    // The move already routed every key to its owning side, so the hook never
    // has to infer the database from the key bytes.
    let src_owned = self.src_key_li.borrow().clone();
    let dst_owned = self.dst_key_li.borrow().clone();
    let src_ref_li: Vec<&[u8]> = src_owned.iter().map(Vec::as_slice).collect();
    let dst_ref_li: Vec<&[u8]> = dst_owned.iter().map(Vec::as_slice).collect();
    let mut out = if src_ref_li.is_empty() {
      Vec::new()
    } else {
      self
        .src_hook
        .attach(txn, &src_ref_li)
        .await
        .map_err(E::from)?
    };
    self.src_name_cnt.set(out.len());
    if !dst_ref_li.is_empty() {
      out.extend(
        self
          .dst_hook
          .attach(txn, &dst_ref_li)
          .await
          .map_err(E::from)?,
      );
    }
    Ok(out)
  }

  async fn after_commit<'a>(&'a self, name_li: &'a [Box<str>]) -> CoreResult<(), E> {
    // Each round starts with a fresh pending list so a successful retry cannot
    // report names left by an earlier failed round.
    self.pending_flush_li.borrow_mut().clear();
    // Each database index engine only knows the index names it created, so a
    // combined list would make the source or destination lookup fail with
    // `NoSuchIndex` as soon as the two sides name their indexes differently.
    let split = self.src_name_cnt.get().min(name_li.len());
    let (src_li, dst_li) = name_li.split_at(split);
    let mut first_err = None;
    if !src_li.is_empty()
      && let Err(err) = self.src_hook.after_commit(src_li).await
    {
      self.push_pending(self.src_hook.pending_name_li(&err));
      first_err = Some(E::from(err));
    }
    if !dst_li.is_empty()
      && let Err(err) = self.dst_hook.after_commit(dst_li).await
    {
      self.push_pending(self.dst_hook.pending_name_li(&err));
      if first_err.is_none() {
        first_err = Some(E::from(err));
      }
    }
    match first_err {
      Some(err) => Err(err),
      None => Ok(()),
    }
  }

  fn pending_name_li(&self, _err: &E) -> Vec<Box<str>> {
    self.pending_flush_li.borrow().clone()
  }
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `MOVE key db`: moves one container into another logical database.
  pub async fn move_to_db(
    &self,
    src: &[u8],
    dst_db: DatabaseId,
    dst: &[u8],
    replace: bool,
  ) -> Result<bool> {
    self
      .move_to_db_with_hook(
        src,
        dst_db,
        dst,
        MoveCfg {
          replace,
          src_hook: &NoHook,
          dst_hook: &NoHook,
        },
      )
      .await
  }

  /// `MOVE key db [REPLACE]` with the source and destination index hooks.
  ///
  /// An inline container moves in one optimistic transaction. A container
  /// with external rows relocates those rows page by page first, then
  /// revalidates the exact source metadata and publishes the destination and
  /// source metadata atomically. A concurrent source change aborts the
  /// publication and restarts the move, so the writer's update is never lost.
  /// A replaced destination is queued for GC; the source rows are owned by the
  /// destination afterwards and are never reclaimed.
  pub async fn move_to_db_with_hook<Hs, Hd, E>(
    &self,
    src: &[u8],
    dst_db: DatabaseId,
    dst: &[u8],
    cfg: MoveCfg<'_, Hs, Hd>,
  ) -> CoreResult<bool, E>
  where
    Hs: TxnHook<B>,
    Hd: TxnHook<B>,
    Hs::Error: From<Error>,
    Hd::Error: From<Error>,
    E: From<Error> + From<Hs::Error> + From<Hd::Error> + Into<Error>,
  {
    if dst_db == self.db_id {
      return Err(Error::SameObject.into());
    }
    let mut attempt = 0;
    loop {
      match self
        .move_attempt::<Hs, Hd, E>(src, dst_db, dst, &cfg)
        .await?
      {
        MoveOutcome::Done(done) => return Ok(done),
        MoveOutcome::SourceChanged if attempt + 1 < MOVE_RETRY => {
          attempt += 1;
        }
        MoveOutcome::SourceChanged => return Err(Error::VersionReuse.into()),
      }
    }
  }

  /// Runs one bounded move attempt over the source and destination state.
  async fn move_attempt<Hs, Hd, E>(
    &self,
    src: &[u8],
    dst_db: DatabaseId,
    dst: &[u8],
    cfg: &MoveCfg<'_, Hs, Hd>,
  ) -> CoreResult<MoveOutcome, E>
  where
    Hs: TxnHook<B>,
    Hd: TxnHook<B>,
    Hs::Error: From<Error>,
    Hd::Error: From<Error>,
    E: From<Error> + From<Hs::Error> + From<Hd::Error> + Into<Error>,
  {
    let replace = cfg.replace;
    let src_hook = cfg.src_hook;
    let dst_hook = cfg.dst_hook;
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    // Reading the map row through the same transaction makes the move conflict
    // with a concurrent `SWAPDB`/`FLUSHDB` instead of writing the old range.
    let dst_entry = self.db_entry_in_view(&view, dst_db.get()).await?;
    let dst_fence = DbFence {
      logical_db_id: dst_db.get(),
      entry: dst_entry,
    };
    let src_fence = self.bound_fence();
    let dst_phys = dst_entry.phys;
    let (mut src_li, expired_src) = self.load_meta_view(&view, &[src.to_vec()]).await?;
    let mut mutation_li = Vec::new();
    let mut expired_key_li = Vec::with_capacity(expired_src.len());
    for (key, meta) in &expired_src {
      self
        .push_stream_gc_of(&view, self.phys_db.get(), meta, &mut mutation_li)
        .await?;
      self.push_drop(key, meta, &mut mutation_li).await?;
      expired_key_li.push(key.as_slice());
    }
    let Some(src_meta) = src_li.pop().flatten() else {
      self
        .finish_txn_fenced_with_hook(&[src_fence], txn, mutation_li, &expired_key_li, src_hook)
        .await?;
      return Ok(MoveOutcome::Done(false));
    };
    let dst_meta_key = meta_key(self.org_id, dst_phys, dst);
    self
      .keyspace
      .guard_user_key(self.org_id, dst_phys, &dst_meta_key)?;
    let raw = self
      .view_get_raw(&view, vec![dst_meta_key.clone()])
      .await?
      .pop()
      .flatten();
    let now = self.now_ms(&view);
    let (dst_live, dst_expired) = live_dst_meta(raw, now)?;
    if dst_live.is_some() && !replace {
      self
        .finish_txn_fenced_with_hook(&[src_fence], txn, mutation_li, &expired_key_li, src_hook)
        .await?;
      return Ok(MoveOutcome::Done(false));
    }
    // A moved container takes a fresh version: reusing the source version could
    // overwrite a newer target container and makes the version number regress.
    let old_meta = match (dst_live.as_ref(), dst_expired.as_ref()) {
      (Some(dst), Some(expired)) => Some(if dst.version >= expired.version {
        dst
      } else {
        expired
      }),
      (Some(dst), None) => Some(dst),
      (None, Some(expired)) => Some(expired),
      (None, None) => None,
    };
    let version_anchor = match old_meta {
      Some(dst) if dst.version >= src_meta.version => dst,
      _ => &src_meta,
    };
    let version = self.next_version(&txn, Some(version_anchor)).await?;
    let source_meta_key = meta_key(self.org_id, self.phys_db.get(), src);
    let mut moved = src_meta.clone();
    moved.version = version;
    let move_hook = MoveHook {
      src_hook,
      dst_hook,
      src_key_li: RefCell::new(Vec::new()),
      dst_key_li: RefCell::new(Vec::new()),
      src_name_cnt: Cell::new(0),
      pending_flush_li: RefCell::new(Vec::new()),
      error: PhantomData::<E>,
    };
    if src_meta.owns_external_rows() {
      // Pre-commit the relocated rows page by page so a large container never
      // builds one unbounded write set, then publish the metadata atomically.
      let src_slots_before = self.sharded_counter_snapshot(&view, &src_meta).await?;
      let stream_plan = if src_meta.kind == ValkeyType::Stream {
        Some(
          self
            .stream_version_plan(&view, self.phys_db.get(), src_meta.version)
            .await?,
        )
      } else {
        None
      };
      let remap = stream_plan
        .as_ref()
        .map_or(RowRemap::Plain, RowRemap::StreamMain);
      let copy_result = match self
        .copy_version_row_li(&view, src_meta.version, dst_fence, version, remap)
        .await
      {
        Ok(()) => match &stream_plan {
          Some(plan) => self.copy_stream_versions(&view, dst_fence, plan).await,
          None => Ok(()),
        },
        Err(err) => Err(err),
      };
      if let Err(err) = copy_result {
        self
          .reclaim_relocated(dst_phys, version, stream_plan.as_ref())
          .await?;
        return Err(err.into());
      }
      self.finish_txn(txn, Vec::new()).await?;
      let commit_txn = self.begin_txn().await?;
      let commit_view = View::Txn(&commit_txn);
      let mut mutation_li = Vec::new();
      // The publication write-occupies the source metadata row before it
      // revalidates anything: every concurrent writer that pins the row (the
      // external `HSET`/`ZADD` family stages the same lock through
      // `share_meta`, and a pure value overwrite commits an unchanged row
      // through `counter_apply`) conflicts with this attempt and backs off,
      // and any change committed after this attempt started conflicts with the
      // staged mutations below instead of being silently overwritten by the
      // copy that was taken before it.
      mutation_li.push(MutationEntry::lock(&source_meta_key));
      let (mut check_src_li, check_expired) =
        self.load_meta_view(&commit_view, &[src.to_vec()]).await?;
      let mut hook_key_li = Vec::with_capacity(check_expired.len() + 1);
      for (key, meta) in &check_expired {
        self
          .push_stream_gc_of(&commit_view, self.phys_db.get(), meta, &mut mutation_li)
          .await?;
        self.push_drop(key, meta, &mut mutation_li).await?;
        hook_key_li.push(key.as_slice());
        // An expired source key belongs to the source index engine even when
        // its bytes coincide with the destination name.
        move_hook.touch_src(key);
      }
      let check_src = check_src_li.pop().flatten();
      let raw = self
        .view_get_raw(&commit_view, vec![dst_meta_key.clone()])
        .await?
        .pop()
        .flatten();
      let now = self.now_ms(&commit_view);
      let (check_dst, check_expired_dst) = live_dst_meta(raw, now)?;
      if let Some(meta) = &check_expired_dst {
        self
          .push_stream_gc_of(&commit_view, dst_phys, meta, &mut mutation_li)
          .await?;
        self
          .push_drop_db(dst_phys, dst, meta, &mut mutation_li)
          .await?;
        // The expired destination row is dropped before the publication, so
        // the destination index engine has to remove it in the same commit.
        move_hook.touch_dst(dst);
      }
      // The copied rows belong to the exact source metadata read above; any
      // change to its version, length, TTL, sharded counter slots or inline
      // header turns the move into a stale snapshot instead of silently
      // dropping the update.
      let mut source_changed = check_src.as_ref() != Some(&src_meta);
      if !source_changed && src_slots_before.is_some() {
        let src_slots_after = self
          .sharded_counter_snapshot(&commit_view, &src_meta)
          .await?;
        source_changed = src_slots_after != src_slots_before;
      }
      if check_dst.is_some() && !replace {
        self
          .reclaim_relocated(dst_phys, version, stream_plan.as_ref())
          .await?;
        self
          .finish_txn_fenced_with_hook(
            &[src_fence, dst_fence],
            commit_txn,
            mutation_li,
            &hook_key_li,
            &move_hook,
          )
          .await?;
        return Ok(MoveOutcome::Done(false));
      }
      if source_changed {
        self
          .reclaim_relocated(dst_phys, version, stream_plan.as_ref())
          .await?;
        self
          .finish_txn_fenced_with_hook(
            &[src_fence, dst_fence],
            commit_txn,
            mutation_li,
            &hook_key_li,
            &move_hook,
          )
          .await?;
        return Ok(MoveOutcome::SourceChanged);
      }
      if check_dst
        .as_ref()
        .is_some_and(|meta| version <= meta.version)
      {
        self
          .reclaim_relocated(dst_phys, version, stream_plan.as_ref())
          .await?;
        self
          .finish_txn_fenced_with_hook(
            &[src_fence, dst_fence],
            commit_txn,
            mutation_li,
            &hook_key_li,
            &move_hook,
          )
          .await?;
        return Err(Error::VersionReuse.into());
      }
      if let Some(meta) = &check_dst {
        self
          .push_stream_gc_of(&commit_view, dst_phys, meta, &mut mutation_li)
          .await?;
        self
          .push_drop_db(dst_phys, dst, meta, &mut mutation_li)
          .await?;
      }
      if !hook_key_li.contains(&src) {
        hook_key_li.push(src);
      }
      if !hook_key_li.contains(&dst) {
        hook_key_li.push(dst);
      }
      // The publication removes the source row and writes the destination row,
      // so both sides run their own hook even when the two names are equal.
      move_hook.touch_src(src);
      move_hook.touch_dst(dst);
      mutation_li.push(MutationEntry::put(&dst_meta_key, &encode_meta(&moved)?));
      // Dropping the source row also queues its old version interval for GC in
      // the source database, so no external row survives the move.
      self
        .push_stream_gc_of(
          &commit_view,
          self.phys_db.get(),
          &src_meta,
          &mut mutation_li,
        )
        .await?;
      self.push_drop(src, &src_meta, &mut mutation_li).await?;
      let outcome = match self
        .commit_txn_fenced_with_hook_state(
          &[src_fence, dst_fence],
          commit_txn,
          mutation_li,
          &hook_key_li,
          &move_hook,
        )
        .await
      {
        CommitResolution::Committed(outcome) => outcome,
        CommitResolution::NotCommitted(err) => {
          let original: Error = err.into();
          let error = match self
            .reclaim_relocated(dst_phys, version, stream_plan.as_ref())
            .await
          {
            Ok(()) => original,
            Err(cleanup) => Error::Cleanup {
              original: Box::new(original),
              cleanup: Box::new(cleanup),
            },
          };
          return Err(error.into());
        }
        CommitResolution::Unknown(err) => return Err(err),
      };
      self.finish_published_commit(&move_hook, outcome).await?;
      return Ok(MoveOutcome::Done(true));
    }
    if let Some(meta) = &dst_expired {
      self
        .push_stream_gc_of(&view, dst_phys, meta, &mut mutation_li)
        .await?;
      self
        .push_drop_db(dst_phys, dst, meta, &mut mutation_li)
        .await?;
    }
    if let Some(meta) = &dst_live {
      self
        .push_stream_gc_of(&view, dst_phys, meta, &mut mutation_li)
        .await?;
      self
        .push_drop_db(dst_phys, dst, meta, &mut mutation_li)
        .await?;
    }
    mutation_li.push(MutationEntry::put(&dst_meta_key, &encode_meta(&moved)?));
    mutation_li.push(MutationEntry::delete(&source_meta_key));
    move_hook.touch_src(src);
    move_hook.touch_dst(dst);
    let outcome = self
      .commit_txn_fenced_with_hook(
        &[src_fence, dst_fence],
        txn,
        mutation_li,
        &[src, dst],
        &move_hook,
      )
      .await?;
    self.finish_published_commit(&move_hook, outcome).await?;
    Ok(MoveOutcome::Done(true))
  }
}

#[cfg(test)]
mod test {
  use core::{cell::Cell, future::Future, marker::PhantomData, result::Result as CoreResult};
  use std::cell::RefCell;

  use anydb_kv::TiKvTxn;
  use anydb_kv_mock::MockTiKvClient;
  use hio::MockRuntime;

  use super::MoveHook;
  use crate::{Error, TxnHook};

  /// Hook that fails its post-commit flush a fixed number of times.
  struct ScriptHook {
    fail_cnt: Cell<u32>,
    name: &'static str,
  }

  impl TxnHook<MockTiKvClient> for ScriptHook {
    type Error = Error;

    async fn attach<'a>(
      &'a self,
      _txn: &'a mut TiKvTxn<MockTiKvClient>,
      _key_li: &'a [&'a [u8]],
    ) -> CoreResult<Vec<Box<str>>, Error> {
      Ok(Vec::new())
    }

    async fn after_commit<'a>(&'a self, _name_li: &'a [Box<str>]) -> CoreResult<(), Error> {
      if self.fail_cnt.get() == 0 {
        return Ok(());
      }
      self.fail_cnt.set(self.fail_cnt.get().saturating_sub(1));
      Err(Error::IndexPending {
        message: Box::from("flush failed"),
        name_li: vec![Box::from(self.name)],
      })
    }

    fn pending_name_li(&self, err: &Error) -> Vec<Box<str>> {
      match err {
        Error::IndexPending { name_li, .. } => name_li.clone(),
        _ => Vec::new(),
      }
    }
  }

  fn block_on<F: Future>(fut: F) -> F::Output {
    let rt = MockRuntime::new().expect("mock runtime");
    rt.block_on(fut)
  }

  fn move_hook<'a>(
    src_hook: &'a ScriptHook,
    dst_hook: &'a ScriptHook,
  ) -> MoveHook<'a, ScriptHook, ScriptHook, Error> {
    MoveHook {
      src_hook,
      dst_hook,
      src_key_li: RefCell::new(Vec::new()),
      dst_key_li: RefCell::new(Vec::new()),
      src_name_cnt: Cell::new(1),
      pending_flush_li: RefCell::new(Vec::new()),
      error: PhantomData,
    }
  }

  #[test]
  fn pending_flush_names_merge_and_clear_between_rounds() {
    let src_hook = ScriptHook {
      fail_cnt: Cell::new(1),
      name: "src_idx",
    };
    let dst_hook = ScriptHook {
      fail_cnt: Cell::new(1),
      name: "dst_idx",
    };
    let hook = move_hook(&src_hook, &dst_hook);
    let name_li = [Box::from("src_idx"), Box::from("dst_idx")];
    block_on(async {
      assert!(hook.after_commit(&name_li).await.is_err());
      assert_eq!(
        hook.pending_name_li(&Error::BadOption),
        vec![Box::from("src_idx"), Box::from("dst_idx")]
      );
      assert!(hook.after_commit(&name_li).await.is_ok());
      assert!(
        hook.pending_name_li(&Error::BadOption).is_empty(),
        "a successful retry must clear the previous pending names"
      );
    });
  }
}
