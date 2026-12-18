//! Multi-database server commands: `FLUSHDB`, `FLUSHALL` and `SWAPDB`.
//!
//! Every command here spans the sparse logical database map rather than one
//! key, so it validates the database ACL itself and never falls back to the
//! selected-database check of the data-command gate.

use core::cell::Cell;
use std::{cell::RefCell, rc::Rc};

use anydb_base::{DatabaseId, OrgId};
use anydb_kv::{GcPd, KvClient};
use anydb_valkey_proto::{SelectDb, parse_select_db};
use anydb_valkey_store::GcPermitCtx;

use crate::{
  backend::ValkeyCoreBackend,
  command_store::{DB_INDEX_RANGE, arity_err, store_err, syntax_err},
  error::Result,
  reply::ReplySink,
  store_ctx::StoreCtx,
  txn::WatchStore,
};

/// Reply of one command denied on a destination database.
const NOPERM_DB: &[u8] = b"NOPERM this user has no permissions to access the selected database";
/// Reply of a non-integer first `SWAPDB` index.
const INVALID_FIRST_DB: &[u8] = b"ERR invalid first DB index";
/// Reply of a non-integer second `SWAPDB` index.
const INVALID_SECOND_DB: &[u8] = b"ERR invalid second DB index";

/// Local cache scope cleaned after a committed flush rotation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FlushScope {
  /// Whole org after `FLUSHALL`.
  Org,
  /// One logical database after `FLUSHDB`.
  Db(DatabaseId),
}

/// Drop guard that invalidates local caches and watches after a commit.
///
/// The committed flag is armed synchronously by the store right after the
/// rotation transaction lands, so a cancelled or timed-out command still
/// cleans every cached engine, watch and outbound stream. A command that
/// failed before commit leaves the flag clear and touches nothing.
struct FlushGuard<'a, B: KvClient + 'static> {
  backend: &'a ValkeyCoreBackend<B>,
  watch: &'a Rc<RefCell<WatchStore>>,
  org_id: OrgId,
  committed: &'a Cell<bool>,
  scope: FlushScope,
  cleaned: bool,
}

impl<'a, B: KvClient + 'static> FlushGuard<'a, B> {
  /// Builds one guard bound to the command context and its commit flag.
  fn new(ctx: &'a StoreCtx<'_, B>, committed: &'a Cell<bool>, scope: FlushScope) -> Self {
    Self {
      backend: ctx.backend,
      watch: ctx.watch,
      org_id: ctx.org_id,
      committed,
      scope,
      cleaned: false,
    }
  }

  /// Runs the local cleanup once the generation or map switch is committed.
  fn clean(&mut self) {
    if !self.committed.get() || self.cleaned {
      return;
    }
    match self.scope {
      FlushScope::Org => {
        self.backend.invalidate_org(self.org_id);
        self.watch.borrow_mut().touch_org(self.org_id);
      }
      FlushScope::Db(db_id) => {
        self.backend.invalidate_db(self.org_id, db_id);
        self.watch.borrow_mut().touch_db(self.org_id, db_id);
      }
    }
    self.cleaned = true;
  }
}

impl<B: KvClient + 'static> Drop for FlushGuard<'_, B> {
  fn drop(&mut self) {
    self.clean();
  }
}

/// Parsed database argument of `SWAPDB`.
enum DbArg {
  /// A non-negative database identifier.
  Index(u64),
  /// A well-formed negative integer.
  OutOfRange,
  /// Text that is not an integer at all.
  Invalid,
}

/// Parses one strict signed `SWAPDB` database argument.
///
/// The wire parser owns the integer rules of `SELECT`, so `SWAPDB` shares them
/// instead of accepting `-0` or an unrepresentable magnitude. A well-formed
/// negative index is out of range, while text that is not a representable
/// integer at all is an invalid index.
fn parse_db_arg(raw: &[u8]) -> DbArg {
  match parse_select_db(raw) {
    Ok(SelectDb::Index(db)) => DbArg::Index(db),
    Ok(SelectDb::OutOfRange) => DbArg::OutOfRange,
    Err(_) => DbArg::Invalid,
  }
}

/// Executes one multi-database command or returns `false` when `name` is not one.
pub(crate) async fn exec_db_cmd<B: KvClient + 'static, P: GcPd>(
  ctx: &StoreCtx<'_, B>,
  pd: &P,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if name.eq_ignore_ascii_case(b"FLUSHDB") {
    return cmd_flushdb(ctx, pd, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"FLUSHALL") {
    return cmd_flushall(ctx, pd, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"SWAPDB") {
    return cmd_swapdb(ctx, arg_li, sink).await;
  }
  Ok(false)
}

/// Parses the optional `ASYNC` or `SYNC` mode as one `sync` flag.
fn flush_sync(raw: Option<&Vec<u8>>, sink: &mut ReplySink<'_>) -> Result<Option<bool>> {
  match raw.map(Vec::as_slice) {
    None => Ok(Some(false)),
    Some(mode) if mode.eq_ignore_ascii_case(b"ASYNC") => Ok(Some(false)),
    Some(mode) if mode.eq_ignore_ascii_case(b"SYNC") => Ok(Some(true)),
    Some(_) => {
      syntax_err(sink)?;
      Ok(None)
    }
  }
}

/// Serves `FLUSHDB [ASYNC | SYNC]`.
async fn cmd_flushdb<B: KvClient + 'static, P: GcPd>(
  ctx: &StoreCtx<'_, B>,
  pd: &P,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if arg_li.len() > 1 {
    return arity_err(sink, b"FLUSHDB");
  }
  let Some(sync) = flush_sync(arg_li.first(), sink)? else {
    return Ok(true);
  };
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  let permit_ctx = GcPermitCtx {
    pd: Some(pd),
    remote_read_floor: None,
    lock_proof: None,
    require_proof: false,
  };
  let committed = Cell::new(false);
  let mut guard = FlushGuard::new(ctx, &committed, FlushScope::Db(ctx.db_id));
  let result = if sync {
    match handle
      .flush_db_rotate_with_commit(|| committed.set(true))
      .await
    {
      Ok(rotation) => {
        guard.clean();
        handle
          .flush_db_sync_after_commit(&rotation, &permit_ctx)
          .await
      }
      Err(err) => Err(err),
    }
  } else {
    handle.flush_db_with_commit(|| committed.set(true)).await
  };
  guard.clean();
  if let Err(err) = result {
    return store_err(sink, err);
  }
  sink.status(b"OK")?;
  Ok(true)
}

/// Serves `FLUSHALL [ASYNC | SYNC]`.
///
/// The whole org rotates in one transaction, so the background or
/// synchronous destroy covers every registered database at once.
async fn cmd_flushall<B: KvClient + 'static, P: GcPd>(
  ctx: &StoreCtx<'_, B>,
  pd: &P,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if arg_li.len() > 1 {
    return arity_err(sink, b"FLUSHALL");
  }
  let Some(sync) = flush_sync(arg_li.first(), sink)? else {
    return Ok(true);
  };
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  let permit_ctx = GcPermitCtx {
    pd: Some(pd),
    remote_read_floor: None,
    lock_proof: None,
    require_proof: false,
  };
  let committed = Cell::new(false);
  let mut guard = FlushGuard::new(ctx, &committed, FlushScope::Org);
  let result = if sync {
    match handle
      .flush_all_db_with_commit(|| committed.set(true))
      .await
    {
      Ok(rotation_li) => {
        guard.clean();
        handle
          .flush_all_db_sync_after_commit(&rotation_li, &permit_ctx)
          .await
      }
      Err(err) => Err(err),
    }
  } else {
    handle
      .flush_all_db_with_commit(|| committed.set(true))
      .await
      .map(|_| ())
  };
  guard.clean();
  if let Err(err) = result {
    return store_err(sink, err);
  }
  sink.status(b"OK")?;
  Ok(true)
}

/// Serves `SWAPDB index1 index2`.
async fn cmd_swapdb<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let [raw_first, raw_second] = arg_li else {
    return arity_err(sink, b"SWAPDB");
  };
  let Some(first) = parse_swap_index(raw_first, INVALID_FIRST_DB, sink)? else {
    return Ok(true);
  };
  let Some(second) = parse_swap_index(raw_second, INVALID_SECOND_DB, sink)? else {
    return Ok(true);
  };
  if !ctx.backend.db_in_range(first) || !ctx.backend.db_in_range(second) {
    sink.error_body(DB_INDEX_RANGE)?;
    return Ok(true);
  }
  // The handler validates both databases explicitly because the command is
  // database independent and the generic gate only checks the selected one.
  if !ctx.policy.allows_db(first)
    || !ctx.policy.allows_db(second)
    || !ctx.allows_db(DatabaseId::new(first))
    || !ctx.allows_db(DatabaseId::new(second))
  {
    sink.error_body(NOPERM_DB)?;
    return Ok(true);
  }
  if first == second {
    // Swapping a database with itself changes no map row, engine or watch.
    sink.status(b"OK")?;
    return Ok(true);
  }
  let db1 = DatabaseId::new(first);
  let db2 = DatabaseId::new(second);
  for db_id in [db1, db2] {
    if let Err(err) = ctx.backend.ensure_db(ctx.org_id, db_id, false).await {
      return store_err(sink, err);
    }
  }
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  if let Err(err) = handle.swap_db(db1, db2).await {
    return store_err(sink, err);
  }
  ctx.backend.invalidate_db(ctx.org_id, db1);
  ctx.backend.invalidate_db(ctx.org_id, db2);
  ctx.touch_watch_db(db1);
  ctx.touch_watch_db(db2);
  sink.status(b"OK")?;
  Ok(true)
}

/// Parses one `SWAPDB` index, writing its error and returning `None` on failure.
fn parse_swap_index(
  raw: &[u8],
  invalid_msg: &[u8],
  sink: &mut ReplySink<'_>,
) -> Result<Option<u64>> {
  match parse_db_arg(raw) {
    DbArg::Index(first) => Ok(Some(first)),
    DbArg::OutOfRange => {
      sink.error_body(DB_INDEX_RANGE)?;
      Ok(None)
    }
    DbArg::Invalid => {
      sink.error_body(invalid_msg)?;
      Ok(None)
    }
  }
}
