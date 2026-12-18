//! Registry of `FT.*` indexes and their stateless command entry points.
//!
//! Every command opens its own `TiKvTxn`, reads the persisted schema and acts
//! on the shared posting, graph and document rows, so instance A and instance B
//! observe each other through TiKV alone. Only the write hooks keep a
//! generation-fenced list of index definitions; the fencing row lives in TiKV
//! and every definition transaction bumps it.

use core::{slice, str};
use std::{cell::RefCell, collections::BTreeSet, rc::Rc, time::Instant};

use anydb_base::{OrgId, TimeoutBudget, cpu};
use anydb_kv::{GetReq, KvClient, ReadMode, TiKvTxn, TxnCfg};
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_valkey_store::{
  DbMapEntry, DbMapLease, GcTask, PhysDb, ValkeyKeyspace, db_dir_decode, db_dir_encode, db_dir_key,
  db_map_decode_gen, db_map_encode, db_map_key, org_gen_decode, org_gen_key,
};

use crate::{
  aggregate::{AggPipeline, AggregateReply, aggregate},
  cmd::{alias_pair, explain_expr, record_name},
  document::Document,
  engine_alias::decode_alias,
  error::{Error, Result},
  index::SearchIndex,
  key::{RowScope, ValkeySearchKey, tag_of_posting_key},
  option::SearchOption,
  param::ParamBag,
  query::ParsedQuery,
  record::IndexRecord,
  scan::scan_prefix,
  schema::{FieldKind, IndexSchema},
  schema_gen::{self, SchemaEpoch},
  search::{SearchReply, search, validate_expr},
};

/// Summary returned by `FT.INFO`.
#[derive(Debug, Clone, PartialEq)]
pub struct IndexInfo {
  /// Registered schema.
  pub schema: IndexSchema,
  /// Indexed document count.
  pub doc_cnt: usize,
  /// Persisted document row count.
  pub row_cnt: usize,
}

/// One cursor read reply.
#[derive(Debug, Clone, PartialEq)]
pub enum CursorReply {
  /// A search cursor page.
  Search(SearchReply),
  /// An aggregate cursor page.
  Aggregate(AggregateReply),
}

/// Cached index list of one `schema_gen` generation.
#[derive(Debug, Clone)]
pub(crate) struct IndexCache {
  /// Generation observed when the list was built.
  pub generation: u64,
  /// Transaction `start_ts` that already read and shared-locked `schema_gen_key`, or zero.
  pub fenced_start_ts: u64,
  /// Registered indexes of this database.
  pub index_li: Rc<Vec<SearchIndex>>,
}

/// Construction binding of one [`SearchEngine`].
///
/// Carries the logical scope, physical map binding and the cross-core schema
/// epoch provider shared by every worker core and engine of the process.
pub struct SearchEngineScope {
  /// Organization owning the rows.
  pub org_id: OrgId,
  /// Logical database owning the rows.
  pub logical_db_id: u64,
  /// Physical database binding and rotation epoch.
  pub map_entry: DbMapEntry,
  /// Search metadata row version.
  pub version: u64,
  /// Cross-core schema epoch provider used to invalidate zero-index caches.
  pub epoch: Rc<dyn SchemaEpoch>,
}

impl SearchEngineScope {
  /// Binds one engine to a logical scope and shared schema epoch provider.
  #[must_use]
  pub fn new(
    org_id: OrgId,
    logical_db_id: u64,
    map_entry: DbMapEntry,
    version: u64,
    epoch: impl SchemaEpoch + 'static,
  ) -> Self {
    Self {
      org_id,
      logical_db_id,
      map_entry,
      version,
      epoch: Rc::new(epoch),
    }
  }
}

/// Owner of every `FT.*` index bound to one Valkey keyspace.
pub struct SearchEngine<B: KvClient + Clone + 'static> {
  pub(crate) backend: B,
  keyspace: ValkeyKeyspace,
  scope: RowScope,
  /// Logical database owning the rows, used to fence every write transaction.
  logical_db_id: u64,
  /// Map binding observed when the engine was created.
  map_entry: DbMapEntry,
  /// Cross-core schema epoch provider used to invalidate zero-index caches.
  pub(crate) epoch: Rc<dyn SchemaEpoch>,
  cache: RefCell<Option<IndexCache>>,
}

impl<B: KvClient + Clone + 'static> SearchEngine<B> {
  /// Binds the engine to one [`SearchEngineScope`].
  ///
  /// The map entry carries the physical database the rows live in and the
  /// rotation epoch that produced it. Every write transaction revalidates that
  /// binding, so a rotation performed by another core or node aborts the write
  /// with [`Error::DbEpochMismatch`] instead of reaching the retired range.
  #[must_use]
  pub fn with_scope(backend: B, keyspace: ValkeyKeyspace, binding: SearchEngineScope) -> Self {
    let phys_db = binding.map_entry.phys;
    Self {
      backend,
      keyspace,
      scope: RowScope::new(binding.org_id, phys_db, binding.version),
      logical_db_id: binding.logical_db_id,
      map_entry: binding.map_entry,
      epoch: binding.epoch,
      cache: RefCell::new(None),
    }
  }

  /// Physical database this engine reads and writes.
  #[inline]
  #[must_use]
  pub fn phys_db(&self) -> PhysDb {
    self.scope.phys_db
  }

  /// Rotation epoch this engine was created with.
  #[inline]
  #[must_use]
  pub fn db_epoch(&self) -> u64 {
    self.map_entry.db_epoch
  }

  /// Revalidates the `SYS_VALKEY_DB_MAP` binding, pins it inside `txn` and
  /// returns the [`DbMapLease`] this write holds until its commit.
  ///
  /// The transaction snapshot catches a rotation committed before it started.
  /// That snapshot cannot observe a rotation committed afterwards, so the row is
  /// read once more at a fresh timestamp and its `db_epoch` is asserted to equal
  /// the binding this engine was created with. A moved row aborts the write with
  /// [`Error::DbEpochMismatch`] instead of reaching a physical range that
  /// `FLUSHDB`/`SWAPDB` already retired.
  ///
  /// The fresh leader read doubles as the lease acquisition: the caller keeps
  /// the right to land its rows until [`DbMapLease::valid_until_ts`] and must
  /// commit through [`Self::commit_fenced`], which rejects a landing outside
  /// that window instead of answering a write that raced a rotation into the
  /// retired space.
  ///
  /// The client does not implement shared locks. A shared map lock
  /// would also force every write into two-phase
  /// commit. The extra point read is O(1), and writers of different keys never
  /// serialize on the map row.
  pub(crate) async fn fence(&self, txn: &mut TiKvTxn<B>) -> Result<DbMapLease> {
    let key = db_map_key(self.scope.org_id, self.logical_db_id);
    self.keyspace.guard_db_map_key(self.scope.org_id, &key)?;
    let gen_key = org_gen_key(self.scope.org_id);
    self
      .keyspace
      .guard_system_key(self.scope.org_id, &gen_key)?;
    let expected_gen = self.map_entry.phys.org_gen();
    let mut txn_raw_li = txn.batch_get(&[key.clone(), gen_key.clone()]).await?;
    let txn_gen = org_gen_decode(txn_raw_li.pop().flatten().as_deref())?;
    let raw = txn_raw_li.pop().flatten();
    if txn_gen != expected_gen {
      return Err(Error::DbEpochMismatch);
    }
    if db_map_decode_gen(self.logical_db_id, raw.as_deref(), txn_gen)? != self.map_entry {
      return Err(Error::DbEpochMismatch);
    }
    let ts = self.backend.tso().await?;
    let mut latest_li = self
      .backend
      .get(GetReq {
        key_li: vec![key.clone(), gen_key],
        ts,
        mode: ReadMode::Leader,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await?;
    let latest_gen = org_gen_decode(latest_li.pop().flatten().as_deref())?;
    let latest_raw = latest_li.pop().flatten();
    if latest_gen != expected_gen {
      return Err(Error::DbEpochMismatch);
    }
    if db_map_decode_gen(self.logical_db_id, latest_raw.as_deref(), latest_gen)? != self.map_entry {
      return Err(Error::DbEpochMismatch);
    }
    if raw.is_none() && self.logical_db_id != 0 {
      // A first write to a non-zero database stages the identity row in the
      // same transaction, so a concurrent `FLUSHALL` discovers the database
      // instead of missing it. The directory epoch advances with it, so the
      // flush scan and this registration conflict at prewrite.
      txn.put(&key, &db_map_encode(self.map_entry))?;
      let dir_key = db_dir_key(self.scope.org_id);
      self
        .keyspace
        .guard_system_key(self.scope.org_id, &dir_key)?;
      let dir_raw = txn
        .batch_get(slice::from_ref(&dir_key))
        .await?
        .pop()
        .flatten();
      let next_epoch = db_dir_decode(dir_raw.as_deref())?.saturating_add(1);
      txn.put(&dir_key, &db_dir_encode(next_epoch))?;
    }
    Ok(DbMapLease {
      logical_db_id: self.logical_db_id,
      entry: self.map_entry,
      acquired_ts: ts,
    })
  }

  /// Commits one write under the lease its [`Self::fence`] acquired.
  ///
  /// The commit must land inside the lease window: a rotation that retired the
  /// physical range enqueues its whole-database destroy one window after its
  /// own stamp, so a commit past [`DbMapLease::valid_until_ts`] may land after
  /// that destroy and strand rows in the retired space. Such a commit is
  /// reported as [`Error::DbEpochMismatch`] instead of acknowledged, so the
  /// caller re-resolves against the new binding and restages.
  pub(crate) async fn commit_fenced(&self, txn: TiKvTxn<B>, lease: DbMapLease) -> Result<()> {
    cpu::checkpoint()?;
    let outcome = txn.commit().await?;
    schema_gen::bump_local(self.epoch.as_ref(), self.scope.org_id, self.scope.phys_db);
    if !lease.covers(self.logical_db_id, self.map_entry, outcome.commit_ts) {
      return Err(Error::DbEpochMismatch);
    }
    Ok(())
  }

  /// Stateless key layout of this engine.
  #[must_use]
  pub fn key(&self) -> ValkeySearchKey {
    ValkeySearchKey::new(self.keyspace.clone(), self.scope)
  }

  /// Registered schema and row statistics.
  pub async fn ft_info(&self, name: &str) -> Result<IndexInfo> {
    let mut txn = self.begin().await?;
    let index = self.load_in_txn(&mut txn, name).await?;
    let (doc_cnt, _) = index.index_stat(&txn).await?;
    let doc_cnt =
      usize::try_from(doc_cnt).map_err(|_| Error::Corrupt(Box::from("document count overflow")))?;
    Ok(IndexInfo {
      schema: index.schema().clone(),
      doc_cnt,
      row_cnt: doc_cnt,
    })
  }

  /// `FT._LIST`: registered index names in lexical order.
  pub async fn ft_list(&self) -> Result<Vec<Box<str>>> {
    let mut txn = self.begin().await?;
    let prefix = self.key().record_prefix();
    let name_li = scan_prefix(&mut txn, &prefix).await?;
    let mut out = Vec::with_capacity(name_li.len());
    for (key, _) in name_li {
      out.push(record_name(&key, &prefix)?);
    }
    Ok(out)
  }

  /// Registers one schema under a fresh index id and container version.
  pub async fn create_index(&self, schema: IndexSchema) -> Result<()> {
    let mut txn = self.begin().await?;
    if txn
      .get(&self.key().record_key(&schema.name)?)
      .await?
      .is_some()
    {
      return Err(Error::IndexExists(schema.name.clone()));
    }
    if txn
      .get(&self.key().alias_key(&schema.name)?)
      .await?
      .is_some()
    {
      return Err(Error::IndexExists(schema.name.clone()));
    }
    let stamp = self.backend.tso().await?;
    let record = IndexRecord {
      index_id: stamp,
      index_version: stamp,
      schema,
      alias_li: Vec::new(),
    };
    txn.put_with_assertion(
      &self.key().record_key(&record.schema.name)?,
      &record.encode()?,
      Some(Assertion::NotExist),
    )?;
    schema_gen::bump(&mut txn, &self.key().schema_gen_key(), self.epoch.as_ref()).await?;
    let lease = self.fence(&mut txn).await?;
    self.commit_fenced(txn, lease).await?;
    Ok(())
  }

  /// `FT.CREATE` argument parser.
  pub async fn ft_create(&self, arg_li: &[&str]) -> Result<()> {
    let schema = IndexSchema::parse_create(arg_li)?;
    self.create_index(schema).await
  }

  /// Removes one index and enqueues its whole version interval for O(1) GC.
  pub async fn drop_index(&self, name: &str) -> Result<()> {
    let mut txn = self.begin().await?;
    let index = self.load_in_txn(&mut txn, name).await?;
    let real_name = index.schema().name.clone();
    let version = index.index_version();
    // Foreground cleanup is bounded by the record's alias count: the record,
    // its aliases, the generation and one GC task. Every data row, including
    // the cursor rows of this version, is reclaimed by a range destroy later.
    txn.delete(&self.key().record_key(&real_name)?)?;
    for alias in &index.record().alias_li {
      txn.delete(&self.key().alias_key(alias)?)?;
    }
    schema_gen::bump(&mut txn, &self.key().schema_gen_key(), self.epoch.as_ref()).await?;
    // The fence also stamps the task: its fresh leader TSO is the latest
    // complete timestamp this write observed, so the drain honours one full
    // lease window from here instead of a truncated millisecond count.
    let lease = self.fence(&mut txn).await?;
    let task = GcTask::new(
      self.scope.org_id,
      self.scope.phys_db,
      version,
      lease.acquired_ts,
    );
    txn.put(
      &task
        .key()
        .map_err(|err| Error::Corrupt(err.to_string().into_boxed_str()))?,
      &task.encode(),
    )?;
    self.commit_fenced(txn, lease).await?;
    Ok(())
  }

  /// Removes every search definition and index of the bound database.
  ///
  /// Records, aliases and the generation row live under the reserved
  /// [`crate::SEARCH_META_VERSION`] registry interval and are deleted in one
  /// transaction. Every index data version is queued to the same
  /// `SYS_VALKEY_GC` drain that reclaims a dropped index, so no posting,
  /// document or HNSW row survives a `FLUSHDB`. The local cache is invalidated
  /// so the next write hook rescans the now empty registry.
  pub async fn flush_db(&self) -> Result<()> {
    let key = self.key();
    let mut txn = self.begin().await?;
    // The fence stamps every task with one shared complete TSO, so the whole
    // flush leaves one lease window behind and the drain never sweeps a
    // version a fenced writer is still landing into.
    let lease = self.fence(&mut txn).await?;
    let record_li = scan_prefix(&mut txn, &key.record_prefix()).await?;
    for (record_key, raw) in record_li {
      let record = IndexRecord::decode(&raw)?;
      let task = GcTask::new(
        self.scope.org_id,
        self.scope.phys_db,
        record.index_version,
        lease.acquired_ts,
      );
      txn.put(
        &task
          .key()
          .map_err(|err| Error::Corrupt(err.to_string().into_boxed_str()))?,
        &task.encode(),
      )?;
      txn.delete(&record_key)?;
    }
    let alias_li = scan_prefix(&mut txn, &key.alias_prefix()).await?;
    for (alias_key, _) in alias_li {
      txn.delete(&alias_key)?;
    }
    txn.delete(&key.schema_gen_key())?;
    self.commit_fenced(txn, lease).await?;
    self.clear_index_cache();
    Ok(())
  }

  /// `FT.DROPINDEX` argument parser.
  pub async fn ft_dropindex(&self, arg_li: &[&str]) -> Result<()> {
    let (name, flag_li) = arg_li
      .split_first()
      .ok_or_else(|| Error::InvalidArg(Box::from("missing index name")))?;
    match flag_li {
      [] => self.drop_index(name).await,
      [flag] if flag.eq_ignore_ascii_case("DD") => Err(Error::Unsupported(Box::from(
        "FT.DROPINDEX DD cannot delete Hash or JSON keys",
      ))),
      _ => Err(Error::InvalidArg(Box::from("unknown FT.DROPINDEX flag"))),
    }
  }

  /// Loads one registered index definition.
  pub async fn index(&self, name: &str) -> Result<SearchIndex> {
    let mut txn = self.begin().await?;
    self.load_in_txn(&mut txn, name).await
  }

  /// Inserts or replaces one document.
  pub async fn add_document(&self, name: &str, doc: Document) -> Result<()> {
    let mut txn = self.begin().await?;
    let index = self.load_in_txn(&mut txn, name).await?;
    index
      .add_document(&mut txn, &doc, TimeoutBudget::empty())
      .await?;
    let lease = self.fence(&mut txn).await?;
    self.commit_fenced(txn, lease).await?;
    self.flush_index(&index).await
  }

  /// Removes one document by stable number.
  pub async fn remove_document(&self, name: &str, doc_id: u64) -> Result<bool> {
    let mut txn = self.begin().await?;
    let index = self.load_in_txn(&mut txn, name).await?;
    let removed = index
      .remove_document(&mut txn, doc_id, TimeoutBudget::empty())
      .await?;
    if !removed {
      return Ok(false);
    }
    let lease = self.fence(&mut txn).await?;
    self.commit_fenced(txn, lease).await?;
    self.flush_index(&index).await?;
    Ok(true)
  }

  /// Executes one typed search against a single read snapshot.
  pub async fn search(
    &self,
    name: &str,
    raw: &str,
    opt: &SearchOption,
    param_bag: &ParamBag,
  ) -> Result<SearchReply> {
    let mut txn = self.begin().await?;
    let index = self.load_in_txn(&mut txn, name).await?;
    search(
      &index,
      &mut txn,
      raw,
      opt,
      param_bag,
      TimeoutBudget::empty(),
    )
    .await
  }

  /// Executes one parsed aggregate pipeline.
  pub async fn aggregate(
    &self,
    name: &str,
    raw: &str,
    pipeline: &AggPipeline,
    param_bag: &ParamBag,
  ) -> Result<AggregateReply> {
    let mut txn = self.begin().await?;
    let index = self.load_in_txn(&mut txn, name).await?;
    aggregate(
      &index,
      &mut txn,
      raw,
      pipeline,
      param_bag,
      TimeoutBudget::empty(),
    )
    .await
  }

  /// `FT.TAGVALS`.
  pub async fn ft_tagval(&self, name: &str, field: &str) -> Result<Vec<Box<str>>> {
    let mut txn = self.begin().await?;
    let index = self.load_in_txn(&mut txn, name).await?;
    let (field_id, spec) = index.field(field)?;
    if spec.kind.tag_cfg().is_none() {
      return Err(Error::FieldType {
        field: Box::from(field),
        expected: "TAG",
      });
    }
    let base = index.key().tag_prefix(index.index_id(), field_id);
    let pair_li = scan_prefix(&mut txn, &base).await?;
    let mut seen = BTreeSet::new();
    for (key, _) in pair_li {
      let tag = tag_of_posting_key(&key, &base)?;
      let tag =
        str::from_utf8(tag).map_err(|_| Error::Corrupt(Box::from("tag posting is not UTF-8")))?;
      seen.insert(Box::<str>::from(tag));
    }
    Ok(seen.into_iter().collect())
  }

  /// `FT.EXPLAIN`.
  pub async fn ft_explain(&self, name: &str, raw: &str) -> Result<Box<str>> {
    let index = self.index(name).await?;
    let parsed = ParsedQuery::parse(raw)?;
    validate_expr(&index, &parsed.filter)?;
    Ok(explain_expr(&parsed.filter))
  }

  /// `FT.ALTER ... SCHEMA ADD`.
  pub async fn ft_alter(&self, arg_li: &[&str]) -> Result<()> {
    let mut reader = arg_li.iter();
    let name = reader
      .next()
      .ok_or_else(|| Error::InvalidArg(Box::from("missing index name")))?;
    let schema = reader
      .next()
      .ok_or_else(|| Error::InvalidArg(Box::from("missing SCHEMA")))?;
    if !schema.eq_ignore_ascii_case("SCHEMA") {
      return Err(Error::InvalidArg(Box::from("FT.ALTER requires SCHEMA")));
    }
    let add = reader
      .next()
      .ok_or_else(|| Error::InvalidArg(Box::from("missing ADD")))?;
    if !add.eq_ignore_ascii_case("ADD") {
      return Err(Error::InvalidArg(Box::from("FT.ALTER requires ADD")));
    }
    let rest_li: Vec<&str> = reader.copied().collect();
    let spec = IndexSchema::parse_field_li(&rest_li)?;
    let mut txn = self.begin().await?;
    let index = self.load_in_txn(&mut txn, name).await?;
    let mut schema = index.schema().clone();
    schema.push(spec)?;
    let mut record = index.record().clone();
    record.schema = schema;
    txn.put(
      &self.key().record_key(&record.schema.name)?,
      &record.encode()?,
    )?;
    schema_gen::bump(&mut txn, &self.key().schema_gen_key(), self.epoch.as_ref()).await?;
    let lease = self.fence(&mut txn).await?;
    self.commit_fenced(txn, lease).await?;
    Ok(())
  }

  /// `FT.ALIASADD`.
  pub async fn ft_aliasadd(&self, alias: &str, target: &str) -> Result<()> {
    self.alias_write(alias, target, false).await
  }

  /// `FT.ALIASUPDATE`.
  pub async fn ft_aliasupdate(&self, alias: &str, target: &str) -> Result<()> {
    self.alias_write(alias, target, true).await
  }

  /// `FT.ALIASDEL`.
  pub async fn ft_aliasdel(&self, alias: &str) -> Result<()> {
    let mut txn = self.begin().await?;
    let key = self.key().alias_key(alias)?;
    let raw = txn
      .get(&key)
      .await?
      .ok_or_else(|| Error::IndexMissing(Box::from(alias)))?;
    let target = decode_alias(&raw)?;
    txn.delete(&key)?;
    self
      .remove_alias_from_record(&mut txn, &target, alias)
      .await?;
    schema_gen::bump(&mut txn, &self.key().schema_gen_key(), self.epoch.as_ref()).await?;
    let lease = self.fence(&mut txn).await?;
    self.commit_fenced(txn, lease).await?;
    Ok(())
  }

  /// `FT.ALIASADD alias index` argument parser.
  pub async fn ft_aliasadd_arg(&self, arg_li: &[&str]) -> Result<()> {
    let (alias, target) = alias_pair(arg_li)?;
    self.ft_aliasadd(alias, target).await
  }

  /// `FT.ALIASUPDATE alias index` argument parser.
  pub async fn ft_aliasupdate_arg(&self, arg_li: &[&str]) -> Result<()> {
    let (alias, target) = alias_pair(arg_li)?;
    self.ft_aliasupdate(alias, target).await
  }

  /// `FT.ALIASDEL alias` argument parser.
  pub async fn ft_aliasdel_arg(&self, arg_li: &[&str]) -> Result<()> {
    match arg_li {
      [alias] => self.ft_aliasdel(alias).await,
      _ => Err(Error::InvalidArg(Box::from("FT.ALIASDEL alias"))),
    }
  }

  /// Flushes pending HNSW merges of one index.
  pub async fn flush_index(&self, index: &SearchIndex) -> Result<()> {
    for (field_id, spec) in index.schema().field_li.iter().enumerate() {
      if !matches!(spec.kind, FieldKind::Vector { .. }) {
        continue;
      }
      let field_id =
        u32::try_from(field_id).map_err(|_| Error::Schema(Box::from("field id overflow")))?;
      let mut hnsw = index.hnsw(field_id, spec, self.backend.clone(), 256)?;
      hnsw.flush_delta(usize::MAX, TimeoutBudget::empty()).await?;
    }
    Ok(())
  }

  /// Opens one optimistic transaction.
  pub(crate) async fn begin(&self) -> Result<TiKvTxn<B>> {
    Ok(
      TiKvTxn::begin(
        self.backend.clone(),
        TxnCfg::optimistic(),
        TimeoutBudget::empty(),
      )
      .await?,
    )
  }

  /// Loads one index through its alias chain.
  pub(crate) async fn load_in_txn(&self, txn: &mut TiKvTxn<B>, name: &str) -> Result<SearchIndex> {
    let real_name = self.resolve_alias(txn, name).await?;
    let raw = txn
      .get(&self.key().record_key(&real_name)?)
      .await?
      .ok_or_else(|| Error::IndexMissing(Box::from(name)))?;
    let record = IndexRecord::decode(&raw)?;
    Ok(SearchIndex::new(record, self.key()))
  }

  /// Returns the cached index list of `generation`, if it is current.
  pub(crate) fn cached_index_li(&self, generation: u64) -> Option<Rc<Vec<SearchIndex>>> {
    self
      .cache
      .borrow()
      .as_ref()
      .filter(|cache| cache.generation == generation)
      .map(|cache| Rc::clone(&cache.index_li))
  }

  /// Returns the cached index list if `start_ts` already read and fenced `schema_gen_key`.
  pub(crate) fn cached_txn_index_li(&self, start_ts: u64) -> Option<Rc<Vec<SearchIndex>>> {
    if start_ts == 0 {
      return None;
    }
    self
      .cache
      .borrow()
      .as_ref()
      .filter(|cache| {
        cache.fenced_start_ts == start_ts && (cache.generation & schema_gen::ZERO_GEN_BIT) == 0
      })
      .map(|cache| Rc::clone(&cache.index_li))
  }

  /// Replaces the cached index list.
  pub(crate) fn cache_index_li(
    &self,
    generation: u64,
    fenced_start_ts: u64,
    index_li: Rc<Vec<SearchIndex>>,
  ) {
    *self.cache.borrow_mut() = Some(IndexCache {
      generation,
      fenced_start_ts,
      index_li,
    });
  }

  /// Drops the cached index list.
  pub fn clear_index_cache(&self) {
    *self.cache.borrow_mut() = None;
  }

  /// Scans every registered index of this database.
  pub(crate) async fn scan_index_li(&self, txn: &mut TiKvTxn<B>) -> Result<Vec<SearchIndex>> {
    let prefix = self.key().record_prefix();
    let pair_li = scan_prefix(txn, &prefix).await?;
    let mut out = Vec::with_capacity(pair_li.len());
    for (_, raw) in pair_li {
      out.push(SearchIndex::new(IndexRecord::decode(&raw)?, self.key()));
    }
    Ok(out)
  }
}
