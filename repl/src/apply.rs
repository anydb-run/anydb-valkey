//! Store-backed inbound applier for native Valkey snapshots and write commands.
//!
//! [`InboundSink`] mirrors the PostgreSQL inbound sink seam: the socket loop
//! hands it decoded [`ReplicaAction`] values, and the sink owns every write
//! against the real [`ValkeyStore`] and [`ValkeyQueue`] engines. Store writes
//! are rebound to [`REPL_SOURCE_TAG`] by [`ValkeyStoreApply::new`], and every
//! decoded write must carry [`CdcOrigin::Replica`] with the same tag, so an
//! applied upstream command can never be echoed by the outbound CDC feed.

use core::{future::Future, slice::from_ref, str::from_utf8};

use anydb_base::{JsonbDoc, JsonbRef, cpu};
use anydb_engine_spi::CdcOrigin;
use anydb_kv::{KvClient, TiKvClient};
use anydb_valkey_queue::{
  AddId, StreamEntry as QueueStreamEntry, StreamId as QueueStreamId, StreamRestore,
  StreamRestoreConsumer, StreamRestoreGroup, StreamRestorePending, TrimBy, TrimCfg, ValkeyQueue,
  XAddCfg,
};
use anydb_valkey_store::{
  Expire, FieldExpireCond, JsonBlobStore, JsonEdit, KeyValue, SetCfg, ValkeyStore, ZAddCfg, ZItem,
  is_hll_wire,
};

use crate::{
  aof::parse_u64,
  error::{Error, Result},
  inbound::{ReplicaAction, ReplicaWrite},
  rdb::{
    HashField, SnapshotEntry, SnapshotValue, StreamId, StreamRecord, ZSetItem,
    decode_stream_listpack,
  },
  replica::ReplicaApply,
  source::{REPL_ID_LEN, REPL_SOURCE_TAG, ReplPos, source_tag},
};

/// Magic envelope tagging a JSONB payload carried inside a string RDB entry.
const SNAPSHOT_JSON_MAGIC: &[u8] = b"\x00ANYDB_RDB_JSON_V1\x00";

/// Wire command names understood by the inbound applier.
const CMD_SELECT: &[u8] = b"SELECT";
const CMD_DEL: &[u8] = b"DEL";
const CMD_UNLINK: &[u8] = b"UNLINK";
const CMD_SET: &[u8] = b"SET";
const CMD_SETRANGE: &[u8] = b"SETRANGE";
const CMD_PEXPIREAT: &[u8] = b"PEXPIREAT";
const CMD_PERSIST: &[u8] = b"PERSIST";
const CMD_HSET: &[u8] = b"HSET";
const CMD_HPEXPIREAT: &[u8] = b"HPEXPIREAT";
const CMD_HDEL: &[u8] = b"HDEL";
const CMD_SADD: &[u8] = b"SADD";
const CMD_SREM: &[u8] = b"SREM";
const CMD_ZADD: &[u8] = b"ZADD";
const CMD_ZREM: &[u8] = b"ZREM";
const CMD_RPUSH: &[u8] = b"RPUSH";
const CMD_LPUSH: &[u8] = b"LPUSH";
const CMD_XADD: &[u8] = b"XADD";
const CMD_XDEL: &[u8] = b"XDEL";
const CMD_XTRIM: &[u8] = b"XTRIM";
const MAXLEN_TOKEN: &[u8] = b"MAXLEN";
const MINID_TOKEN: &[u8] = b"MINID";
const LIMIT_TOKEN: &[u8] = b"LIMIT";
const APPROX_TOKEN: &[u8] = b"~";
const EXACT_TOKEN: &[u8] = b"=";
const CMD_JSON_SET: &[u8] = b"JSON.SET";
const JSON_ROOT: &[u8] = b"$";
const FIELD_TOKEN: &[u8] = b"FIELDS";
const OPT_NX: &[u8] = b"NX";
const OPT_XX: &[u8] = b"XX";
const OPT_GET: &[u8] = b"GET";
const OPT_KEEPTTL: &[u8] = b"KEEPTTL";
const OPT_EX: &[u8] = b"EX";
const OPT_PX: &[u8] = b"PX";
const OPT_EXAT: &[u8] = b"EXAT";
const OPT_PXAT: &[u8] = b"PXAT";

/// Inbound sink that a replica link hands every decoded action to.
pub trait InboundSink {
  /// Installs one decoded snapshot key into the local store.
  fn apply_snapshot(&mut self, entry: SnapshotEntry) -> impl Future<Output = Result<()>>;

  /// Applies one online write command tagged with its anti-loop origin.
  fn apply_write(&mut self, write: &ReplicaWrite) -> impl Future<Output = Result<()>>;

  /// Starts a full resync at `pos`, clearing local database state first.
  fn begin_full_resync(&mut self, pos: ReplPos) -> impl Future<Output = Result<()>>;

  /// Resumes the stream, optionally rotating the replication identifier.
  fn resume_stream(&mut self, repl_id: Option<[u8; REPL_ID_LEN]>);

  /// Advances the durable checkpoint to the last applied upstream offset.
  fn advance(&mut self, offset: u64);
}

impl<S: InboundSink> ReplicaApply for S {
  async fn apply(&mut self, action: ReplicaAction) -> Result<()> {
    match action {
      ReplicaAction::Send(_) => Ok(()),
      ReplicaAction::Snapshot(entry) => self.apply_snapshot(entry).await,
      ReplicaAction::Write(write) => self.apply_write(&write).await,
      ReplicaAction::FullResync(pos) => self.begin_full_resync(pos).await,
      ReplicaAction::Continue(repl_id) => {
        self.resume_stream(repl_id);
        Ok(())
      }
      ReplicaAction::Streaming => {
        self.resume_stream(None);
        Ok(())
      }
    }
  }

  fn advance(&mut self, offset: u64) {
    InboundSink::advance(self, offset);
  }
}

/// Physical applier over one store and the queue sharing its keyspace.
///
/// The store and queue must be bound to the same org, database and
/// keyspace; a mismatched pair would split one replicated key across two
/// unrelated scopes.
pub struct ValkeyStoreApply<B: KvClient = TiKvClient> {
  store: ValkeyStore<B>,
  queue: ValkeyQueue<B>,
  checkpoint: ReplPos,
}

impl<B: KvClient> ValkeyStoreApply<B> {
  /// Binds one applier to `store`, `queue` and the resumed checkpoint.
  ///
  /// # Errors
  ///
  /// Rejects a queue and store that do not describe the same scope.
  pub fn new(store: ValkeyStore<B>, queue: ValkeyQueue<B>, checkpoint: ReplPos) -> Result<Self> {
    if store.org_id() != queue.org_id()
      || store.db_id() != queue.db_id()
      || store.keyspace().codec().id() != queue.keyspace().codec().id()
    {
      return Err(Error::Scope);
    }
    Ok(Self {
      store: store.with_txn_source(u64::from(REPL_SOURCE_TAG)),
      queue: queue.with_txn_source(u64::from(REPL_SOURCE_TAG)),
      checkpoint,
    })
  }

  /// Physical store receiving snapshot and command writes.
  #[inline]
  #[must_use]
  pub const fn store(&self) -> &ValkeyStore<B> {
    &self.store
  }

  /// Queue receiving list and stream command writes.
  #[inline]
  #[must_use]
  pub const fn queue(&self) -> &ValkeyQueue<B> {
    &self.queue
  }

  /// Last applied upstream checkpoint.
  #[inline]
  #[must_use]
  pub const fn checkpoint(&self) -> ReplPos {
    self.checkpoint
  }

  /// Installs one string snapshot key (including JSON and HLL snapshot envelopes).
  async fn snapshot_string(
    &self,
    key: &[u8],
    value: Vec<u8>,
    expire_at_ms: Option<u64>,
  ) -> Result<()> {
    if let Some(raw_jsonb) = value.strip_prefix(SNAPSHOT_JSON_MAGIC)
      && JsonbRef::from_bytes(raw_jsonb).is_some()
    {
      self
        .store
        .set_json_raw(key, raw_jsonb, expire_at_ms.unwrap_or(0))
        .await?;
      return Ok(());
    }
    let cfg = SetCfg {
      expire: expire_at_ms.map(Expire::PxAt),
      ..SetCfg::default()
    };
    if is_hll_wire(&value) {
      self.store.set_hll_wire(key, &value, cfg).await?;
    } else {
      self.store.set(key, &value, cfg).await?;
    }
    Ok(())
  }

  /// Installs one hash snapshot key with its field and key deadlines.
  ///
  /// The key is dropped first so a repeated full resync never merges stale
  /// fields, inherits an old deadline or trips over a different value type.
  async fn snapshot_hash(
    &self,
    key: &[u8],
    field_li: Vec<HashField>,
    expire_at_ms: Option<u64>,
  ) -> Result<()> {
    self.store.del(&[key.to_vec()]).await?;
    if field_li.is_empty() {
      return Ok(());
    }
    let pair_li: Vec<KeyValue> = field_li
      .iter()
      .map(|field| (field.field.clone(), field.value.clone()))
      .collect();
    self.store.hset(key, &pair_li).await?;
    for field in &field_li {
      if let Some(field_expire) = field.expire_at_ms {
        let milli = i64::try_from(field_expire).map_err(|_| Error::Corrupt)?;
        self
          .store
          .hpexpire_at(key, from_ref(&field.field), milli, FieldExpireCond::Always)
          .await?;
      }
    }
    self.apply_key_deadline(key, expire_at_ms).await
  }

  /// Installs one set snapshot key.
  async fn snapshot_set(
    &self,
    key: &[u8],
    member_li: Vec<Vec<u8>>,
    expire_at_ms: Option<u64>,
  ) -> Result<()> {
    self.store.del(&[key.to_vec()]).await?;
    if member_li.is_empty() {
      return Ok(());
    }
    self.store.sadd(key, &member_li).await?;
    self.apply_key_deadline(key, expire_at_ms).await
  }

  /// Installs one sorted-set snapshot key.
  async fn snapshot_zset(
    &self,
    key: &[u8],
    item_li: Vec<ZSetItem>,
    expire_at_ms: Option<u64>,
  ) -> Result<()> {
    self.store.del(&[key.to_vec()]).await?;
    if item_li.is_empty() {
      return Ok(());
    }
    let item_li: Vec<ZItem> = item_li
      .into_iter()
      .map(|item| ZItem::new(item.score, item.member))
      .collect();
    self.store.zadd(key, &item_li, ZAddCfg::default()).await?;
    self.apply_key_deadline(key, expire_at_ms).await
  }

  /// Installs one list snapshot key.
  async fn snapshot_list(
    &self,
    key: &[u8],
    item_li: Vec<Vec<u8>>,
    expire_at_ms: Option<u64>,
  ) -> Result<()> {
    self.store.del(&[key.to_vec()]).await?;
    if item_li.is_empty() {
      return Ok(());
    }
    self.queue.rpush(key, &item_li).await?;
    self.apply_key_deadline(key, expire_at_ms).await
  }

  /// Installs one stream snapshot key with its entries, groups, consumers and PEL state.
  async fn snapshot_stream(
    &self,
    key: &[u8],
    record: StreamRecord,
    expire_at_ms: Option<u64>,
  ) -> Result<()> {
    let mut entry_li = Vec::with_capacity(usize::try_from(record.length).unwrap_or(0));
    for listpack in &record.listpack_li {
      cpu::checkpoint()?;
      for entry in decode_stream_listpack(&listpack.id, &listpack.body)? {
        cpu::checkpoint()?;
        entry_li.push(QueueStreamEntry {
          id: queue_id(entry.id),
          field_li: entry.field_li,
          deleted: false,
        });
      }
    }
    if u64::try_from(entry_li.len()).map_err(|_| Error::Corrupt)? != record.length {
      return Err(Error::Corrupt);
    }
    let group_li = record
      .group_li
      .into_iter()
      .map(|group| StreamRestoreGroup {
        name: group.name,
        last_id: queue_id(group.last_id),
        entries_read: group.entries_read,
        pending_li: group
          .pending_li
          .into_iter()
          .map(|pending| StreamRestorePending {
            id: queue_id(pending.id),
            delivery_time_ms: pending.delivery_time_ms,
            delivery_count: pending.delivery_count,
          })
          .collect(),
        consumer_li: group
          .consumer_li
          .into_iter()
          .map(|consumer| StreamRestoreConsumer {
            name: consumer.name,
            seen_time_ms: consumer.seen_time_ms,
            active_time_ms: consumer.active_time_ms,
            pel_id_li: consumer.pel_id_li.into_iter().map(queue_id).collect(),
          })
          .collect(),
      })
      .collect();
    self
      .queue
      .stream_restore_snapshot(
        key,
        StreamRestore {
          entry_li,
          length: record.length,
          last_id: queue_id(record.last_id),
          max_deleted_id: queue_id(record.max_deleted_id),
          entries_added: record.entries_added,
          group_li,
        },
      )
      .await?;
    self.apply_key_deadline(key, expire_at_ms).await
  }

  /// Applies the whole-key deadline of one installed snapshot key.
  async fn apply_key_deadline(&self, key: &[u8], expire_at_ms: Option<u64>) -> Result<()> {
    let Some(expire_at_ms) = expire_at_ms else {
      return Ok(());
    };
    let milli = i64::try_from(expire_at_ms).map_err(|_| Error::Corrupt)?;
    self.store.pexpire_at(key, milli).await?;
    Ok(())
  }

  /// Applies one decoded online write command.
  async fn apply_command(&self, write: &ReplicaWrite) -> Result<()> {
    cpu::checkpoint()?;
    if write.origin != CdcOrigin::Replica(source_tag()) {
      return Err(Error::Scope);
    }
    let arg_li = &write.arg_li;
    let name = arg_li.first().ok_or(Error::Corrupt)?;
    if name.eq_ignore_ascii_case(CMD_SELECT) {
      return self.select(arg_li);
    }
    if name.eq_ignore_ascii_case(CMD_DEL) || name.eq_ignore_ascii_case(CMD_UNLINK) {
      let key_li = arg_li.get(1..).ok_or(Error::Corrupt)?.to_vec();
      if key_li.is_empty() {
        return Err(Error::Corrupt);
      }
      self.store.del(&key_li).await?;
      return Ok(());
    }
    if name.eq_ignore_ascii_case(CMD_SET) {
      return self.set(arg_li).await;
    }
    if name.eq_ignore_ascii_case(CMD_SETRANGE) {
      let (key, offset, value) = triple_arg(arg_li)?;
      let offset = parse_u64(offset)?;
      let offset = usize::try_from(offset).map_err(|_| Error::Corrupt)?;
      self.store.set_range(key, offset, value).await?;
      return Ok(());
    }
    if name.eq_ignore_ascii_case(CMD_PEXPIREAT) {
      let (key, deadline) = pair_arg(arg_li, 1)?;
      let milli = i64::try_from(parse_u64(deadline)?).map_err(|_| Error::Corrupt)?;
      self.store.pexpire_at(key, milli).await?;
      return Ok(());
    }
    if name.eq_ignore_ascii_case(CMD_PERSIST) {
      if arg_li.len() != 2 {
        return Err(Error::Corrupt);
      }
      self.store.persist(&arg_li[1]).await?;
      return Ok(());
    }
    if name.eq_ignore_ascii_case(CMD_HSET) {
      return self.hset(arg_li).await;
    }
    if name.eq_ignore_ascii_case(CMD_HPEXPIREAT) {
      return self.hpexpire_at(arg_li).await;
    }
    if name.eq_ignore_ascii_case(CMD_HDEL) {
      let key = arg_li.get(1).ok_or(Error::Corrupt)?;
      let field_li = arg_li.get(2..).ok_or(Error::Corrupt)?.to_vec();
      if field_li.is_empty() {
        return Err(Error::Corrupt);
      }
      self.store.hdel(key, &field_li).await?;
      return Ok(());
    }
    if name.eq_ignore_ascii_case(CMD_SADD) {
      let key = arg_li.get(1).ok_or(Error::Corrupt)?;
      let member_li = arg_li.get(2..).ok_or(Error::Corrupt)?.to_vec();
      if member_li.is_empty() {
        return Err(Error::Corrupt);
      }
      self.store.sadd(key, &member_li).await?;
      return Ok(());
    }
    if name.eq_ignore_ascii_case(CMD_SREM) {
      let key = arg_li.get(1).ok_or(Error::Corrupt)?;
      let member_li = arg_li.get(2..).ok_or(Error::Corrupt)?.to_vec();
      if member_li.is_empty() {
        return Err(Error::Corrupt);
      }
      self.store.srem(key, &member_li).await?;
      return Ok(());
    }
    if name.eq_ignore_ascii_case(CMD_ZADD) {
      return self.zadd(arg_li).await;
    }
    if name.eq_ignore_ascii_case(CMD_ZREM) {
      let key = arg_li.get(1).ok_or(Error::Corrupt)?;
      let member_li = arg_li.get(2..).ok_or(Error::Corrupt)?.to_vec();
      if member_li.is_empty() {
        return Err(Error::Corrupt);
      }
      self.store.zrem(key, &member_li).await?;
      return Ok(());
    }
    if name.eq_ignore_ascii_case(CMD_RPUSH) {
      let key = arg_li.get(1).ok_or(Error::Corrupt)?;
      let item_li = arg_li.get(2..).ok_or(Error::Corrupt)?.to_vec();
      if item_li.is_empty() {
        return Err(Error::Corrupt);
      }
      self.queue.rpush(key, &item_li).await?;
      return Ok(());
    }
    if name.eq_ignore_ascii_case(CMD_LPUSH) {
      let key = arg_li.get(1).ok_or(Error::Corrupt)?;
      let item_li = arg_li.get(2..).ok_or(Error::Corrupt)?.to_vec();
      if item_li.is_empty() {
        return Err(Error::Corrupt);
      }
      self.queue.lpush(key, &item_li).await?;
      return Ok(());
    }
    if name.eq_ignore_ascii_case(CMD_XADD) {
      return self.xadd(arg_li).await;
    }
    if name.eq_ignore_ascii_case(CMD_XDEL) {
      return self.xdel(arg_li).await;
    }
    if name.eq_ignore_ascii_case(CMD_XTRIM) {
      return self.xtrim(arg_li).await;
    }
    if name.eq_ignore_ascii_case(CMD_JSON_SET) {
      return self.json_set(arg_li).await;
    }
    Err(Error::Protocol("inbound command is not a valkey write"))
  }

  /// Applies one `SET key value [NX|XX|GET|KEEPTTL] [EX|PX|EXAT|PXAT ttl]`.
  ///
  /// A primary propagates relative deadlines as `PXAT`, so every standard
  /// option form must reach the same absolute deadline on the replica.
  async fn set(&self, arg_li: &[Vec<u8>]) -> Result<()> {
    let key = arg_li.get(1).ok_or(Error::Corrupt)?;
    let value = arg_li.get(2).ok_or(Error::Corrupt)?;
    let mut cfg = SetCfg::default();
    let mut at = 3_usize;
    while let Some(option) = arg_li.get(at) {
      if option.eq_ignore_ascii_case(OPT_NX) {
        cfg.nx = true;
        at += 1;
        continue;
      }
      if option.eq_ignore_ascii_case(OPT_XX) {
        cfg.xx = true;
        at += 1;
        continue;
      }
      if option.eq_ignore_ascii_case(OPT_GET) {
        cfg.get = true;
        at += 1;
        continue;
      }
      if option.eq_ignore_ascii_case(OPT_KEEPTTL) {
        if cfg.keep_ttl {
          return Err(Error::Protocol("duplicate KEEPTTL"));
        }
        cfg.keep_ttl = true;
        at += 1;
        continue;
      }
      let expire = if option.eq_ignore_ascii_case(OPT_EX) {
        Expire::Ex(parse_u64(arg_li.get(at + 1).ok_or(Error::Corrupt)?)?)
      } else if option.eq_ignore_ascii_case(OPT_PX) {
        Expire::Px(parse_u64(arg_li.get(at + 1).ok_or(Error::Corrupt)?)?)
      } else if option.eq_ignore_ascii_case(OPT_EXAT) {
        Expire::ExAt(parse_u64(arg_li.get(at + 1).ok_or(Error::Corrupt)?)?)
      } else if option.eq_ignore_ascii_case(OPT_PXAT) {
        Expire::PxAt(parse_u64(arg_li.get(at + 1).ok_or(Error::Corrupt)?)?)
      } else {
        return Err(Error::Protocol("unsupported SET option"));
      };
      if cfg.expire.replace(expire).is_some() {
        return Err(Error::Protocol("duplicate SET expiry"));
      }
      at += 2;
    }
    if is_hll_wire(value) {
      self.store.set_hll_wire(key, value, cfg).await?;
    } else {
      self.store.set(key, value, cfg).await?;
    }
    Ok(())
  }

  /// Validates the database selector against the bound store.
  fn select(&self, arg_li: &[Vec<u8>]) -> Result<()> {
    if arg_li.len() != 2 {
      return Err(Error::Corrupt);
    }
    if parse_u64(&arg_li[1])? != self.store.db_id().get() {
      return Err(Error::Scope);
    }
    Ok(())
  }

  /// Applies one `HSET key field value ...`.
  async fn hset(&self, arg_li: &[Vec<u8>]) -> Result<()> {
    let key = arg_li.get(1).ok_or(Error::Corrupt)?;
    let rest = arg_li.get(2..).ok_or(Error::Corrupt)?;
    if rest.is_empty() || !rest.len().is_multiple_of(2) {
      return Err(Error::Corrupt);
    }
    let mut pair_li = Vec::with_capacity(rest.len() / 2);
    for pair in rest.as_chunks::<2>().0 {
      cpu::checkpoint()?;
      pair_li.push((pair[0].clone(), pair[1].clone()));
    }
    self.store.hset(key, &pair_li).await?;
    Ok(())
  }

  /// Applies one `HPEXPIREAT key ms FIELDS count field ...`.
  async fn hpexpire_at(&self, arg_li: &[Vec<u8>]) -> Result<()> {
    let key = arg_li.get(1).ok_or(Error::Corrupt)?;
    let milli = i64::try_from(parse_u64(arg_li.get(2).ok_or(Error::Corrupt)?)?)
      .map_err(|_| Error::Corrupt)?;
    if !arg_li
      .get(3)
      .is_some_and(|token| token.eq_ignore_ascii_case(FIELD_TOKEN))
    {
      return Err(Error::Protocol("HPEXPIREAT requires FIELDS"));
    }
    let cnt = usize::try_from(parse_u64(arg_li.get(4).ok_or(Error::Corrupt)?)?)
      .map_err(|_| Error::Corrupt)?;
    let field_li = arg_li.get(5..).ok_or(Error::Corrupt)?;
    if field_li.len() != cnt || field_li.is_empty() {
      return Err(Error::Corrupt);
    }
    self
      .store
      .hpexpire_at(key, field_li, milli, FieldExpireCond::Always)
      .await?;
    Ok(())
  }

  /// Applies one `ZADD key score member ...`.
  async fn zadd(&self, arg_li: &[Vec<u8>]) -> Result<()> {
    let key = arg_li.get(1).ok_or(Error::Corrupt)?;
    let rest = arg_li.get(2..).ok_or(Error::Corrupt)?;
    if rest.is_empty() || !rest.len().is_multiple_of(2) {
      return Err(Error::Corrupt);
    }
    let mut item_li = Vec::with_capacity(rest.len() / 2);
    for pair in rest.as_chunks::<2>().0 {
      cpu::checkpoint()?;
      let score = parse_score(&pair[0])?;
      item_li.push(ZItem::new(score, pair[1].clone()));
    }
    self.store.zadd(key, &item_li, ZAddCfg::default()).await?;
    Ok(())
  }

  /// Applies one `XADD key id field value ...`.
  async fn xadd(&self, arg_li: &[Vec<u8>]) -> Result<()> {
    let key = arg_li.get(1).ok_or(Error::Corrupt)?;
    let id = AddId::parse(arg_li.get(2).ok_or(Error::Corrupt)?)?;
    let field_li = arg_li.get(3..).ok_or(Error::Corrupt)?.to_vec();
    if field_li.is_empty() {
      return Err(Error::Corrupt);
    }
    let added = self
      .queue
      .xadd(key, id, &field_li, &XAddCfg::default())
      .await?;
    if added.is_none() {
      return Err(Error::Corrupt);
    }
    Ok(())
  }

  /// Applies one `XDEL key id ...`.
  async fn xdel(&self, arg_li: &[Vec<u8>]) -> Result<()> {
    let key = arg_li.get(1).ok_or(Error::Corrupt)?;
    let rest = arg_li.get(2..).ok_or(Error::Corrupt)?;
    if rest.is_empty() {
      return Err(Error::Corrupt);
    }
    let mut id_li = Vec::with_capacity(rest.len());
    for raw in rest {
      cpu::checkpoint()?;
      id_li.push(QueueStreamId::parse(raw)?);
    }
    self.queue.xdel(key, &id_li).await?;
    Ok(())
  }

  /// Applies one `XTRIM key (MAXLEN|MINID) (=|~) threshold [LIMIT count]`.
  async fn xtrim(&self, arg_li: &[Vec<u8>]) -> Result<()> {
    if arg_li.len() < 4 {
      return Err(Error::Corrupt);
    }
    let key = &arg_li[1];
    let mut approx = false;
    let mut at = 3_usize;
    if let Some(token) = arg_li.get(at) {
      if token.as_slice() == APPROX_TOKEN {
        approx = true;
        at += 1;
      } else if token.as_slice() == EXACT_TOKEN {
        at += 1;
      }
    }
    let threshold = arg_li.get(at).ok_or(Error::Corrupt)?;
    let by = if arg_li[2].eq_ignore_ascii_case(MAXLEN_TOKEN) {
      TrimBy::MaxLen(parse_u64(threshold)?)
    } else if arg_li[2].eq_ignore_ascii_case(MINID_TOKEN) {
      TrimBy::MinId(QueueStreamId::parse(threshold)?)
    } else {
      return Err(Error::Protocol("unsupported XTRIM strategy"));
    };
    at += 1;
    let mut limit = None;
    if arg_li
      .get(at)
      .is_some_and(|token| token.eq_ignore_ascii_case(LIMIT_TOKEN))
    {
      if !approx {
        return Err(Error::Protocol("XTRIM LIMIT requires approximate mode"));
      }
      let cnt = parse_u64(arg_li.get(at + 1).ok_or(Error::Corrupt)?)?;
      limit = match usize::try_from(cnt).map_err(|_| Error::Corrupt)? {
        0 => None,
        cnt => Some(cnt),
      };
      at += 2;
    }
    if at != arg_li.len() {
      return Err(Error::Protocol("unsupported XTRIM argument"));
    }
    self
      .queue
      .xtrim(key, &TrimCfg { by, approx, limit })
      .await?;
    Ok(())
  }

  /// Applies one `JSON.SET key $ text`.
  ///
  /// Trailing `NX`/`XX` or any extra argument is rejected instead of silently
  /// applying a different semantic than the primary.
  async fn json_set(&self, arg_li: &[Vec<u8>]) -> Result<()> {
    if arg_li.len() != 4 {
      return Err(Error::Protocol("JSON.SET requires exactly four arguments"));
    }
    let key = &arg_li[1];
    if arg_li[2].as_slice() != JSON_ROOT {
      return Err(Error::Protocol("JSON.SET requires the root path"));
    }
    let raw = &arg_li[3];
    let text = from_utf8(raw).map_err(|_| Error::Corrupt)?;
    let doc = JsonbDoc::from_json_str(text).map_err(|_| Error::Corrupt)?;
    let edit = self
      .store
      .json_edit(key, move |_| {
        Ok::<JsonEdit<()>, Error>(JsonEdit {
          doc: Some(doc),
          value: (),
        })
      })
      .await?;
    if edit.doc.is_none() {
      return Err(Error::Corrupt);
    }
    Ok(())
  }
}

impl<B: KvClient> InboundSink for ValkeyStoreApply<B> {
  async fn apply_snapshot(&mut self, entry: SnapshotEntry) -> Result<()> {
    if entry.db_id != self.store.db_id().get() {
      return Err(Error::Scope);
    }
    let SnapshotEntry {
      key,
      expire_at_ms,
      value,
      ..
    } = entry;
    match value {
      SnapshotValue::String(value) => self.snapshot_string(&key, value, expire_at_ms).await,
      SnapshotValue::Hash(value) => self.snapshot_hash(&key, value, expire_at_ms).await,
      SnapshotValue::Set(value) => self.snapshot_set(&key, value, expire_at_ms).await,
      SnapshotValue::ZSet(value) => self.snapshot_zset(&key, value, expire_at_ms).await,
      SnapshotValue::List(value) => self.snapshot_list(&key, value, expire_at_ms).await,
      SnapshotValue::Stream(value) => self.snapshot_stream(&key, *value, expire_at_ms).await,
    }
  }

  async fn apply_write(&mut self, write: &ReplicaWrite) -> Result<()> {
    self.apply_command(write).await
  }

  async fn begin_full_resync(&mut self, pos: ReplPos) -> Result<()> {
    self.store.flush_db().await?;
    self.queue.set_db_map(self.store.db_map_entry());
    self.checkpoint = pos;
    Ok(())
  }

  fn resume_stream(&mut self, repl_id: Option<[u8; REPL_ID_LEN]>) {
    if let Some(repl_id) = repl_id {
      self.checkpoint.repl_id = repl_id;
    }
  }

  fn advance(&mut self, offset: u64) {
    // The checkpoint only moves forward, so a replayed older offset can never
    // rewind the position a reconnect resumes from.
    self.checkpoint.offset = self.checkpoint.offset.max(offset);
  }
}

/// Converts one RDB stream identifier into the queue identifier form.
const fn queue_id(id: StreamId) -> QueueStreamId {
  QueueStreamId::new(id.ms, id.seq)
}

/// Parses one finite sorted-set score.
fn parse_score(raw: &[u8]) -> Result<f64> {
  let text = from_utf8(raw).map_err(|_| Error::Corrupt)?;
  let score = text.parse::<f64>().map_err(|_| Error::Corrupt)?;
  if score.is_nan() {
    return Err(Error::Corrupt);
  }
  Ok(score)
}

/// Two command arguments borrowed from one frame.
type ArgPair<'a> = (&'a [u8], &'a [u8]);
/// Three command arguments borrowed from one frame.
type ArgTriple<'a> = (&'a [u8], &'a [u8], &'a [u8]);

/// Splits `command key value` starting at `at`.
fn pair_arg(arg_li: &[Vec<u8>], at: usize) -> Result<ArgPair<'_>> {
  let key = arg_li.get(at).ok_or(Error::Corrupt)?;
  let value = arg_li.get(at + 1).ok_or(Error::Corrupt)?;
  if arg_li.len() != at + 2 {
    return Err(Error::Corrupt);
  }
  Ok((key, value))
}

/// Splits `command key offset value`.
fn triple_arg(arg_li: &[Vec<u8>]) -> Result<ArgTriple<'_>> {
  if arg_li.len() != 4 {
    return Err(Error::Corrupt);
  }
  Ok((&arg_li[1], &arg_li[2], &arg_li[3]))
}
