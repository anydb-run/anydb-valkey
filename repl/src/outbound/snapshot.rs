//! Bounded store snapshot cursor feeding an outbound RDB transfer.
//!
//! The cursor scans the metadata interval of one physical database page by
//! page, so it never materializes the whole database. Each returned
//! [`SnapshotEntry`] carries the body of exactly one key; list and stream
//! bodies are read from the queue engine that shares the same scope.

use std::{collections::BTreeMap, rc::Rc};

use anydb_base::{DatabaseId, JsonbDoc, OrgId, tso_physical_ms};
use anydb_kv::{KvClient, ReadMode};
use anydb_valkey_queue::{ValkeyQueue, decode_inline_item_li, decode_list_chunk};
use anydb_valkey_store::{
  JSON_ENC_CHUNKED, JSON_ROW_BLOB_PREFIX, JSON_ROW_MEMBER_PREFIX, JsonLayout, LIST_ENC_AUTOID,
  LIST_ENC_CHUNKED, PhysDb, ReadTsGuard, STRING_CHUNK_BYTES, SubTag, ValkeyMeta, ValkeyStore,
  ValkeyType, View, ZItem, decode_meta, hash_data_end, json_layout_of, meta_db_end, meta_db_prefix,
  parse_meta_key, sub_key,
};

use super::snapshot_seed::{
  RawChunkMap, SnapshotJsonSeed, SnapshotListSeed, snapshot_json_seed_put, snapshot_seed_begin,
  snapshot_seed_end, snapshot_seed_put,
};
use crate::{
  error::{Error, Result},
  rdb::{
    HashField, SnapshotEntry, SnapshotValue, StreamRecord, ZSetItem, json_envelope,
    stream_record_of,
  },
};

/// Rows read by one metadata page.
pub const SNAPSHOT_PAGE_CNT: u32 = 256;

/// Metadata row waiting to be materialized into one snapshot entry.
#[derive(Debug)]
struct PendingKey {
  key: Vec<u8>,
  meta: ValkeyMeta,
}

/// Page-scanned snapshot cursor over one physical database.
pub struct StoreSnapshotCursor<B: KvClient + 'static> {
  store: Rc<ValkeyStore<B>>,
  queue: Rc<ValkeyQueue<B>>,
  view: View<'static, B>,
  org_id: OrgId,
  db_id: DatabaseId,
  phys_db: PhysDb,
  begin: Vec<u8>,
  end: Vec<u8>,
  pending_li: Vec<PendingKey>,
  index: usize,
  done: bool,
  page_cnt: u32,
  now_ms: u64,
  snapshot_ts: u64,
  generation_id: u64,
  _read_guard: Option<ReadTsGuard>,
}

impl<B: KvClient + 'static> Drop for StoreSnapshotCursor<B> {
  fn drop(&mut self) {
    snapshot_seed_end(self.generation_id);
  }
}

impl<B: KvClient + 'static> StoreSnapshotCursor<B> {
  /// Opens a cursor pinned at `snapshot_ts`.
  ///
  /// # Errors
  ///
  /// Rejects a zero page bound and a queue or store describing another scope.
  pub fn open_at(
    store: Rc<ValkeyStore<B>>,
    queue: Rc<ValkeyQueue<B>>,
    page_cnt: u32,
    snapshot_ts: u64,
  ) -> Result<Self> {
    if page_cnt == 0 {
      return Err(Error::Protocol("snapshot page bound is zero"));
    }
    if store.org_id() != queue.org_id()
      || store.db_id() != queue.db_id()
      || store.phys_db() != queue.phys_db()
    {
      return Err(Error::Scope);
    }
    let org_id = store.org_id();
    let phys_db = store.phys_db();
    let db_id = store.db_id();
    let read_guard = store.pin_active_read(snapshot_ts);
    let generation_id = snapshot_seed_begin(org_id.get(), db_id.get(), phys_db, snapshot_ts);
    Ok(Self {
      begin: meta_db_prefix(org_id, phys_db),
      end: meta_db_end(org_id, phys_db),
      store,
      queue,
      view: View::Snapshot {
        ts: snapshot_ts,
        mode: ReadMode::Leader,
      },
      org_id,
      db_id,
      phys_db,
      pending_li: Vec::new(),
      index: 0,
      done: false,
      page_cnt,
      now_ms: tso_physical_ms(snapshot_ts),
      snapshot_ts,
      generation_id,
      _read_guard: read_guard,
    })
  }

  /// Returns the next live key of the scanned database.
  ///
  /// # Errors
  ///
  /// Forwards a storage read failure and rejects a row outside the bound scope.
  pub async fn next_entry(&mut self) -> Result<Option<SnapshotEntry>> {
    loop {
      if self.index < self.pending_li.len() {
        let pending = &self.pending_li[self.index];
        let key = pending.key.clone();
        let meta = pending.meta.clone();
        self.index += 1;
        if meta.expire_at_ms != 0 && meta.expire_at_ms <= self.now_ms {
          continue;
        }
        if let Some(entry) = self.load(&key, &meta).await? {
          return Ok(Some(entry));
        }
        continue;
      }
      if self.done {
        return Ok(None);
      }
      self.fill().await?;
    }
  }

  /// Scans the next metadata page.
  async fn fill(&mut self) -> Result<()> {
    let row_li = self
      .store
      .view_scan(&self.view, &self.begin, &self.end, self.page_cnt)
      .await?;
    self.pending_li.clear();
    self.index = 0;
    if row_li.is_empty() {
      self.done = true;
      return Ok(());
    }
    let last_key = row_li
      .last()
      .map(|(key, _)| key.clone())
      .ok_or(Error::Corrupt)?;
    self.begin = last_key;
    self.begin.push(0);
    for (raw_key, raw_meta) in row_li {
      let Some(parsed) = parse_meta_key(&raw_key) else {
        return Err(Error::Protocol("snapshot scan met a foreign key"));
      };
      if parsed.org_id != self.org_id || parsed.phys_db != self.phys_db {
        return Err(Error::Scope);
      }
      let meta = decode_meta(&raw_meta)?;
      self.pending_li.push(PendingKey {
        key: parsed.key.to_vec(),
        meta,
      });
    }
    Ok(())
  }

  /// Loads the body of one key strictly at `self.view`.
  async fn load(&self, key: &[u8], meta: &ValkeyMeta) -> Result<Option<SnapshotEntry>> {
    let value = match meta.kind {
      ValkeyType::String => {
        SnapshotValue::String(self.store.read_value_view(&self.view, meta).await?)
      }
      ValkeyType::Hash => {
        let field_li = self.load_hash(meta).await?;
        if field_li.is_empty() {
          return Ok(None);
        }
        SnapshotValue::Hash(field_li)
      }
      ValkeyType::Set => SnapshotValue::Set(self.store.set_snapshot_at(&self.view, meta).await?),
      ValkeyType::ZSet => SnapshotValue::ZSet(self.load_zset(meta).await?),
      ValkeyType::List => SnapshotValue::List(self.load_list(key, meta).await?),
      ValkeyType::Stream => SnapshotValue::Stream(Box::new(self.load_stream(meta).await?)),
      ValkeyType::Hll => SnapshotValue::String(self.store.hll_wire_view(meta)?),
      ValkeyType::Json => {
        let doc = self.store.json_doc_view(&self.view, meta).await?;
        if meta.encoding_tag() == JSON_ENC_CHUNKED {
          self.seed_json(key, meta, &doc)?;
        }
        SnapshotValue::String(json_envelope(doc.as_bytes()))
      }
    };
    Ok(Some(SnapshotEntry {
      db_id: self.db_id.get(),
      key: key.to_vec(),
      expire_at_ms: (meta.expire_at_ms != 0).then_some(meta.expire_at_ms),
      value,
    }))
  }

  /// Registers one external JSON document as the encoder row baseline of this
  /// snapshot generation.
  fn seed_json(&self, key: &[u8], meta: &ValkeyMeta, doc: &JsonbDoc) -> Result<()> {
    let layout = json_layout_of(meta).map_err(|_| Error::Corrupt)?;
    let mut row_map = BTreeMap::new();
    match layout {
      JsonLayout::Object { member_cnt } => {
        let view = doc.as_ref();
        let cnt = usize::try_from(member_cnt).map_err(|_| Error::Corrupt)?;
        let mut buf = Vec::new();
        for idx in 0..cnt {
          let (name, value) = view.object_pair(idx).ok_or(Error::Corrupt)?;
          buf.clear();
          value.write_root_bin(&mut buf);
          let mut payload = Vec::with_capacity(1 + name.len());
          payload.push(JSON_ROW_MEMBER_PREFIX);
          payload.extend_from_slice(name.as_bytes());
          row_map.insert(payload, buf.clone());
        }
      }
      JsonLayout::Blob => {
        for (idx, chunk) in doc.as_bytes().chunks(STRING_CHUNK_BYTES).enumerate() {
          let idx = u32::try_from(idx).map_err(|_| Error::Corrupt)?;
          let mut payload = Vec::with_capacity(5);
          payload.push(JSON_ROW_BLOB_PREFIX);
          payload.extend_from_slice(&idx.to_be_bytes());
          row_map.insert(payload, chunk.to_vec());
        }
      }
    }
    let seed = SnapshotJsonSeed::new(
      key.to_vec(),
      meta.version,
      self.snapshot_ts,
      layout,
      row_map,
    );
    snapshot_json_seed_put(self.generation_id, seed);
    Ok(())
  }

  /// Reads one list body and registers its chunked or AutoID content as the
  /// encoder baseline of this snapshot generation.
  async fn load_list(&self, key: &[u8], meta: &ValkeyMeta) -> Result<Vec<Vec<u8>>> {
    match meta.encoding_tag() {
      LIST_ENC_CHUNKED | LIST_ENC_AUTOID => {
        let (raw_chunk_map, item_li, total) = self.load_list_chunk(meta.version).await?;
        if meta.encoding_tag() == LIST_ENC_CHUNKED
          && meta.exact_len > 0
          && i64::try_from(total).map_err(|_| Error::Corrupt)? != meta.exact_len
        {
          return Err(Error::Corrupt);
        }
        let seed =
          SnapshotListSeed::new(key.to_vec(), meta.version, self.snapshot_ts, raw_chunk_map);
        snapshot_seed_put(self.generation_id, seed);
        Ok(item_li)
      }
      _ => decode_inline_item_li(&meta.ext_header).map_err(Error::Queue),
    }
  }

  /// Reads the ordered chunk rows of one list version at the snapshot view.
  ///
  /// The decoded elements become the snapshot body and the encoded row bytes
  /// become the shared seed, so the snapshot pass never clones the element
  /// vector a second time to flatten the chunks.
  async fn load_list_chunk(&self, version: u64) -> Result<(RawChunkMap, Vec<Vec<u8>>, usize)> {
    let prefix = sub_key(self.org_id, self.phys_db, version, SubTag::Data, b"");
    let end = hash_data_end(self.org_id, self.phys_db, version);
    let mut cursor = prefix.clone();
    let mut raw_chunk_map: RawChunkMap = BTreeMap::new();
    let mut item_li = Vec::new();
    let mut total = 0_usize;
    loop {
      let pair_li = self
        .store
        .view_scan(&self.view, &cursor, &end, self.page_cnt)
        .await?;
      let Some((last_key, _)) = pair_li.last() else {
        break;
      };
      let next_cursor = last_key.clone();
      for (row_key, raw) in pair_li {
        let payload = row_key
          .strip_prefix(prefix.as_slice())
          .ok_or(Error::Corrupt)?
          .to_vec();
        let chunk = decode_list_chunk(&raw)?;
        let chunk_item_li: Vec<Vec<u8>> = chunk.item_li.into_iter().collect();
        total = total
          .checked_add(chunk_item_li.len())
          .ok_or(Error::Corrupt)?;
        item_li.extend(chunk_item_li);
        raw_chunk_map.insert(payload, raw);
      }
      cursor = next_cursor;
      cursor.push(0);
    }
    Ok((raw_chunk_map, item_li, total))
  }

  /// Reads one hash body with its absolute field deadlines strictly at `self.view`.
  async fn load_hash(&self, meta: &ValkeyMeta) -> Result<Vec<HashField>> {
    let field_li = self
      .store
      .hash_snapshot_at(&self.view, meta, self.now_ms)
      .await?;
    Ok(
      field_li
        .into_iter()
        .map(|field| HashField {
          field: field.field,
          value: field.value,
          expire_at_ms: (field.expire_at_ms != 0).then_some(field.expire_at_ms),
        })
        .collect(),
    )
  }

  /// Reads one sorted-set body in ascending score order strictly at `self.view`.
  async fn load_zset(&self, meta: &ValkeyMeta) -> Result<Vec<ZSetItem>> {
    let item_li: Vec<ZItem> = self.store.zset_snapshot_at(&self.view, meta).await?;
    Ok(
      item_li
        .into_iter()
        .map(|item| ZSetItem {
          member: item.member,
          score: item.score,
        })
        .collect(),
    )
  }

  /// Reads one stream body with its groups, consumers and pending entries strictly at `self.view`.
  async fn load_stream(&self, meta: &ValkeyMeta) -> Result<StreamRecord> {
    let snap = self.queue.stream_snapshot_at(&self.view, meta).await?;
    stream_record_of(&snap)
  }
}
