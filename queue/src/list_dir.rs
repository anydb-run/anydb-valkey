//! Paged per-chunk length directory for chunked and AutoID lists.
//!
//! Every chunk owns one bounded `SubTag::ListDir` row keyed by the list version
//! and the chunk payload itself. A local edit or an AutoID append therefore
//! reads and writes only the rows of the chunks it touches, and a single row
//! never grows with the chunk count. Directory rows preserve payload order, so
//! tail lookups scan backwards from the last row while edits touching a few
//! chunks never load the whole directory.

use std::{
  collections::{BTreeMap, BTreeSet},
  ops::Bound,
};

use anydb_base::valkey_sub_end;
use anydb_kv::{KvClient, MutationEntry};
use anydb_valkey_store::{SubTag, sub_key};
use hio::r#trait::RemoteWake;

use crate::{
  engine::{TxnCtx, ValkeyQueue},
  error::{Error, Result},
  list::ListSide,
  list_payload::{BASE_PAYLOAD_LEN, encode_payload, parse_payload, payload_base, spread_rank},
};

/// Rows read by one page of a full directory scan.
const DIR_SCAN_PAGE: u32 = 1_024;
/// Rows read by one page of a directional locate or range scan.
const DIR_SEEK_PAGE: u32 = 64;
/// Encoded width of one directory row count.
const DIR_COUNT_LEN: usize = 4;

/// Incremental directory state of one list version.
///
/// A fully loaded directory keeps every entry in `map`; a lazy edit starts
/// empty and records only its touched payloads in `map` and `dirty`. The store
/// writes or deletes exactly the dirty rows, so unaffected directory rows are
/// never read or rewritten.
#[derive(Debug, Clone, Default)]
pub(crate) struct ListDir {
  map: BTreeMap<Vec<u8>, usize>,
  dirty: BTreeSet<Vec<u8>>,
  full: bool,
}

impl ListDir {
  /// Builds an empty lazy directory.
  pub(crate) fn new() -> Self {
    Self::default()
  }

  /// Whether the directory changed since it was last persisted.
  pub(crate) fn is_dirty(&self) -> bool {
    !self.dirty.is_empty()
  }

  /// Clears the dirty set after one persisted write.
  pub(crate) fn clear_dirty(&mut self) {
    self.dirty.clear();
  }

  /// Inserts or updates one chunk entry.
  pub(crate) fn insert(&mut self, payload: &[u8], item_cnt: usize) {
    if item_cnt == 0 {
      self.remove(payload);
      return;
    }
    let prev = self.map.insert(payload.to_vec(), item_cnt);
    if prev != Some(item_cnt) || self.dirty.contains(payload) {
      self.dirty.insert(payload.to_vec());
    }
  }

  /// Seeds one persisted entry into the lazy overlay without marking it dirty.
  pub(crate) fn seed(&mut self, payload: &[u8], item_cnt: usize) {
    self.map.insert(payload.to_vec(), item_cnt);
  }

  /// Deletes one chunk entry.
  pub(crate) fn remove(&mut self, payload: &[u8]) {
    self.map.remove(payload);
    self.dirty.insert(payload.to_vec());
  }

  /// Ordered entries of a fully loaded directory.
  pub(crate) fn entry(&self) -> impl Iterator<Item = (&Vec<u8>, usize)> {
    self.map.iter().map(|(payload, cnt)| (payload, *cnt))
  }

  /// Total element count of a fully loaded directory.
  pub(crate) fn total(&self) -> Result<usize> {
    let mut total = 0_usize;
    for cnt in self.map.values() {
      total = total.checked_add(*cnt).ok_or(Error::CorruptList)?;
    }
    Ok(total)
  }

  /// Validates that a fully loaded directory covers `len` exactly.
  pub(crate) fn matches_len(&self, len: usize) -> Result<bool> {
    Ok(self.total()? == len)
  }
}

/// Validates the chunk payload of one directory row key payload.
fn row_chunk_payload(row_payload: &[u8]) -> Result<Vec<u8>> {
  if row_payload.is_empty() {
    return Err(Error::CorruptList);
  }
  parse_payload(row_payload)?;
  Ok(row_payload.to_vec())
}

/// Encodes one directory count value.
fn encode_count(item_cnt: usize) -> Result<Vec<u8>> {
  if item_cnt == 0 {
    return Err(Error::CorruptList);
  }
  let cnt = u32::try_from(item_cnt).map_err(|_| Error::CorruptList)?;
  Ok(cnt.to_be_bytes().to_vec())
}

/// Decodes one directory count value.
fn decode_count(raw: &[u8]) -> Result<usize> {
  let arr: [u8; DIR_COUNT_LEN] = raw.try_into().map_err(|_| Error::CorruptList)?;
  let cnt = u32::from_be_bytes(arr);
  if cnt == 0 {
    return Err(Error::CorruptList);
  }
  usize::try_from(cnt).map_err(|_| Error::CorruptList)
}

/// Exclusive upper key of one payload prefix inside a key family.
fn prefix_end(mut prefix: Vec<u8>) -> Vec<u8> {
  while let Some(last) = prefix.pop() {
    if last != 0xFF {
      prefix.push(last + 1);
      return prefix;
    }
  }
  prefix
}

impl<B: KvClient + 'static, W: RemoteWake> ValkeyQueue<B, W> {
  /// Logical key of one directory row carrying `chunk_payload`.
  pub(crate) fn list_dir_key(&self, version: u64, chunk_payload: &[u8]) -> Vec<u8> {
    sub_key(
      self.org_id(),
      self.phys_db(),
      version,
      SubTag::ListDir,
      chunk_payload,
    )
  }

  /// Inclusive start key of the directory rows of one version.
  pub(crate) fn list_dir_start(&self, version: u64) -> Vec<u8> {
    sub_key(self.org_id(), self.phys_db(), version, SubTag::ListDir, b"")
  }

  /// Exclusive end key of the directory rows of one version.
  pub(crate) fn list_dir_end(&self, version: u64) -> Vec<u8> {
    valkey_sub_end(
      self.phys_db().to_head(self.org_id()),
      version,
      SubTag::ListDir.tag(),
    )
  }

  /// Reads one page of directory entries in payload order.
  pub(crate) async fn list_dir_page(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    forward: bool,
    cursor: &mut Vec<u8>,
    limit: u32,
  ) -> Result<Vec<(Vec<u8>, usize)>> {
    let start = self.list_dir_start(version);
    let end = self.list_dir_end(version);
    let pair_li = if forward {
      self
        .store
        .view_scan(&ctx.view(), cursor, &end, limit)
        .await?
    } else {
      self
        .store
        .view_scan_reverse(&ctx.view(), &start, cursor, limit)
        .await?
    };
    let family = sub_key(self.org_id(), self.phys_db(), version, SubTag::ListDir, b"");
    let mut out = Vec::with_capacity(pair_li.len());
    for (row_key, raw) in pair_li {
      let row_payload = row_key
        .strip_prefix(family.as_slice())
        .ok_or(Error::CorruptList)?;
      let chunk_payload = row_chunk_payload(row_payload)?;
      let cnt = decode_count(&raw)?;
      if forward {
        *cursor = row_key;
        cursor.push(0);
      } else {
        *cursor = row_key;
      }
      out.push((chunk_payload, cnt));
    }
    Ok(out)
  }

  /// Loads the complete directory of one list version.
  pub(crate) async fn list_dir_load(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
  ) -> Result<ListDir> {
    let mut dir = ListDir::new();
    dir.full = true;
    let mut cursor = self.list_dir_start(version);
    loop {
      let page = self
        .list_dir_page(ctx, version, true, &mut cursor, DIR_SCAN_PAGE)
        .await?;
      let page_len = page.len();
      for (payload, cnt) in page {
        dir.map.insert(payload, cnt);
      }
      if page_len < DIR_SCAN_PAGE as usize {
        break;
      }
    }
    Ok(dir)
  }

  /// Persists every dirty entry of one directory as its own bounded row.
  pub(crate) fn list_dir_store(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    dir: &mut ListDir,
  ) -> Result<()> {
    if !dir.is_dirty() {
      return Ok(());
    }
    let dirty_li: Vec<Vec<u8>> = dir.dirty.iter().cloned().collect();
    for payload in dirty_li {
      let key = self.list_dir_key(version, &payload);
      match dir.map.get(&payload) {
        Some(item_cnt) => {
          let raw = encode_count(*item_cnt)?;
          ctx.mutation_li.push(MutationEntry::put(&key, &raw));
        }
        None => ctx.mutation_li.push(MutationEntry::delete(&key)),
      }
    }
    dir.clear_dirty();
    Ok(())
  }

  /// Writes one directory row directly inside the current transaction.
  pub(crate) fn list_dir_write_entry(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    payload: &[u8],
    item_cnt: usize,
  ) -> Result<()> {
    let key = self.list_dir_key(version, payload);
    let raw = encode_count(item_cnt)?;
    ctx.mutation_li.push(MutationEntry::put(&key, &raw));
    Ok(())
  }

  /// Reads one directory entry directly from the store snapshot.
  pub(crate) async fn list_dir_get(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    payload: &[u8],
  ) -> Result<Option<usize>> {
    let key = self.list_dir_key(version, payload);
    let mut value_li = self.store.view_get_li(&ctx.view(), vec![key]).await?;
    match value_li.pop().flatten() {
      Some(raw) => decode_count(&raw).map(Some),
      None => Ok(None),
    }
  }

  /// Reads one directory entry considering the pending overlay of `dir`.
  pub(crate) async fn list_dir_get_effective(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    dir: &ListDir,
    payload: &[u8],
  ) -> Result<Option<usize>> {
    if let Some(cnt) = dir.map.get(payload) {
      return Ok(Some(*cnt));
    }
    if dir.dirty.contains(payload) {
      return Ok(None);
    }
    self.list_dir_get(ctx, version, payload).await
  }

  /// Returns the chunk payload immediately after `payload`.
  pub(crate) async fn list_dir_next_payload(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    payload: &[u8],
  ) -> Result<Option<Vec<u8>>> {
    let mut cursor = self.list_dir_key(version, payload);
    cursor.push(0);
    let page = self
      .list_dir_page(ctx, version, true, &mut cursor, 1)
      .await?;
    Ok(page.into_iter().next().map(|(next, _)| next))
  }

  /// Returns the effective next chunk payload considering `dir`.
  pub(crate) async fn list_dir_next_effective(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    dir: &ListDir,
    payload: &[u8],
  ) -> Result<Option<Vec<u8>>> {
    if dir.full {
      return Ok(
        dir
          .map
          .range((Bound::Excluded(payload.to_vec()), Bound::Unbounded))
          .next()
          .map(|(next, _)| next.clone()),
      );
    }
    let mut best = dir
      .map
      .range((Bound::Excluded(payload.to_vec()), Bound::Unbounded))
      .next()
      .map(|(next, _)| next.clone());
    let mut after = payload.to_vec();
    loop {
      let Some(next) = self.list_dir_next_payload(ctx, version, &after).await? else {
        break;
      };
      if dir.dirty.contains(&next) && !dir.map.contains_key(&next) {
        after = next;
        continue;
      }
      if best.as_ref().is_none_or(|current| next < *current) {
        best = Some(next);
      }
      break;
    }
    Ok(best)
  }

  /// Collects every chunk entry sharing one base sequence, including overlay.
  pub(crate) async fn list_dir_base_group(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    dir: &ListDir,
    base: i64,
  ) -> Result<Vec<(Vec<u8>, usize)>> {
    let mut map: BTreeMap<Vec<u8>, usize> = BTreeMap::new();
    if dir.full {
      for (payload, cnt) in dir.entry() {
        if payload_base(payload)? == base {
          map.insert(payload.clone(), cnt);
        }
      }
      return Ok(map.into_iter().collect());
    }
    let start_key = sub_key(
      self.org_id(),
      self.phys_db(),
      version,
      SubTag::ListDir,
      &encode_payload(base, 0)?[..BASE_PAYLOAD_LEN],
    );
    let end_key = prefix_end(start_key.clone());
    let mut cursor = start_key;
    loop {
      let pair_li = self
        .store
        .view_scan(&ctx.view(), &cursor, &end_key, DIR_SCAN_PAGE)
        .await?;
      let Some((last_key, _)) = pair_li.last() else {
        break;
      };
      let next_cursor = {
        let mut next = last_key.clone();
        next.push(0);
        next
      };
      let page_len = pair_li.len();
      for (row_key, raw) in pair_li {
        let family = sub_key(self.org_id(), self.phys_db(), version, SubTag::ListDir, b"");
        let row_payload = row_key
          .strip_prefix(family.as_slice())
          .ok_or(Error::CorruptList)?;
        let payload = row_chunk_payload(row_payload)?;
        let cnt = decode_count(&raw)?;
        map.insert(payload, cnt);
      }
      cursor = next_cursor;
      if page_len < DIR_SCAN_PAGE as usize {
        break;
      }
    }
    for payload in &dir.dirty {
      if payload_base(payload)? != base {
        continue;
      }
      match dir.map.get(payload) {
        Some(cnt) => {
          map.insert(payload.clone(), *cnt);
        }
        None => {
          map.remove(payload);
        }
      }
    }
    Ok(map.into_iter().collect())
  }

  /// Returns the first or last chunk payload of one version.
  pub(crate) async fn list_dir_boundary_payload(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    side: ListSide,
  ) -> Result<Option<Vec<u8>>> {
    let forward = side.is_left();
    let mut cursor = if forward {
      self.list_dir_start(version)
    } else {
      self.list_dir_end(version)
    };
    let page = self
      .list_dir_page(ctx, version, forward, &mut cursor, 1)
      .await?;
    Ok(page.into_iter().next().map(|(payload, _)| payload))
  }

  /// Locates one logical index as `(payload, offset, chunk item count)`.
  pub(crate) async fn list_dir_locate(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    len: usize,
    index: usize,
  ) -> Result<(Vec<u8>, usize, usize)> {
    if index >= len {
      return Err(Error::BadIndex);
    }
    if index.saturating_mul(2) < len {
      let mut cursor = self.list_dir_start(version);
      let mut pos = 0_usize;
      loop {
        let page = self
          .list_dir_page(ctx, version, true, &mut cursor, DIR_SEEK_PAGE)
          .await?;
        let page_len = page.len();
        for (payload, cnt) in page {
          let end = pos.checked_add(cnt).ok_or(Error::CorruptList)?;
          if index < end {
            return Ok((payload, index - pos, cnt));
          }
          pos = end;
        }
        if page_len < DIR_SEEK_PAGE as usize {
          return Err(Error::CorruptList);
        }
      }
    }
    let mut cursor = self.list_dir_end(version);
    let mut tail = len;
    loop {
      let page = self
        .list_dir_page(ctx, version, false, &mut cursor, DIR_SEEK_PAGE)
        .await?;
      let page_len = page.len();
      for (payload, cnt) in page {
        let start = tail.checked_sub(cnt).ok_or(Error::CorruptList)?;
        if index >= start {
          return Ok((payload, index - start, cnt));
        }
        tail = start;
      }
      if page_len < DIR_SEEK_PAGE as usize {
        return Err(Error::CorruptList);
      }
    }
  }

  /// Collects directory entries overlapping `[begin, end)` in logical order.
  pub(crate) async fn list_dir_range_entry(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    len: usize,
    begin: usize,
    end: usize,
  ) -> Result<Vec<(Vec<u8>, usize, usize, usize)>> {
    if begin >= end {
      return Ok(Vec::new());
    }
    let mut out = Vec::new();
    if end.saturating_mul(2) <= len {
      let mut cursor = self.list_dir_start(version);
      let mut pos = 0_usize;
      let mut done = false;
      while !done {
        let page = self
          .list_dir_page(ctx, version, true, &mut cursor, DIR_SEEK_PAGE)
          .await?;
        let page_len = page.len();
        for (payload, cnt) in page {
          let chunk_start = pos;
          let chunk_end = pos.checked_add(cnt).ok_or(Error::CorruptList)?;
          pos = chunk_end;
          if chunk_end <= begin {
            continue;
          }
          if chunk_start >= end {
            done = true;
            break;
          }
          let skip = begin.saturating_sub(chunk_start);
          let take = end.min(chunk_end).saturating_sub(begin.max(chunk_start));
          out.push((payload, skip, take, cnt));
          if chunk_end >= end {
            done = true;
            break;
          }
        }
        if !done && page_len < DIR_SEEK_PAGE as usize {
          return Err(Error::CorruptList);
        }
      }
      return Ok(out);
    }
    let mut cursor = self.list_dir_end(version);
    let mut tail = len;
    let mut done = false;
    while !done {
      let page = self
        .list_dir_page(ctx, version, false, &mut cursor, DIR_SEEK_PAGE)
        .await?;
      let page_len = page.len();
      for (payload, cnt) in page {
        let chunk_end = tail;
        let chunk_start = tail.checked_sub(cnt).ok_or(Error::CorruptList)?;
        tail = chunk_start;
        if chunk_start >= end {
          continue;
        }
        if chunk_end <= begin {
          done = true;
          break;
        }
        let skip = begin.saturating_sub(chunk_start);
        let take = end.min(chunk_end).saturating_sub(begin.max(chunk_start));
        out.push((payload, skip, take, cnt));
        if chunk_start <= begin {
          done = true;
          break;
        }
      }
      if !done && page_len < DIR_SEEK_PAGE as usize {
        return Err(Error::CorruptList);
      }
    }
    if tail > begin {
      return Err(Error::CorruptList);
    }
    out.reverse();
    Ok(out)
  }

  /// Re-spaces every chunk sharing the base sequence of `target`.
  ///
  /// Returns the payload `target` moved to. The caller writes the target chunk
  /// under its new payload and persists `dir`.
  pub(crate) async fn list_chunk_rebalance_base(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    dir: &mut ListDir,
    target: &[u8],
  ) -> Result<Vec<u8>> {
    let (base, _) = parse_payload(target)?;
    let old_li = self.list_dir_base_group(ctx, version, dir, base).await?;
    if !old_li
      .iter()
      .any(|(payload, _)| payload.as_slice() == target)
    {
      return Err(Error::CorruptList);
    }
    let new_payload_li = assign_payload(base, &old_li)?;
    let target_new = old_li
      .iter()
      .zip(new_payload_li.iter())
      .find_map(|((old, _), new)| (old.as_slice() == target).then_some(new.clone()))
      .ok_or(Error::CorruptList)?;
    let mut move_li = Vec::with_capacity(old_li.len());
    for ((old, cnt), new) in old_li.iter().zip(new_payload_li.iter()) {
      if old == new || old.as_slice() == target {
        continue;
      }
      let chunk = self
        .list_chunk_read(ctx, version, old)
        .await?
        .ok_or(Error::CorruptList)?;
      move_li.push((old.clone(), new.clone(), chunk, *cnt));
    }
    for ((old, _), new) in old_li.iter().zip(new_payload_li.iter()) {
      if old == new {
        continue;
      }
      self.list_chunk_delete(ctx, version, old);
      dir.remove(old);
    }
    for (_, new, chunk, cnt) in move_li {
      self.list_chunk_write(ctx, version, &new, &chunk)?;
      dir.insert(&new, cnt);
    }
    Ok(target_new)
  }
}

/// Assigns fresh distinct sorted payloads for one base sequence group.
fn assign_payload(base: i64, old_li: &[(Vec<u8>, usize)]) -> Result<Vec<Vec<u8>>> {
  let old_set: BTreeSet<Vec<u8>> = old_li.iter().map(|(payload, _)| payload.clone()).collect();
  let cnt = old_li.len();
  let mut out = Vec::with_capacity(cnt);
  let mut used = BTreeSet::new();
  let mut prev_rank = 0_u64;
  for idx in 0..cnt {
    let mut rank = spread_rank(idx, cnt)?;
    if rank <= prev_rank {
      rank = prev_rank.checked_add(1).ok_or(Error::CorruptList)?;
    }
    loop {
      if rank <= prev_rank || rank == u64::MAX {
        return Err(Error::CorruptList);
      }
      let payload = encode_payload(base, rank)?;
      let collides_other =
        old_set.contains(&payload) && old_li.get(idx).is_some_and(|(old, _)| old != &payload);
      if !used.contains(&payload) && !collides_other {
        used.insert(payload.clone());
        out.push(payload);
        prev_rank = rank;
        break;
      }
      rank = rank.checked_add(1).ok_or(Error::CorruptList)?;
    }
  }
  Ok(out)
}
