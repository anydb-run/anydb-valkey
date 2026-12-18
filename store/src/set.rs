//! Valkey Set layout, inline promotion and shared physical access helpers.
//!
//! A small set keeps every member inside [`ValkeyMeta::ext_header`], so a full
//! read costs one metadata `Get`. A larger set promotes once to one
//! `SubTag::Data` membership row per member (storing the dense 8-byte position
//! inside its hash slot), one `SubTag::Index` reverse row mapping
//! `(slot, pos) -> member`, and per-slot exact cardinality rows at `I\xFF{slot}`.
//! Sampling reads the 64 exact slot lengths in one batch, assigns uniform global
//! sequence numbers across non-empty slots, and batch-fetches the reverse rows.
//! The total cardinality stays inline in `ValkeyMeta::exact_len` until a writer
//! conflict or the split threshold lazily promotes it to 64 `SubTag::Counter`
//! shards.

use anydb_base::WireReader;
use anydb_kv::{KvClient, MutationEntry, TiKvTxn};
use ihash::HashSet;

use crate::{
  CounterDelta, Error, Result, ValkeyMeta, ValkeyStore, ValkeyType,
  key::{
    COUNTER_SHARD_CNT, INLINE_MAX_ITEMS, PROBE_BYTE_MAX, PROBE_ROW_MAX, counter_shard_of,
    counter_slot_key, set_data_end, set_data_key, set_data_start, set_index_key, set_slot_len_key,
  },
  store::View,
  store_ctx::{ExpiredLi, MetaDst},
};

/// Encoding tag of an inline set.
pub const SET_ENC_INLINE: u8 = 0;
/// Encoding tag of an externally stored set.
pub const SET_ENC_EXTERNAL: u8 = 1;
/// Rows read by one page of a full set sweep.
pub(crate) const SET_SWEEP_PAGE: u32 = 1_024;
/// Fixed per-key overhead charged against a probe byte budget.
const SET_KEY_OVERHEAD: usize = 64;
/// Fixed byte overhead of an inline member list header.
pub(crate) const SET_INLINE_LIST_OVERHEAD: usize = 2;
/// Fixed byte overhead of one inline member entry.
pub(crate) const SET_INLINE_ITEM_OVERHEAD: usize = 2;

/// One prepared set used for membership probing.
pub(crate) struct SetProbe {
  /// Metadata of the probed set.
  meta: ValkeyMeta,
  /// Sorted inline members when the set is stored inline.
  inline_li: Option<Vec<Vec<u8>>>,
}

/// Cursor over the members of one set in bounded pages.
pub(crate) struct SetMemberCursor {
  /// Inline members sorted in key order, empty for external sets.
  inline_li: Vec<Vec<u8>>,
  /// Next unread inline member.
  inline_pos: usize,
  /// Whether the set body lives inline in the metadata row.
  inline_mode: bool,
  /// Inclusive start of the data row range.
  prefix: Vec<u8>,
  /// Exclusive end of the data row range.
  end: Vec<u8>,
  /// Next data row key to examine.
  next: Vec<u8>,
  /// Whether every member was already returned.
  exhausted: bool,
}

/// Serialized byte count of the inline member sequence carried in `ext_header`.
///
/// Saturating arithmetic keeps an oversized member on the external path
/// instead of failing the whole command.
pub(crate) fn set_inline_encoded_len(member_li: &[Vec<u8>]) -> usize {
  let mut len = SET_INLINE_LIST_OVERHEAD;
  for member in member_li {
    len = len
      .saturating_add(SET_INLINE_ITEM_OVERHEAD)
      .saturating_add(member.len());
  }
  len
}

/// Whether one set still fits inline.
///
/// Both the item cap and the serialized `ext_header` byte cap must hold. The
/// member length is compared as a `usize` before any `u16` cast, so a member
/// larger than the container inline cap promotes to an external row instead
/// of failing.
pub(crate) fn set_inline_fits(member_li: &[Vec<u8>], inline_max: usize) -> bool {
  member_li.len() <= INLINE_MAX_ITEMS && set_inline_encoded_len(member_li) <= inline_max
}

/// Encodes the inline member sequence carried inside `ext_header`.
///
/// Only called once [`set_inline_fits`] returned `true`, so every length is at
/// most [`crate::CONTAINER_INLINE_MAX_BYTES`] and fits a `u16`.
pub(crate) fn set_inline_encode(member_li: &[Vec<u8>]) -> Result<Vec<u8>> {
  let cnt = u16::try_from(member_li.len()).map_err(|_| Error::TooLarge)?;
  let mut out = Vec::with_capacity(set_inline_encoded_len(member_li));
  out.extend_from_slice(&cnt.to_be_bytes());
  for member in member_li {
    let len = u16::try_from(member.len()).map_err(|_| Error::TooLarge)?;
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(member);
  }
  Ok(out)
}

/// Decodes an inline member sequence produced by [`set_inline_encode`].
pub fn set_inline_decode(raw: &[u8]) -> Result<Vec<Vec<u8>>> {
  if raw.is_empty() {
    return Ok(Vec::new());
  }
  let mut reader = WireReader::new(raw);
  let cnt = usize::from(reader.u16().map_err(|_| Error::CorruptSet)?);
  let mut out = Vec::with_capacity(cnt.min(INLINE_MAX_ITEMS));
  for _ in 0..cnt {
    let len = usize::from(reader.u16().map_err(|_| Error::CorruptSet)?);
    out.push(reader.take(len).map_err(|_| Error::CorruptSet)?.to_vec());
  }
  if !reader.is_empty() {
    return Err(Error::CorruptSet);
  }
  Ok(out)
}

/// Encodes a slot-local position or slot cardinality in big-endian bytes.
#[inline]
#[must_use]
pub fn set_pos_encode(pos: u64) -> [u8; 8] {
  pos.to_be_bytes()
}

/// Decodes a slot-local position or slot cardinality from big-endian bytes.
#[inline]
pub fn set_pos_decode(raw: &[u8]) -> Result<u64> {
  let arr: [u8; 8] = raw.try_into().map_err(|_| Error::CorruptSet)?;
  Ok(u64::from_be_bytes(arr))
}

/// Whether one metadata row is an inline set.
#[inline]
pub(crate) fn set_is_inline(meta: &ValkeyMeta) -> bool {
  meta.encoding_tag() == SET_ENC_INLINE
}

/// Whether one metadata row is an external set.
#[inline]
pub(crate) fn set_is_external(meta: &ValkeyMeta) -> bool {
  meta.encoding_tag() == SET_ENC_EXTERNAL
}

/// Validates the kind and encoding of one read set metadata row.
pub(crate) fn set_check_meta(meta: &ValkeyMeta) -> Result<()> {
  if meta.kind != ValkeyType::Set {
    return Err(Error::WrongType);
  }
  if !set_is_inline(meta) && !set_is_external(meta) {
    return Err(Error::CorruptMeta);
  }
  Ok(())
}

/// Whether one inline set contains one member.
pub(crate) fn set_inline_contains(meta: &ValkeyMeta, member: &[u8]) -> Result<bool> {
  let live = set_inline_decode(&meta.ext_header)?;
  Ok(live.iter().any(|item| item.as_slice() == member))
}

/// First occurrence of every distinct member in one multi-member command.
pub(crate) fn unique_member_li(member_li: &[Vec<u8>]) -> Vec<Vec<u8>> {
  let mut seen: HashSet<&[u8]> = HashSet::default();
  let mut out = Vec::with_capacity(member_li.len());
  for member in member_li {
    if seen.insert(member.as_slice()) {
      out.push(member.clone());
    }
  }
  out
}

/// Sorts and deduplicates one member list.
pub(crate) fn set_sort_unique(member_li: &mut Vec<Vec<u8>>) {
  member_li.sort_unstable();
  member_li.dedup();
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Loads the metadata of one set and purges an already expired container.
  pub(crate) async fn set_load_view(
    &self,
    view: &View<'_, B>,
    key: &[u8],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<Option<ValkeyMeta>> {
    let meta_li = self
      .set_load_key_li(view, &[key.to_vec()], mutation_li)
      .await?;
    Ok(meta_li.into_iter().next().flatten())
  }

  /// Loads the metadata of several sets in one snapshot.
  ///
  /// Expired slots become `None` and are dropped inside the caller's
  /// transaction. Any live slot of another type is a `WRONGTYPE` error.
  pub(crate) async fn set_load_key_li(
    &self,
    view: &View<'_, B>,
    key_li: &[Vec<u8>],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<Vec<Option<ValkeyMeta>>> {
    let (meta_li, expired_li) = self.load_meta_view(view, key_li).await?;
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, mutation_li).await?;
    }
    validate_set_meta_li(&meta_li)?;
    Ok(meta_li)
  }

  /// Loads the source sets of one algebra command, leaving `skip_key` to the
  /// destination handler so the published metadata row replaces it instead of
  /// racing an expired-key delete.
  pub(crate) async fn set_load_algebra_li(
    &self,
    view: &View<'_, B>,
    key_li: &[Vec<u8>],
    mutation_li: &mut Vec<MutationEntry>,
    skip_key: &[u8],
  ) -> Result<Vec<Option<ValkeyMeta>>> {
    let (meta_li, expired_li) = self.load_meta_view(view, key_li).await?;
    for (expired_key, meta) in &expired_li {
      if expired_key.as_slice() == skip_key {
        continue;
      }
      self.push_drop(expired_key, meta, mutation_li).await?;
    }
    validate_set_meta_li(&meta_li)?;
    Ok(meta_li)
  }

  /// Loads one set metadata row for a read-only command.
  pub(crate) async fn set_load_read(
    &self,
    view: &View<'_, B>,
    key: &[u8],
  ) -> Result<(Option<ValkeyMeta>, ExpiredLi)> {
    let (mut meta_li, expired_li) = self.load_meta_view(view, &[key.to_vec()]).await?;
    let meta = meta_li.pop().flatten();
    if let Some(meta) = &meta {
      set_check_meta(meta)?;
    }
    Ok((meta, expired_li))
  }

  /// Builds one set membership row key.
  pub(crate) fn set_data_key_of(&self, version: u64, member: &[u8]) -> Vec<u8> {
    set_data_key(self.org_id, self.phys_db.get(), version, member)
  }

  /// Builds one set reverse slot-position index row key.
  pub(crate) fn set_index_key_of(&self, version: u64, slot: u8, pos: u64) -> Vec<u8> {
    set_index_key(self.org_id, self.phys_db.get(), version, slot, pos)
  }

  /// Builds one set per-slot cardinality row key.
  pub(crate) fn set_slot_len_key_of(&self, version: u64, slot: u8) -> Vec<u8> {
    set_slot_len_key(self.org_id, self.phys_db.get(), version, slot)
  }

  /// Builds the half-open membership range of one set version.
  pub(crate) fn set_data_range(&self, version: u64) -> (Vec<u8>, Vec<u8>) {
    (
      set_data_start(self.org_id, self.phys_db.get(), version),
      set_data_end(self.org_id, self.phys_db.get(), version),
    )
  }

  /// Reads the slot-local positions of a batch of members.
  pub(crate) async fn set_data_pos_li(
    &self,
    view: &View<'_, B>,
    version: u64,
    member_li: &[Vec<u8>],
  ) -> Result<Vec<Option<u64>>> {
    let key_li: Vec<Vec<u8>> = member_li
      .iter()
      .map(|member| self.set_data_key_of(version, member))
      .collect();
    let value_li = self.view_get_li(view, key_li).await?;
    value_li
      .into_iter()
      .map(|raw| raw.map(|val| set_pos_decode(&val)).transpose())
      .collect()
  }

  /// Reads the exact cardinalities of the requested set slots.
  pub(crate) async fn set_slot_len_of_li(
    &self,
    view: &View<'_, B>,
    version: u64,
    slot_li: &[u8],
  ) -> Result<Vec<u64>> {
    if slot_li.is_empty() {
      return Ok(Vec::new());
    }
    let key_li: Vec<Vec<u8>> = slot_li
      .iter()
      .map(|&slot| self.set_slot_len_key_of(version, slot))
      .collect();
    let value_li = self.view_get_li(view, key_li).await?;
    value_li
      .into_iter()
      .map(|raw| match raw {
        Some(val) => set_pos_decode(&val),
        None => Ok(0),
      })
      .collect()
  }

  /// Reads all 64 exact slot cardinalities of one external set in one snapshot.
  pub(crate) async fn set_all_slot_len(
    &self,
    view: &View<'_, B>,
    version: u64,
  ) -> Result<[u64; COUNTER_SHARD_CNT as usize]> {
    let slot_li: Vec<u8> = (0..COUNTER_SHARD_CNT).collect();
    let len_li = self.set_slot_len_of_li(view, version, &slot_li).await?;
    let mut out = [0_u64; COUNTER_SHARD_CNT as usize];
    for (dst, len) in out.iter_mut().zip(len_li) {
      *dst = len;
    }
    Ok(out)
  }

  /// Reads the membership rows of a batch of members.
  pub(crate) async fn set_member_row_li(
    &self,
    view: &View<'_, B>,
    version: u64,
    member_li: &[Vec<u8>],
  ) -> Result<Vec<bool>> {
    self.set_member_exists_li(view, version, member_li).await
  }

  /// Whether each member owns a data row in one set version.
  ///
  /// The probe is split into bounded row and byte chunks, so a page of large
  /// members never turns into one unbounded multi-key request.
  pub(crate) async fn set_member_exists_li(
    &self,
    view: &View<'_, B>,
    version: u64,
    member_li: &[Vec<u8>],
  ) -> Result<Vec<bool>> {
    let mut out = Vec::with_capacity(member_li.len());
    let mut start = 0_usize;
    while start < member_li.len() {
      let mut end = start;
      let mut byte_cnt = 0_usize;
      while end < member_li.len() && end - start < PROBE_ROW_MAX {
        let key_byte = member_li[end].len().saturating_add(SET_KEY_OVERHEAD);
        if end > start && byte_cnt.saturating_add(key_byte) > PROBE_BYTE_MAX {
          break;
        }
        byte_cnt = byte_cnt.saturating_add(key_byte);
        end += 1;
      }
      let key_li: Vec<Vec<u8>> = member_li[start..end]
        .iter()
        .map(|member| self.set_data_key_of(version, member))
        .collect();
      let value_li = self.view_get_li(view, key_li).await?;
      out.extend(value_li.iter().map(Option::is_some));
      start = end;
    }
    Ok(out)
  }

  /// Prepares one set for repeated membership probing.
  pub(crate) fn set_probe(&self, meta: &ValkeyMeta) -> Result<SetProbe> {
    let inline_li = if set_is_inline(meta) {
      let mut member_li = set_inline_decode(&meta.ext_header)?;
      member_li.sort_unstable();
      Some(member_li)
    } else if set_is_external(meta) {
      None
    } else {
      return Err(Error::CorruptMeta);
    };
    Ok(SetProbe {
      meta: meta.clone(),
      inline_li,
    })
  }

  /// Membership flags of a member batch inside one prepared set.
  pub(crate) async fn set_probe_contains_li(
    &self,
    view: &View<'_, B>,
    probe: &SetProbe,
    member_li: &[Vec<u8>],
  ) -> Result<Vec<bool>> {
    if let Some(inline_li) = &probe.inline_li {
      return Ok(
        member_li
          .iter()
          .map(|member| inline_li.binary_search(member).is_ok())
          .collect(),
      );
    }
    self
      .set_member_exists_li(view, probe.meta.version, member_li)
      .await
  }

  /// Builds one bounded page cursor over a set's members.
  pub(crate) fn set_member_cursor(&self, meta: &ValkeyMeta) -> Result<SetMemberCursor> {
    if set_is_inline(meta) {
      let mut inline_li = set_inline_decode(&meta.ext_header)?;
      inline_li.sort_unstable();
      return Ok(SetMemberCursor {
        inline_li,
        inline_pos: 0,
        inline_mode: true,
        prefix: Vec::new(),
        end: Vec::new(),
        next: Vec::new(),
        exhausted: false,
      });
    }
    if !set_is_external(meta) {
      return Err(Error::CorruptMeta);
    }
    let (start, end) = self.set_data_range(meta.version);
    Ok(SetMemberCursor {
      inline_li: Vec::new(),
      inline_pos: 0,
      inline_mode: false,
      prefix: start.clone(),
      end,
      next: start,
      exhausted: false,
    })
  }

  /// Reads the next bounded member page of one cursor.
  ///
  /// External sets scan the ordered data row range through a byte-bounded
  /// scan, so every returned page stays within both the row and byte budgets
  /// even when row sizes grow sharply across the page.
  pub(crate) async fn set_cursor_page(
    &self,
    view: &View<'_, B>,
    cursor: &mut SetMemberCursor,
    row_max: usize,
    byte_max: usize,
  ) -> Result<Vec<Vec<u8>>> {
    let row_max = row_max.max(1);
    if cursor.exhausted {
      return Ok(Vec::new());
    }
    if cursor.inline_mode {
      let mut out = Vec::new();
      let mut byte_cnt = 0_usize;
      while cursor.inline_pos < cursor.inline_li.len() && out.len() < row_max {
        let member = &cursor.inline_li[cursor.inline_pos];
        let next_byte = byte_cnt.saturating_add(member.len());
        if !out.is_empty() && next_byte > byte_max {
          break;
        }
        byte_cnt = next_byte;
        out.push(member.clone());
        cursor.inline_pos += 1;
      }
      if cursor.inline_pos >= cursor.inline_li.len() {
        cursor.exhausted = true;
      }
      return Ok(out);
    }
    let limit = row_max;
    let limit = u32::try_from(limit).map_err(|_| Error::TooLarge)?;
    let pair_li = self
      .view_scan_byte(view, &cursor.next, &cursor.end, limit, byte_max)
      .await?;
    if pair_li.is_empty() {
      cursor.exhausted = true;
      return Ok(Vec::new());
    }
    let mut out = Vec::with_capacity(pair_li.len());
    for (key, _) in pair_li {
      let member = key
        .strip_prefix(cursor.prefix.as_slice())
        .ok_or(Error::CorruptSet)?
        .to_vec();
      cursor.next = key;
      cursor.next.push(0);
      out.push(member);
    }
    Ok(out)
  }

  /// Reads every member of one inline or external set.
  pub(crate) async fn set_member_li(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
  ) -> Result<Vec<Vec<u8>>> {
    if set_is_inline(meta) {
      return set_inline_decode(&meta.ext_header);
    }
    let (start, end) = self.set_data_range(meta.version);
    let prefix = start.clone();
    let mut cursor = start;
    let mut out = Vec::new();
    loop {
      let pair_li = self.view_scan(view, &cursor, &end, SET_SWEEP_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (key, _) in pair_li {
        let member = key
          .strip_prefix(prefix.as_slice())
          .ok_or(Error::CorruptSet)?
          .to_vec();
        cursor = key;
        cursor.push(0);
        out.push(member);
      }
      if page_len < SET_SWEEP_PAGE as usize {
        break;
      }
    }
    Ok(out)
  }

  /// Whether one set contains one member.
  pub(crate) async fn set_contains_member(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    member: &[u8],
  ) -> Result<bool> {
    if set_is_inline(meta) {
      return set_inline_contains(meta, member);
    }
    let row = self
      .set_member_row_li(view, meta.version, &[member.to_vec()])
      .await?;
    Ok(matches!(row.first(), Some(true)))
  }

  /// Membership of a batch of members inside one set.
  pub(crate) async fn set_contains_li(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    member_li: &[Vec<u8>],
  ) -> Result<Vec<bool>> {
    if set_is_inline(meta) {
      let live = set_inline_decode(&meta.ext_header)?;
      let set: HashSet<Vec<u8>> = live.into_iter().collect();
      return Ok(
        member_li
          .iter()
          .map(|member| set.contains(member))
          .collect(),
      );
    }
    self.set_member_row_li(view, meta.version, member_li).await
  }

  /// Cardinality of one live set.
  pub(crate) async fn set_card_view(&self, view: &View<'_, B>, meta: &ValkeyMeta) -> Result<u64> {
    self.counter_total(view, meta).await
  }

  /// Stores a complete set body over any previous container.
  ///
  /// A small body stays inline in the metadata row. Any body that no longer
  /// fits, and every rewrite of an already external set, allocates a fresh
  /// version and rewrites every member as an external row. An external set
  /// never demotes back to inline. A destination of another type is replaced:
  /// its metadata row is deleted and its external rows are queued for GC.
  pub(crate) async fn set_store(
    &self,
    txn: &TiKvTxn<B>,
    key: &[u8],
    dst: MetaDst<'_>,
    mut member_li: Vec<Vec<u8>>,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    set_sort_unique(&mut member_li);
    if member_li.is_empty() {
      if let Some(meta) = dst.old {
        self.push_drop(key, meta, mutation_li).await?;
      }
      return Ok(());
    }
    let inline = set_inline_fits(&member_li, self.container_inline_max_byte());
    let keep_external = dst
      .old
      .is_some_and(|meta| meta.kind == ValkeyType::Set && !set_is_inline(meta));
    if inline && !keep_external {
      if let Some(meta) = dst
        .old
        .filter(|meta| meta.kind == ValkeyType::Set && set_is_inline(meta))
      {
        let mut next = meta.clone();
        next.expire_at_ms = dst.expire_at_ms;
        next.encoding = SET_ENC_INLINE;
        next.len_mode = 0;
        next.exact_len = i64::try_from(member_li.len()).map_err(|_| Error::TooLarge)?;
        next.ext_header = set_inline_encode(&member_li)?;
        return self.push_meta(key, &next, mutation_li);
      }
      let version = self.next_version(txn, dst.old).await?;
      let mut meta = ValkeyMeta::new(ValkeyType::Set, version);
      meta.expire_at_ms = dst.expire_at_ms;
      meta.exact_len = i64::try_from(member_li.len()).map_err(|_| Error::TooLarge)?;
      meta.ext_header = set_inline_encode(&member_li)?;
      self.push_meta(key, &meta, mutation_li)?;
      if let Some(old) = dst.old {
        self.push_gc(old, mutation_li).await?;
      }
      return Ok(());
    }
    self
      .set_write_external(txn, key, dst, &member_li, mutation_li)
      .await
  }

  /// Writes one external set version with its sampling index and cardinality.
  async fn set_write_external(
    &self,
    txn: &TiKvTxn<B>,
    key: &[u8],
    dst: MetaDst<'_>,
    member_li: &[Vec<u8>],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    let version = self.next_version(txn, dst.old).await?;
    let mut slot_len_li = [0_u64; COUNTER_SHARD_CNT as usize];
    self.set_push_external_page(version, member_li, &mut slot_len_li, mutation_li)?;
    self.set_push_external_len(version, &slot_len_li, false, mutation_li)?;
    let meta = ValkeyMeta {
      kind: ValkeyType::Set,
      version,
      expire_at_ms: dst.expire_at_ms,
      encoding: SET_ENC_EXTERNAL,
      len_mode: 0,
      exact_len: i64::try_from(member_li.len()).map_err(|_| Error::TooLarge)?,
      ext_header: Vec::new(),
    };
    self.push_meta(key, &meta, mutation_li)?;
    if let Some(old) = dst.old {
      self.push_gc(old, mutation_li).await?;
    }
    Ok(())
  }

  /// Appends the data and reverse-index rows of one member page.
  pub(crate) fn set_push_external_page(
    &self,
    version: u64,
    member_li: &[Vec<u8>],
    slot_len_li: &mut [u64; COUNTER_SHARD_CNT as usize],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    for member in member_li {
      let slot = counter_shard_of(member);
      let slot_idx = usize::from(slot);
      let pos = slot_len_li[slot_idx];
      slot_len_li[slot_idx] = pos.checked_add(1).ok_or(Error::TooLarge)?;
      let data_key = self.set_data_key_of(version, member);
      mutation_li.push(MutationEntry::put(&data_key, &set_pos_encode(pos)));
      let index_key = self.set_index_key_of(version, slot, pos);
      mutation_li.push(MutationEntry::put(&index_key, member));
    }
    Ok(())
  }

  /// Appends the per-slot length rows and, for a sharded counter, the exact
  /// counter shard rows of one external set version.
  pub(crate) fn set_push_external_len(
    &self,
    version: u64,
    slot_len_li: &[u64; COUNTER_SHARD_CNT as usize],
    sharded: bool,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    for (slot_idx, &slot_len) in slot_len_li.iter().enumerate() {
      if slot_len == 0 {
        continue;
      }
      let slot = u8::try_from(slot_idx).map_err(|_| Error::TooLarge)?;
      let len_key = self.set_slot_len_key_of(version, slot);
      mutation_li.push(MutationEntry::put(&len_key, &set_pos_encode(slot_len)));
      if sharded {
        let counter_key = counter_slot_key(self.org_id, self.phys_db.get(), version, slot);
        let delta = i64::try_from(slot_len).map_err(|_| Error::TooLarge)?;
        mutation_li.push(MutationEntry::put(
          &counter_key,
          &CounterDelta::encode(delta),
        ));
      }
    }
    Ok(())
  }

  /// Reads every member of one set strictly through `view`.
  pub async fn set_snapshot_at(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
  ) -> Result<Vec<Vec<u8>>> {
    if meta.kind != ValkeyType::Set {
      return Err(Error::WrongType);
    }
    self.set_member_li(view, meta).await
  }
}

/// Rejects live metadata slots that are not encoded as a set.
fn validate_set_meta_li(meta_li: &[Option<ValkeyMeta>]) -> Result<()> {
  for meta in meta_li.iter().flatten() {
    if meta.kind != ValkeyType::Set {
      return Err(Error::WrongType);
    }
    if !set_is_inline(meta) && !set_is_external(meta) {
      return Err(Error::CorruptMeta);
    }
  }
  Ok(())
}
