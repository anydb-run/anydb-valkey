//! Batched `SORT` pattern lookups over strings and hash fields.

use anydb_kv::KvClient;
use ihash::HashMap;

use super::SortLookup;
use crate::{
  Result, ValkeyStore, ValkeyType,
  hash::{
    field_position, field_position_map, hash_inline_decode, hash_inline_live, hash_is_inline,
    hash_live, unique_field_li,
  },
  hash_meta::hash_has_deadline,
};

type SortSlot<'a> = (usize, Option<&'a [u8]>);
type SortFields = HashMap<Vec<u8>, Vec<u8>>;

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Batch-resolves `SORT` `BY`/`GET` pattern targets in one snapshot.
  ///
  /// Each entry is `Some((key, None))` for a string lookup or
  /// `Some((key, Some(field)))` for a hash-field lookup. Absent keys, expired
  /// entries, missing hash fields and mismatched container types resolve to
  /// `None` without failing, matching Valkey `lookupKeyByPattern`.
  pub async fn sort_lookup_li(
    &self,
    req_li: &[Option<SortLookup>],
  ) -> Result<Vec<Option<Vec<u8>>>> {
    let mut key_pos_map: HashMap<&[u8], usize> = HashMap::default();
    let mut unique_key_li: Vec<Vec<u8>> = Vec::new();
    let mut slot_li: Vec<Option<SortSlot<'_>>> = Vec::with_capacity(req_li.len());
    for req in req_li {
      let Some((key, field)) = req else {
        slot_li.push(None);
        continue;
      };
      let key_idx = match key_pos_map.get(key.as_slice()) {
        Some(&idx) => idx,
        None => {
          let idx = unique_key_li.len();
          key_pos_map.insert(key.as_slice(), idx);
          unique_key_li.push(key.clone());
          idx
        }
      };
      slot_li.push(Some((key_idx, field.as_deref())));
    }
    if unique_key_li.is_empty() {
      return Ok(vec![None; req_li.len()]);
    }
    let mut need_str_li = vec![false; unique_key_li.len()];
    let mut hash_req_li: Vec<Vec<Vec<u8>>> = vec![Vec::new(); unique_key_li.len()];
    for slot in slot_li.iter().flatten() {
      let (key_idx, field) = *slot;
      match field {
        None => need_str_li[key_idx] = true,
        Some(field) => hash_req_li[key_idx].push(field.to_vec()),
      }
    }

    let view = self.snapshot_view().await?;
    let (meta_li, expired_li) = self.load_meta_view(&view, &unique_key_li).await?;
    let mut str_val_li: Vec<Option<Vec<u8>>> = vec![None; unique_key_li.len()];
    let mut hash_val_li: Vec<Option<SortFields>> = (0..unique_key_li.len()).map(|_| None).collect();

    for (key_idx, meta_opt) in meta_li.into_iter().enumerate() {
      let Some(meta) = meta_opt else {
        continue;
      };
      if need_str_li[key_idx] && meta.kind == ValkeyType::String {
        str_val_li[key_idx] = Some(self.read_value_view(&view, &meta).await?);
      }
      if !hash_req_li[key_idx].is_empty() && meta.kind == ValkeyType::Hash {
        let now = if hash_has_deadline(&meta)? {
          self.expiry_now_ms(&view, true).await?
        } else {
          self.now_ms(&view)
        };
        let mut map = HashMap::default();
        if hash_is_inline(&meta) {
          let (live, _) = hash_inline_live(hash_inline_decode(&meta.ext_header)?, now);
          for item in live {
            map.insert(item.field, item.value);
          }
        } else {
          let unique_field = unique_field_li(&hash_req_li[key_idx]);
          let row_li = self
            .hash_field_row_li(&view, meta.version, &unique_field)
            .await?;
          let pos_map = field_position_map(&unique_field);
          for field in &unique_field {
            let idx = field_position(&pos_map, field)?;
            if let Some(Some((expire, value))) = row_li.get(idx)
              && hash_live(*expire, now)
            {
              map.insert(field.clone(), value.clone());
            }
          }
        }
        hash_val_li[key_idx] = Some(map);
      }
    }
    self.defer_expired(expired_li);

    let mut out = Vec::with_capacity(slot_li.len());
    for slot in slot_li {
      let val = match slot {
        None => None,
        Some((key_idx, None)) => str_val_li[key_idx].clone(),
        Some((key_idx, Some(field))) => hash_val_li[key_idx]
          .as_ref()
          .and_then(|map| map.get(field).cloned()),
      };
      out.push(val);
    }
    Ok(out)
  }
}
