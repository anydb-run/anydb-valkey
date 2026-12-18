//! String read commands and inline integer decode helpers.

use anydb_kv::KvClient;

use super::string_len_of;
use crate::{
  Error, Result, ValkeyMeta, ValkeyStore, ValkeyType,
  key::{STRING_CHUNK_BYTES, chunk_key},
  meta::{STRING_ENC_CHUNKED, STRING_ENC_INT64},
  number::parse_i64,
  store::{View, int64_value},
};

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `GET`: reads one string value.
  pub async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
    let view = self.point_view().await?;
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let Some(meta) = meta_li.pop().flatten() else {
      self.defer_expired(expired_li);
      return Ok(None);
    };
    if meta.kind != ValkeyType::String {
      self.defer_expired(expired_li);
      return Err(Error::WrongType);
    }
    let value = self.read_value_view(&view, &meta).await;
    self.defer_expired(expired_li);
    Ok(Some(value?))
  }

  /// `MGET`: reads several string values in one metadata and chunk batch.
  ///
  /// Non-string keys yield `None`. Every external chunk of every key is fetched
  /// through one `batch_get`, so `MGET` costs one round trip regardless of the
  /// number of keys or chunks.
  pub async fn mget(&self, key_li: &[Vec<u8>]) -> Result<Vec<Option<Vec<u8>>>> {
    let view = self.snapshot_view().await?;
    let (meta_li, expired_li) = self.load_meta_view(&view, key_li).await?;
    let mut out: Vec<Option<Vec<u8>>> = vec![None; meta_li.len()];
    let mut chunk_key_li = Vec::new();
    let mut plan_li = Vec::new();
    for (idx, meta) in meta_li.iter().enumerate() {
      let Some(meta) = meta else {
        continue;
      };
      if meta.kind != ValkeyType::String {
        continue;
      }
      match meta.encoding_tag() {
        STRING_ENC_CHUNKED => {
          let len = usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?;
          // The chunk count is derived from `exact_len` only. A single-chunk
          // value stays valid so a write made with a smaller inline budget is
          // readable after the budget is raised.
          if len == 0 {
            return Err(Error::CorruptMeta);
          }
          let total = len.div_ceil(STRING_CHUNK_BYTES);
          let start = chunk_key_li.len();
          for chunk_idx in 0..total {
            let idx = u32::try_from(chunk_idx).map_err(|_| Error::TooLarge)?;
            chunk_key_li.push(chunk_key(
              self.org_id,
              self.phys_db.get(),
              meta.version,
              idx,
            ));
          }
          plan_li.push((idx, start, total, len));
        }
        _ => out[idx] = Some(self.read_value_view(&view, meta).await?),
      }
    }
    if !chunk_key_li.is_empty() {
      let value_li = self.view_get_li(&view, chunk_key_li).await?;
      for (out_idx, start, total, len) in plan_li {
        let mut value = Vec::with_capacity(len);
        for chunk_idx in 0..total {
          let expected = if chunk_idx + 1 == total {
            len - chunk_idx * STRING_CHUNK_BYTES
          } else {
            STRING_CHUNK_BYTES
          };
          match value_li
            .get(start + chunk_idx)
            .and_then(|slot| slot.as_ref())
          {
            Some(raw) => {
              if raw.len() != expected {
                return Err(Error::CorruptChunk);
              }
              value.extend_from_slice(raw);
            }
            None => value.resize(value.len() + expected, 0),
          }
        }
        out[out_idx] = Some(value);
      }
    }
    self.defer_expired(expired_li);
    Ok(out)
  }

  /// `GETRANGE`: returns the inclusive byte range, with negative indexes.
  pub async fn get_range(&self, key: &[u8], start: i64, end: i64) -> Result<Vec<u8>> {
    let view = self.snapshot_view().await?;
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let Some(meta) = meta_li.pop().flatten() else {
      self.defer_expired(expired_li);
      return Ok(Vec::new());
    };
    if meta.kind != ValkeyType::String {
      self.defer_expired(expired_li);
      return Err(Error::WrongType);
    }
    let len = usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?;
    let Some((begin, last)) = range_bound(len, start, end) else {
      self.defer_expired(expired_li);
      return Ok(Vec::new());
    };
    let out = self.read_slice_view(&view, &meta, begin, last).await;
    self.defer_expired(expired_li);
    out
  }

  /// `STRLEN`: returns the byte length of one string value.
  pub async fn str_len(&self, key: &[u8]) -> Result<usize> {
    let view = self.snapshot_view().await?;
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let Some(meta) = meta_li.pop().flatten() else {
      self.defer_expired(expired_li);
      return Ok(0);
    };
    let len = match string_len_of(&meta) {
      Ok(len) => len,
      Err(err) => {
        self.defer_expired(expired_li);
        return Err(err);
      }
    };
    self.defer_expired(expired_li);
    Ok(len)
  }

  /// Reads one canonical integer, using the inline fast path when present.
  pub(crate) async fn read_int64(&self, view: &View<'_, B>, meta: &ValkeyMeta) -> Result<i64> {
    if meta.encoding_tag() == STRING_ENC_INT64 {
      return int64_value(meta);
    }
    parse_i64(&self.read_value_view(view, meta).await?)
  }
}

fn range_bound(len: usize, start: i64, end: i64) -> Option<(usize, usize)> {
  let len = i64::try_from(len).ok()?;
  if len == 0 {
    return None;
  }
  let mut begin = if start < 0 {
    len.saturating_add(start)
  } else {
    start
  };
  let mut last = if end < 0 {
    len.saturating_add(end)
  } else {
    end
  };
  if begin < 0 {
    begin = 0;
  }
  if last < 0 {
    last = 0;
  }
  if begin >= len {
    return None;
  }
  if last >= len {
    last = len - 1;
  }
  if begin > last {
    return None;
  }
  Some((begin as usize, last as usize))
}
