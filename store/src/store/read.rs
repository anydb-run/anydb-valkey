//! String, hash and typed key reads over one shared view.

use anydb_kv::{KvClient, TiKvTxn};

use super::*;

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Reads the full value of one string container through `view`.
  pub async fn read_value_view(&self, view: &View<'_, B>, meta: &ValkeyMeta) -> Result<Vec<u8>> {
    match meta.encoding_tag() {
      STRING_ENC_INLINE => {
        let len = usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?;
        if len != meta.ext_header.len() {
          return Err(Error::CorruptMeta);
        }
        Ok(meta.ext_header.clone())
      }
      STRING_ENC_INT64 => Ok(int64_text(meta)?.into_bytes()),
      STRING_ENC_CHUNKED => self.read_chunked_view(view, meta).await,
      _ => Err(Error::CorruptMeta),
    }
  }

  /// Reads the inclusive byte range of one string container through `view`.
  pub(crate) async fn read_slice_view(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    begin: usize,
    last: usize,
  ) -> Result<Vec<u8>> {
    if begin > last {
      return Ok(Vec::new());
    }
    match meta.encoding_tag() {
      STRING_ENC_INLINE => {
        let len = usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?;
        if len != meta.ext_header.len() {
          return Err(Error::CorruptMeta);
        }
        Ok(
          meta
            .ext_header
            .get(begin..=last)
            .ok_or(Error::CorruptMeta)?
            .to_vec(),
        )
      }
      STRING_ENC_INT64 => {
        let text = int64_text(meta)?;
        Ok(
          text
            .as_bytes()
            .get(begin..=last)
            .ok_or(Error::CorruptMeta)?
            .to_vec(),
        )
      }
      STRING_ENC_CHUNKED => self.read_chunk_slice_view(view, meta, begin, last).await,
      _ => Err(Error::CorruptMeta),
    }
  }

  /// Emits one sharded wake signal row without locking the metadata row.
  #[inline]
  pub fn emit_wake_signal(&self, key: &[u8], ts_seq: u64, mutation_li: &mut Vec<MutationEntry>) {
    let wake_key = wake_signal_key(self.org_id, self.phys_db.get(), key, ts_seq);
    mutation_li.push(MutationEntry::put(&wake_key, b""));
  }

  /// Reads the live hash metadata of `key` inside `txn`, returning `None` if
  /// missing, expired, or of another container kind.
  pub async fn hash_meta_txn(
    &self,
    txn: &TiKvTxn<B>,
    key: &[u8],
  ) -> Result<Option<(ValkeyMeta, bool)>> {
    let view = View::Txn(txn);
    let (mut meta_li, _) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    Ok(
      meta_li
        .pop()
        .flatten()
        .filter(|meta| meta.kind == ValkeyType::Hash)
        .map(|meta| {
          let inline = hash_is_inline(&meta);
          (meta, inline)
        }),
    )
  }

  /// Logical prefix covering every external field row of one hash version.
  #[must_use]
  pub fn hash_row_prefix(&self, version: u64) -> Vec<u8> {
    hash_data_start(self.org_id, self.phys_db.get(), version)
  }

  /// Decodes one external hash field row and filters expired deadlines.
  pub fn hash_row_decode_live(&self, raw: &[u8], now_ms: u64) -> Result<Option<Vec<u8>>> {
    let (expire_at_ms, value) = hash_row_decode(raw)?;
    Ok(hash_live(expire_at_ms, now_ms).then_some(value))
  }

  /// Reads a batch of string keys using the standalone `GET` contract in one RTT.
  pub async fn mget_typed(&self, key_li: &[Vec<u8>]) -> Result<Vec<Result<Option<Vec<u8>>>>> {
    if key_li.is_empty() {
      return Ok(Vec::new());
    }
    let view = self.point_view().await?;
    let (meta_li, expired_li) = self.load_meta_view(&view, key_li).await?;
    let mut out: Vec<Result<Option<Vec<u8>>>> = Vec::with_capacity(meta_li.len());
    let mut chunk_key_li = Vec::new();
    let mut plan_li = Vec::new();
    for (idx, meta_opt) in meta_li.iter().enumerate() {
      let Some(meta) = meta_opt else {
        out.push(Ok(None));
        continue;
      };
      if meta.kind != ValkeyType::String {
        out.push(Err(Error::WrongType));
        continue;
      }
      if meta.encoding_tag() == STRING_ENC_CHUNKED {
        let len = usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?;
        if len == 0 {
          out.push(Err(Error::CorruptMeta));
          continue;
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
        out.push(Ok(None));
      } else {
        out.push(Ok(Some(self.read_value_view(&view, meta).await?)));
      }
    }
    if !chunk_key_li.is_empty() {
      let value_li = self.view_get_li(&view, chunk_key_li).await?;
      for (out_idx, start, total, len) in plan_li {
        let mut value = Vec::with_capacity(len);
        let mut chunk_err = None;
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
                chunk_err = Some(Error::CorruptChunk);
                break;
              }
              value.extend_from_slice(raw);
            }
            None => value.resize(value.len() + expected, 0),
          }
        }
        out[out_idx] = match chunk_err {
          Some(err) => Err(err),
          None => Ok(Some(value)),
        };
      }
    }
    self.defer_expired(expired_li);
    Ok(out)
  }

  /// Splits one logical meta key into its hash and user key bytes.
  pub(crate) fn split_meta_key<'a>(&self, key: &'a [u8]) -> Result<MetaSplit<'a>> {
    let parsed = parse_meta_key(key).ok_or(Error::Namespace)?;
    if parsed.org_id != self.org_id || parsed.phys_db != self.phys_db.get() {
      return Err(Error::Namespace);
    }
    Ok((parsed.hash, parsed.key))
  }
}
