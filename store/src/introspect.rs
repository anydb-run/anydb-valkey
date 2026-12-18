//! Key introspection shared by `OBJECT`, `MEMORY USAGE` and `MEMORY STATS`.
//!
//! Every query starts from the single metadata row of one container plus its
//! maintained version byte counter, so the cost is a bounded number of point
//! reads and no query scans the database or materialises a value.

use core::str::from_utf8;

use anydb_base::tso_physical_ms;
use anydb_kv::KvClient;

use crate::{
  Error, Result, ValkeyMeta, ValkeyStore, ValkeyType,
  hash_meta::hash_all_expired,
  meta::{STRING_ENC_CHUNKED, STRING_ENC_INLINE, STRING_ENC_INT64},
  set_inline_decode,
  store::is_expired,
};

/// Upper bound of the rows sampled by one `MEMORY USAGE` query.
pub const MEMORY_SAMPLE_MAX: usize = 64;
/// Default number of nested rows sampled by `MEMORY USAGE`.
pub const MEMORY_SAMPLE_DEFAULT: usize = 5;

/// Encoding and last-write clock of one live container.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ObjectInfo {
  /// Client-visible encoding name.
  pub encoding: &'static str,
  /// Physical millisecond clock of the container version.
  pub last_write_ms: u64,
  /// Reference count of the container value.
  pub refcount: u64,
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Introspection facts of one live key.
  ///
  /// # Errors
  ///
  /// Forwards a metadata read or decode failure.
  pub async fn object_info(&self, key: &[u8]) -> Result<Option<ObjectInfo>> {
    let view = self.snapshot_view().await?;
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let Some(meta) = meta_li.pop().flatten() else {
      self.defer_expired(expired_li);
      return Ok(None);
    };
    let info = ObjectInfo {
      encoding: encoding_name(&meta)?,
      last_write_ms: tso_physical_ms(meta.version),
      // Every container is owned by exactly one key; the engine never shares
      // a value object between keys.
      refcount: 1,
    };
    self.defer_expired(expired_li);
    Ok(Some(info))
  }

  /// Exact logical bytes of one live key.
  ///
  /// The result is the metadata row plus the maintained external-row byte
  /// counter of its version, matching the aggregate `MEMORY STATS` and
  /// `INFO memory` accounting. Samples remain accepted for wire compatibility
  /// but no longer affect the exact value.
  ///
  /// # Errors
  ///
  /// Forwards a metadata or counter read failure.
  pub async fn memory_usage(&self, key: &[u8], _samples: usize) -> Result<Option<usize>> {
    let view = self.snapshot_view().await?;
    let meta_key = self.meta_key_of(key);
    let Some(raw) = self
      .view_get_li(&view, vec![meta_key.clone()])
      .await?
      .pop()
      .flatten()
    else {
      return Ok(None);
    };
    let meta = crate::decode_meta(&raw)?;
    let now = self.now_ms(&view);
    if is_expired(&meta, now) || hash_all_expired(&meta, now)? {
      return Ok(None);
    }
    let mut byte = meta_key.len().saturating_add(raw.len());
    if meta.owns_external_rows() {
      let ext = self
        .version_memory(self.phys_db.get(), meta.version)
        .await?;
      byte = byte.saturating_add(usize::try_from(ext).unwrap_or(usize::MAX));
    }
    Ok(Some(byte))
  }
}

/// Client-visible encoding name of one live container.
fn encoding_name(meta: &ValkeyMeta) -> Result<&'static str> {
  Ok(match meta.kind {
    ValkeyType::String => match meta.encoding_tag() {
      STRING_ENC_INLINE => "embstr",
      STRING_ENC_INT64 => "int",
      STRING_ENC_CHUNKED => "raw",
      _ => return Err(Error::CorruptMeta),
    },
    ValkeyType::Hash => match meta.encoding_tag() {
      crate::HASH_ENC_INLINE => "listpack",
      crate::HASH_ENC_EXTERNAL => "hashtable",
      _ => return Err(Error::CorruptMeta),
    },
    ValkeyType::Set => match meta.encoding_tag() {
      crate::SET_ENC_INLINE => {
        if inline_is_intset(&meta.ext_header)? {
          "intset"
        } else {
          "listpack"
        }
      }
      crate::SET_ENC_EXTERNAL => "hashtable",
      _ => return Err(Error::CorruptMeta),
    },
    ValkeyType::ZSet => match meta.encoding_tag() {
      crate::ZSET_ENC_INLINE => "listpack",
      crate::ZSET_ENC_EXTERNAL => "skiplist",
      _ => return Err(Error::CorruptMeta),
    },
    ValkeyType::List => match meta.encoding_tag() {
      crate::LIST_ENC_INLINE => "listpack",
      crate::LIST_ENC_CHUNKED | crate::LIST_ENC_AUTOID => "quicklist",
      _ => return Err(Error::CorruptMeta),
    },
    ValkeyType::Stream => "stream",
    ValkeyType::Hll => match meta.encoding_tag() {
      crate::HLL_ENC_SPARSE | crate::HLL_ENC_DENSE => "raw",
      _ => return Err(Error::CorruptMeta),
    },
    ValkeyType::Json => match meta.encoding_tag() {
      crate::JSON_ENC_INLINE | crate::JSON_ENC_CHUNKED => "json",
      _ => return Err(Error::CorruptMeta),
    },
  })
}

/// Whether every member of an inline set is a canonical decimal integer.
fn inline_is_intset(raw: &[u8]) -> Result<bool> {
  let member_li = set_inline_decode(raw)?;
  if member_li.is_empty() {
    return Ok(false);
  }
  Ok(member_li.iter().all(|member| is_canonical_i64(member)))
}

/// Whether one raw member is the canonical text of a signed 64-bit integer.
fn is_canonical_i64(raw: &[u8]) -> bool {
  let Ok(text) = from_utf8(raw) else {
    return false;
  };
  match text.parse::<i64>() {
    Ok(value) => value.to_string() == text,
    Err(_) => false,
  }
}
