//! JSON document storage over inline metadata bytes and external member rows.
//!
//! A document up to [`JSON_INLINE_MAX_BYTES`] lives inside
//! `ValkeyMeta::ext_header`, so a read costs one metadata `Get`. A larger
//! top-level object is split into one external row per top-level member, while
//! other large documents use fixed-size blob rows. Partial object edits update
//! only the changed member rows under the existing version, so unchanged rows
//! stay in place instead of being rewritten and queued for version GC. Reads
//! and writes happen inside one optimistic transaction, so concurrent editors
//! of the same document force a prewrite conflict instead of losing an update.

mod layout;

use core::{future::Future, result::Result as CoreResult};

use anydb_base::JsonbDoc;
use anydb_kv::{KvClient, MutationEntry};
pub use layout::{
  JSON_ROW_BLOB_PREFIX, JSON_ROW_MEMBER_PREFIX, JsonLayout, JsonRow, json_blob_row_key,
  json_layout_of, json_member_row_key, json_row_blob_idx, json_row_member_name, json_rows_to_doc,
};
use layout::{push_blob_rows, push_member_diff, push_object_rows};

use crate::{
  Error, NoHook, Result, TxnHook, ValkeyMeta, ValkeyStore, ValkeyType,
  hook::JsonWriteHook,
  key::{STRING_CHUNK_BYTES, STRING_MAX_BYTES},
  meta::encode_meta,
  store::{View, WriteOpt},
  store_ctx::VersionSeq,
};

/// Encoding tag of an inline JSON document.
pub const JSON_ENC_INLINE: u8 = 0;
/// Encoding tag of a chunked JSON document.
pub const JSON_ENC_CHUNKED: u8 = 1;
/// Largest document stored inline in the metadata row.
pub const JSON_INLINE_MAX_BYTES: usize = STRING_CHUNK_BYTES;

/// Result of one atomic document edit.
///
/// `doc` is the next state: `Some` stores the document, `None` deletes the key.
/// `value` is the command reply produced while the transaction was open.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JsonEdit<T> {
  /// Next document state; `None` deletes the key.
  pub doc: Option<JsonbDoc>,
  /// Reply value returned to the caller.
  pub value: T,
}

/// Atomic read-modify-write access to stored JSON documents.
///
/// Implementations must isolate one edit from concurrent writers. The closure
/// runs with the current document loaded and returns the next state together
/// with an owned reply, so no document bytes escape the transaction.
pub trait JsonBlobStore {
  /// Edits one document inside a single transaction.
  fn json_edit<T, E, F>(
    &self,
    key: &[u8],
    edit: F,
  ) -> impl Future<Output = CoreResult<JsonEdit<T>, E>>
  where
    F: FnOnce(Option<&JsonbDoc>) -> CoreResult<JsonEdit<T>, E>,
    E: From<Error>;

  /// Edits several documents inside a single transaction.
  ///
  /// `key_li` must already be deduplicated by the caller. The closure receives
  /// one slot per key and returns the next state of every slot plus one reply.
  fn json_edit_many<T, E, F>(
    &self,
    key_li: &[Vec<u8>],
    edit: F,
  ) -> impl Future<Output = CoreResult<T, E>>
  where
    F: FnOnce(&[Option<JsonbDoc>]) -> CoreResult<(Vec<Option<JsonbDoc>>, T), E>,
    E: From<Error>;

  /// Loads one document; a missing key yields `None`.
  fn json_load(&self, key: &[u8]) -> impl Future<Output = Result<Option<JsonbDoc>>>;

  /// Loads several documents; missing and non-JSON keys yield `None`.
  fn json_load_many(
    &self,
    key_li: &[Vec<u8>],
  ) -> impl Future<Output = Result<Vec<Option<JsonbDoc>>>>;

  /// Loads one document narrowed to the listed top-level object members.
  ///
  /// The returned document always carries the root object and every requested
  /// member that exists. An empty list loads the complete document; inline and
  /// non-object documents may also be returned whole. Callers whose path may
  /// observe other top-level members must use [`Self::json_load`].
  fn json_load_top_li(
    &self,
    key: &[u8],
    top_key_li: &[&str],
  ) -> impl Future<Output = Result<Option<JsonbDoc>>> {
    async move {
      let _ = top_key_li;
      self.json_load(key).await
    }
  }
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Decodes the document carried by one metadata row and its chunks.
  pub async fn json_doc_view(&self, view: &View<'_, B>, meta: &ValkeyMeta) -> Result<JsonbDoc> {
    if meta.kind != ValkeyType::Json {
      return Err(Error::WrongType);
    }
    self.read_json_doc(view, meta).await
  }

  /// Builds the metadata and chunk mutations of one JSON document write.
  async fn push_json_write(
    &self,
    key: &[u8],
    old: Option<&ValkeyMeta>,
    doc: &JsonbDoc,
    version: u64,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<u64> {
    let expire_at_ms = old.map_or(0, |meta| meta.expire_at_ms);
    self
      .push_json_write_at(
        key,
        old,
        doc,
        WriteOpt {
          version,
          expire_at_ms,
        },
        mutation_li,
      )
      .await
  }

  /// Builds the metadata and chunk mutations of one JSON document write with an explicit deadline.
  async fn push_json_write_at(
    &self,
    key: &[u8],
    old: Option<&ValkeyMeta>,
    doc: &JsonbDoc,
    opt: WriteOpt,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<u64> {
    let version = opt.version;
    let expire_at_ms = opt.expire_at_ms;
    let bytes = doc.as_bytes();
    if bytes.len() > STRING_MAX_BYTES {
      return Err(Error::TooLarge);
    }
    if version == 0 || old.is_some_and(|meta| version <= meta.version) {
      return Err(Error::VersionReuse);
    }
    let inline = bytes.len() <= self.inline_max_byte();
    let layout = if inline {
      None
    } else if let Some(member_cnt) = doc.as_ref().object_len() {
      Some(JsonLayout::Object {
        member_cnt: u32::try_from(member_cnt).map_err(|_| Error::TooLarge)?,
      })
    } else {
      Some(JsonLayout::Blob)
    };
    let meta = ValkeyMeta {
      kind: ValkeyType::Json,
      version,
      expire_at_ms,
      encoding: if inline {
        JSON_ENC_INLINE
      } else {
        JSON_ENC_CHUNKED
      },
      len_mode: 0,
      exact_len: i64::try_from(bytes.len()).map_err(|_| Error::TooLarge)?,
      ext_header: if inline {
        bytes.to_vec()
      } else {
        layout.map_or_else(|| JsonLayout::Blob.ext_header(), JsonLayout::ext_header)
      },
    };
    mutation_li.push(MutationEntry::put(
      &self.meta_key_of(key),
      &encode_meta(&meta)?,
    ));
    match layout {
      Some(JsonLayout::Object { .. }) => {
        push_object_rows(doc, version, self.org_id, self.phys_db.get(), mutation_li)?;
      }
      Some(JsonLayout::Blob) => {
        push_blob_rows(bytes, version, self.org_id, self.phys_db.get(), mutation_li)?;
      }
      None => {}
    }
    if let Some(meta) = old {
      self.push_gc(meta, mutation_li).await?;
    }
    Ok(version)
  }

  /// Whether a chunked object edit can update member rows in place.
  fn json_in_place(
    &self,
    old_meta: Option<&ValkeyMeta>,
    old_doc: Option<&JsonbDoc>,
    new_doc: &JsonbDoc,
  ) -> bool {
    let Some(meta) = old_meta else {
      return false;
    };
    if meta.kind != ValkeyType::Json
      || meta.encoding_tag() != JSON_ENC_CHUNKED
      || !matches!(json_layout_of(meta), Ok(JsonLayout::Object { .. }))
      || new_doc.as_bytes().len() <= self.inline_max_byte()
    {
      return false;
    }
    old_doc.is_some_and(|doc| doc.as_ref().object_len().is_some())
      && new_doc.as_ref().object_len().is_some()
  }

  /// Updates only changed member rows of a chunked object in place.
  fn push_json_update(
    &self,
    key: &[u8],
    old_meta: &ValkeyMeta,
    old_doc: &JsonbDoc,
    new_doc: &JsonbDoc,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    let bytes = new_doc.as_bytes();
    if bytes.len() > STRING_MAX_BYTES {
      return Err(Error::TooLarge);
    }
    let member_cnt = new_doc.as_ref().object_len().ok_or(Error::CorruptChunk)?;
    let meta = ValkeyMeta {
      kind: ValkeyType::Json,
      version: old_meta.version,
      expire_at_ms: old_meta.expire_at_ms,
      encoding: JSON_ENC_CHUNKED,
      len_mode: 0,
      exact_len: i64::try_from(bytes.len()).map_err(|_| Error::TooLarge)?,
      ext_header: JsonLayout::Object {
        member_cnt: u32::try_from(member_cnt).map_err(|_| Error::TooLarge)?,
      }
      .ext_header(),
    };
    mutation_li.push(MutationEntry::put(
      &self.meta_key_of(key),
      &encode_meta(&meta)?,
    ));
    push_member_diff(
      old_doc,
      new_doc,
      old_meta.version,
      self.org_id,
      self.phys_db.get(),
      mutation_li,
    )
  }

  /// Edits one document and runs `hook` in the same transaction.
  pub async fn json_edit_with_hook<H, T, E, F>(
    &self,
    key: &[u8],
    hook: &H,
    edit: F,
  ) -> CoreResult<JsonEdit<T>, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
    F: FnOnce(Option<&JsonbDoc>) -> CoreResult<JsonEdit<T>, E>,
  {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let old_meta = meta_li.pop().flatten();
    let old_doc = match &old_meta {
      Some(meta) => Some(self.json_doc_view(&view, meta).await?),
      None => None,
    };
    let JsonEdit { doc: next, value } = edit(old_doc.as_ref())?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li).await?;
    }
    let unchanged = matches!(
      (&old_doc, &next),
      (Some(old), Some(new)) if old.as_bytes() == new.as_bytes()
    );
    if !unchanged {
      match &next {
        Some(doc) => {
          if self.json_in_place(old_meta.as_ref(), old_doc.as_ref(), doc) {
            let meta = old_meta.as_ref().ok_or(Error::CorruptMeta)?;
            let old = old_doc.as_ref().ok_or(Error::CorruptMeta)?;
            self.push_json_update(key, meta, old, doc, &mut mutation_li)?;
          } else {
            let version = self.next_version(&txn, old_meta.as_ref()).await?;
            self
              .push_json_write(key, old_meta.as_ref(), doc, version, &mut mutation_li)
              .await?;
          }
        }
        None => {
          if let Some(meta) = &old_meta {
            self.push_drop(key, meta, &mut mutation_li).await?;
          }
        }
      }
    }
    let doc_li = [if unchanged { None } else { next.as_ref() }];
    let write_hook = JsonWriteHook::new(hook, &doc_li);
    self
      .finish_txn_with_hook(txn, mutation_li, &[key], &write_hook)
      .await
      .map_err(E::from)?;
    Ok(JsonEdit { doc: next, value })
  }

  /// Edits several documents and runs `hook` in the same transaction.
  pub async fn json_edit_many_with_hook<H, T, E, F>(
    &self,
    key_li: &[Vec<u8>],
    hook: &H,
    edit: F,
  ) -> CoreResult<T, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
    F: FnOnce(&[Option<JsonbDoc>]) -> CoreResult<(Vec<Option<JsonbDoc>>, T), E>,
  {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut alloc = VersionSeq::new(&txn);
    let (meta_li, expired_li) = self.load_meta_view(&view, key_li).await?;
    let mut old_doc_li = Vec::with_capacity(meta_li.len());
    for meta in &meta_li {
      match meta {
        Some(meta) => old_doc_li.push(Some(self.json_doc_view(&view, meta).await?)),
        None => old_doc_li.push(None),
      }
    }
    let (next_li, value) = edit(&old_doc_li)?;
    if next_li.len() != key_li.len() {
      return Err(Error::BadOption.into());
    }
    let unchanged_li: Vec<bool> = old_doc_li
      .iter()
      .zip(next_li.iter())
      .map(|(old_doc, next)| {
        matches!((old_doc, next), (Some(old), Some(new)) if old.as_bytes() == new.as_bytes())
      })
      .collect();
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li).await?;
    }
    for ((((key, old_meta), old_doc), next), unchanged) in key_li
      .iter()
      .zip(meta_li.iter())
      .zip(old_doc_li.iter())
      .zip(next_li.iter())
      .zip(unchanged_li.iter().copied())
    {
      if unchanged {
        continue;
      }
      match next {
        Some(doc) => {
          if self.json_in_place(old_meta.as_ref(), old_doc.as_ref(), doc) {
            let meta = old_meta.as_ref().ok_or(Error::CorruptMeta)?;
            let old = old_doc.as_ref().ok_or(Error::CorruptMeta)?;
            self.push_json_update(key, meta, old, doc, &mut mutation_li)?;
          } else {
            // The first written document reuses the transaction start timestamp;
            // later documents get their own globally unique version.
            let version = self
              .next_version_from_txn(&mut alloc, old_meta.as_ref())
              .await?;
            self
              .push_json_write(key, old_meta.as_ref(), doc, version, &mut mutation_li)
              .await?;
          }
        }
        None => {
          if let Some(meta) = old_meta {
            self.push_drop(key, meta, &mut mutation_li).await?;
          }
        }
      }
    }
    let key_ref_li: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
    let doc_li: Vec<Option<&JsonbDoc>> = next_li
      .iter()
      .zip(unchanged_li.iter().copied())
      .map(|(next, unchanged)| if unchanged { None } else { next.as_ref() })
      .collect();
    let write_hook = JsonWriteHook::new(hook, &doc_li);
    self
      .finish_txn_with_hook(txn, mutation_li, &key_ref_li, &write_hook)
      .await
      .map_err(E::from)?;
    Ok(value)
  }

  /// Stores one raw JSONB document payload with an explicit deadline.
  pub async fn set_json_raw(&self, key: &[u8], raw: &[u8], expire_at_ms: u64) -> Result<()> {
    let doc = JsonbDoc::from_vec(raw.to_vec()).ok_or(Error::CorruptChunk)?;
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let old_meta = meta_li.pop().flatten();
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li).await?;
    }
    let version = self.next_version(&txn, old_meta.as_ref()).await?;
    self
      .push_json_write_at(
        key,
        old_meta.as_ref(),
        &doc,
        WriteOpt {
          version,
          expire_at_ms,
        },
        &mut mutation_li,
      )
      .await?;
    self.finish_txn(txn, mutation_li).await
  }

  /// Stages one raw JSONB document write inside an open restore transaction.
  pub(crate) async fn stage_json_wire(
    &self,
    key: &[u8],
    old: Option<&ValkeyMeta>,
    raw: &[u8],
    opt: WriteOpt,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<JsonbDoc> {
    let doc = JsonbDoc::from_vec(raw.to_vec()).ok_or(Error::CorruptChunk)?;
    self
      .push_json_write_at(key, old, &doc, opt, mutation_li)
      .await?;
    Ok(doc)
  }
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Loads one document narrowed to the listed top-level object members.
  ///
  /// For an external top-level object only the requested member rows are read;
  /// other documents return their full form. See
  /// [`JsonBlobStore::json_load_top_li`] for the selection contract.
  pub async fn json_load_top_li(
    &self,
    key: &[u8],
    top_key_li: &[&str],
  ) -> Result<Option<JsonbDoc>> {
    let view = self.snapshot_view().await?;
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let Some(meta) = meta_li.pop().flatten() else {
      self.defer_expired(expired_li);
      return Ok(None);
    };
    let doc = if meta.kind != ValkeyType::Json {
      Err(Error::WrongType)
    } else {
      self.read_json_top_li(&view, &meta, top_key_li).await
    };
    self.defer_expired(expired_li);
    Ok(Some(doc?))
  }
}

impl<B: KvClient + 'static> JsonBlobStore for ValkeyStore<B> {
  async fn json_edit<T, E, F>(&self, key: &[u8], edit: F) -> CoreResult<JsonEdit<T>, E>
  where
    F: FnOnce(Option<&JsonbDoc>) -> CoreResult<JsonEdit<T>, E>,
    E: From<Error>,
  {
    self.json_edit_with_hook(key, &NoHook, edit).await
  }

  async fn json_edit_many<T, E, F>(&self, key_li: &[Vec<u8>], edit: F) -> CoreResult<T, E>
  where
    F: FnOnce(&[Option<JsonbDoc>]) -> CoreResult<(Vec<Option<JsonbDoc>>, T), E>,
    E: From<Error>,
  {
    self.json_edit_many_with_hook(key_li, &NoHook, edit).await
  }

  async fn json_load(&self, key: &[u8]) -> Result<Option<JsonbDoc>> {
    let view = self.snapshot_view().await?;
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let Some(meta) = meta_li.pop().flatten() else {
      self.defer_expired(expired_li);
      return Ok(None);
    };
    if meta.kind != ValkeyType::Json {
      self.defer_expired(expired_li);
      return Err(Error::WrongType);
    }
    let doc = self.json_doc_view(&view, &meta).await;
    self.defer_expired(expired_li);
    Ok(Some(doc?))
  }

  async fn json_load_many(&self, key_li: &[Vec<u8>]) -> Result<Vec<Option<JsonbDoc>>> {
    let view = self.snapshot_view().await?;
    let (meta_li, expired_li) = self.load_meta_view(&view, key_li).await?;
    let mut out = Vec::with_capacity(meta_li.len());
    for meta in &meta_li {
      match meta {
        Some(meta) if meta.kind == ValkeyType::Json => {
          out.push(Some(self.json_doc_view(&view, meta).await?));
        }
        _ => out.push(None),
      }
    }
    self.defer_expired(expired_li);
    Ok(out)
  }

  async fn json_load_top_li(&self, key: &[u8], top_key_li: &[&str]) -> Result<Option<JsonbDoc>> {
    ValkeyStore::json_load_top_li(self, key, top_key_li).await
  }
}
