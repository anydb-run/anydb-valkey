//! Metadata view loading and per-transaction metadata sequence state.

use anydb_kv::KvClient;

use super::*;

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Loads metadata rows through `view` without applying lazy expiry.
  pub async fn fetch_meta_view(
    &self,
    view: &View<'_, B>,
    key_li: &[Vec<u8>],
  ) -> Result<Vec<Option<ValkeyMeta>>> {
    let meta_key_li: Vec<Vec<u8>> = key_li.iter().map(|key| self.meta_key_of(key)).collect();
    self.fetch_meta_key_view(view, meta_key_li).await
  }

  /// Loads metadata rows and `mod_seq` from already built metadata keys.
  async fn fetch_meta_key_with_seq_view(
    &self,
    view: &View<'_, B>,
    meta_key_li: Vec<Vec<u8>>,
  ) -> Result<Vec<Option<(ValkeyMeta, u32)>>> {
    let record_ts = match view {
      View::Txn(txn) => Some(txn.start_ts()),
      View::Snapshot { .. } => None,
    };
    let value_li = self.view_get_li(view, meta_key_li.clone()).await?;
    let mut meta_li = Vec::with_capacity(value_li.len());
    for (mk, value) in meta_key_li.into_iter().zip(value_li) {
      match value {
        Some(raw) => {
          let (meta, seq) = decode_meta_with_seq(&raw)?;
          if let Some(ts) = record_ts {
            let is_search = matches!(meta.kind, ValkeyType::Hash | ValkeyType::Json);
            let ext_ver = (meta.kind == ValkeyType::Hash
              && meta.encoding_tag() == HASH_ENC_EXTERNAL)
              .then_some(meta.version);
            self.record_meta_state(ts, mk, seq, is_search, Some(ext_ver));
          }
          meta_li.push(Some((meta, seq)));
        }
        None => {
          if let Some(ts) = record_ts {
            self.record_meta_state(ts, mk, 0, false, Some(None));
          }
          meta_li.push(None);
        }
      }
    }
    Ok(meta_li)
  }

  /// Loads metadata rows from already built metadata keys.
  async fn fetch_meta_key_view(
    &self,
    view: &View<'_, B>,
    meta_key_li: Vec<Vec<u8>>,
  ) -> Result<Vec<Option<ValkeyMeta>>> {
    Ok(
      self
        .fetch_meta_key_with_seq_view(view, meta_key_li)
        .await?
        .into_iter()
        .map(|slot| slot.map(|(meta, _)| meta))
        .collect(),
    )
  }

  /// Loads metadata rows together with persisted `mod_seq` and lazy-expiry split.
  pub async fn load_meta_with_seq_view(
    &self,
    view: &View<'_, B>,
    key_li: &[Vec<u8>],
  ) -> Result<(Vec<Option<(ValkeyMeta, u32)>>, crate::ExpiredLi)> {
    let key_ref_li: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
    let meta_key_li: Vec<Vec<u8>> = key_ref_li.iter().map(|key| self.meta_key_of(key)).collect();
    let mut meta_li = self.fetch_meta_key_with_seq_view(view, meta_key_li).await?;
    let mut ttl_relevant = false;
    for slot in meta_li.iter().flatten() {
      if slot.0.expire_at_ms != 0 || hash_has_deadline(&slot.0)? {
        ttl_relevant = true;
        break;
      }
    }
    let now = self.expiry_now_ms(view, ttl_relevant).await?;
    let mut expired_li = Vec::new();
    for (key, slot) in key_ref_li.iter().zip(meta_li.iter_mut()) {
      let expired = match slot.as_ref() {
        Some((meta, _)) => is_expired(meta, now) || hash_all_expired(meta, now)?,
        None => false,
      };
      if !expired {
        continue;
      }
      if let Some((meta, _)) = slot.take() {
        expired_li.push((key.to_vec(), meta));
      }
    }
    Ok((meta_li, expired_li))
  }

  /// Records `(mod_seq, is_search_kind, ext_hash_version)` observed for `meta_key` under `start_ts`.
  pub(crate) fn record_meta_state(
    &self,
    start_ts: u64,
    meta_key: Vec<u8>,
    seq: u32,
    is_search: bool,
    ext_hash_version: Option<Option<u64>>,
  ) {
    if multi_txn_start_ts::<B>() == Some(start_ts) {
      let _ = with_active_batch::<B, ()>(|batch| {
        if is_search
          && let Some(user_key) = parse_meta_key(&meta_key).map(|parsed| parsed.key.to_vec())
          && !batch.expired_search_li.iter().any(|k| k == &user_key)
        {
          batch.expired_search_li.push(user_key);
        }
        let prev = batch
          .meta_seq_map
          .get(&meta_key)
          .copied()
          .unwrap_or_default();
        batch.meta_seq_map.insert(
          meta_key,
          MetaSeqEntry {
            seq,
            is_search: is_search || prev.is_search,
            ext_hash_version: prev.ext_hash_version.or(ext_hash_version),
          },
        );
      });
      return;
    }
    let mut map = self.meta_seq_map.borrow_mut();
    if !map.contains_key(&start_ts)
      && map.len() >= META_SEQ_BUCKET_CAP
      && let Some(evict_ts) = map.keys().find(|&&ts| ts != start_ts).copied()
    {
      map.remove(&evict_ts);
    }
    let bucket = map.entry(start_ts).or_default();
    let prev = bucket.get(&meta_key).copied().unwrap_or_default();
    bucket.insert(
      meta_key,
      MetaSeqEntry {
        seq,
        is_search: is_search || prev.is_search,
        ext_hash_version: prev.ext_hash_version.or(ext_hash_version),
      },
    );
  }

  /// Reads the last observed `mod_seq` of `meta_key` under `start_ts`.
  pub(crate) fn recorded_meta_seq(&self, start_ts: u64, meta_key: &[u8]) -> u32 {
    if multi_txn_start_ts::<B>() == Some(start_ts) {
      return with_active_batch::<B, u32>(|batch| {
        batch
          .meta_seq_map
          .get(meta_key)
          .map_or(0, |entry| entry.seq)
      })
      .unwrap_or(0);
    }
    self
      .meta_seq_map
      .borrow()
      .get(&start_ts)
      .and_then(|inner| inner.get(meta_key))
      .map_or(0, |entry| entry.seq)
  }

  /// Returns the initial pre-mutation external Hash version observed for `meta_key` under `start_ts`.
  #[must_use]
  pub fn recorded_ext_hash_version(&self, start_ts: u64, meta_key: &[u8]) -> Option<u64> {
    if multi_txn_start_ts::<B>() == Some(start_ts) {
      return with_active_batch::<B, Option<u64>>(|batch| {
        batch
          .meta_seq_map
          .get(meta_key)
          .and_then(|entry| entry.ext_hash_version.flatten())
      })
      .flatten();
    }
    self
      .meta_seq_map
      .borrow()
      .get(&start_ts)
      .and_then(|inner| inner.get(meta_key))
      .and_then(|entry| entry.ext_hash_version.flatten())
  }

  /// Collects user keys whose old Hash/Json metadata row was deleted or
  /// overwritten by another type in `mutation_li` under `NoHook`.
  pub(crate) fn dropped_search_key_li(
    &self,
    start_ts: u64,
    mutation_li: &[MutationEntry],
  ) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    for entry in mutation_li {
      if !matches!(entry.op, MutOp::Put | MutOp::Delete) {
        continue;
      }
      let Some(parsed) = parse_meta_key(&entry.key) else {
        continue;
      };
      let was_search = if multi_txn_start_ts::<B>() == Some(start_ts) {
        with_active_batch::<B, bool>(|batch| {
          batch
            .meta_seq_map
            .get(&entry.key)
            .is_some_and(|entry| entry.is_search)
            || batch
              .expired_search_li
              .iter()
              .any(|k| k.as_slice() == parsed.key)
        })
        .unwrap_or(false)
      } else {
        self
          .meta_seq_map
          .borrow()
          .get(&start_ts)
          .and_then(|inner| inner.get(&entry.key))
          .is_some_and(|entry| entry.is_search)
      };
      if !was_search {
        continue;
      }
      let kept_search = entry.op == MutOp::Put
        && decode_meta_with_seq(&entry.value)
          .is_ok_and(|(meta, _)| matches!(meta.kind, ValkeyType::Hash | ValkeyType::Json));
      if !kept_search {
        let key_vec = parsed.key.to_vec();
        if !out.contains(&key_vec) {
          out.push(key_vec);
        }
      }
    }
    out
  }

  /// Drops cached metadata sequence entries after `start_ts` finished.
  pub(crate) fn clear_meta_state(&self, start_ts: u64) {
    self.meta_seq_map.borrow_mut().remove(&start_ts);
    self.clear_mem_pending(start_ts);
    self.clear_txn_read(start_ts);
    self.clear_mem_prefetch(start_ts);
  }

  /// Loads metadata rows through `view`, splitting out expired containers.
  ///
  /// Expired slots become `None` and their metadata is returned so the caller
  /// can either discard it inside the same transaction or clean it up in a
  /// separate conflict-checked transaction.
  pub async fn load_meta_view(&self, view: &View<'_, B>, key_li: &[Vec<u8>]) -> Result<MetaLoad> {
    let key_ref_li: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
    let meta_key_li: Vec<Vec<u8>> = key_ref_li.iter().map(|key| self.meta_key_of(key)).collect();
    self
      .load_meta_view_by_meta_key(view, &key_ref_li, meta_key_li)
      .await
  }

  /// Loads metadata rows through `view`, returning both expired splits and the evaluation clock.
  pub(crate) async fn load_meta_view_with_now(
    &self,
    view: &View<'_, B>,
    key_li: &[Vec<u8>],
  ) -> Result<(MetaLoad, u64)> {
    let key_ref_li: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
    let meta_key_li: Vec<Vec<u8>> = key_ref_li.iter().map(|key| self.meta_key_of(key)).collect();
    self
      .load_meta_view_by_meta_key_with_now(view, &key_ref_li, meta_key_li)
      .await
  }

  /// Loads metadata rows for keys whose metadata keys are already built.
  pub(crate) async fn load_meta_view_by_meta_key(
    &self,
    view: &View<'_, B>,
    key_li: &[&[u8]],
    meta_key_li: Vec<Vec<u8>>,
  ) -> Result<MetaLoad> {
    let (load, _) = self
      .load_meta_view_by_meta_key_with_now(view, key_li, meta_key_li)
      .await?;
    Ok(load)
  }

  /// Loads metadata rows for built metadata keys along with the evaluation clock.
  async fn load_meta_view_by_meta_key_with_now(
    &self,
    view: &View<'_, B>,
    key_li: &[&[u8]],
    meta_key_li: Vec<Vec<u8>>,
  ) -> Result<(MetaLoad, u64)> {
    if key_li.len() != meta_key_li.len() {
      return Err(Error::CorruptMeta);
    }
    let mut meta_li = self.fetch_meta_key_view(view, meta_key_li).await?;
    let mut ttl_relevant = false;
    for meta in meta_li.iter().flatten() {
      if meta.expire_at_ms != 0 || hash_has_deadline(meta)? {
        ttl_relevant = true;
        break;
      }
    }
    let now = self.expiry_now_ms(view, ttl_relevant).await?;
    let mut expired_li = Vec::new();
    for (key, slot) in key_li.iter().zip(meta_li.iter_mut()) {
      let expired = match slot.as_ref() {
        Some(meta) => is_expired(meta, now) || hash_all_expired(meta, now)?,
        None => false,
      };
      if !expired {
        continue;
      }
      if let Some(meta) = slot.take() {
        expired_li.push((key.to_vec(), meta));
      }
    }
    Ok(((meta_li, expired_li), now))
  }

  /// Expiry clock of one read view.
  ///
  /// A checked point read reuses its cached snapshot timestamp, so its
  /// `now_ms` stops advancing whenever the engine sees no newer TSO. That is
  /// harmless for data consistency but would keep an already expired key
  /// readable, so a read that actually loads a TTL asks PD for a fresh
  /// timestamp first. A transaction view and a leader snapshot already carry
  /// a current timestamp and never pay the extra round trip.
  pub(crate) async fn expiry_now_ms(&self, view: &View<'_, B>, ttl_relevant: bool) -> Result<u64> {
    if let Some(clock) = self.clock {
      return Ok(clock());
    }
    if !ttl_relevant {
      return Ok(view.now_ms());
    }
    match view {
      View::Snapshot { mode, .. } if *mode == ReadMode::RcCheckTs => {
        let ts = self.backend.tso().await?;
        self.last_ts.set(ts);
        Ok(tso_physical_ms(ts))
      }
      _ => Ok(view.now_ms()),
    }
  }
}
