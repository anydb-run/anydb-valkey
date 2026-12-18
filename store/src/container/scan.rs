//! Opaque metadata cursor scanning for `SCAN`, `KEYS` and `RANDOMKEY`.

use anydb_base::glob_match;
use anydb_kv::KvClient;

use super::{SCAN_MAX_COUNT, SCAN_WORK_FACTOR, ScanCfg, ScanCursor, ScanPage};
use crate::{
  Result, ValkeyStore, decode_meta,
  hash_meta::hash_all_expired,
  key::{meta_db_end, meta_db_prefix},
  rand::mix64,
  store::is_expired,
};

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `SCAN`: walks live metadata rows in opaque physical cursor order.
  ///
  /// The whole call reuses one snapshot, so a concurrent insert or region split
  /// never lets a key repeat or vanish mid-page. Expired rows are returned as
  /// absent and their cleanup is deferred to the background GC drain.
  pub async fn scan(&self, cursor: &ScanCursor, cfg: &ScanCfg) -> Result<ScanPage> {
    let count = cfg.page_size();
    let view = self.snapshot_view().await?;
    let now = self.now_ms(&view);
    let end = meta_db_end(self.org_id, self.phys_db.get());
    let bucket_mode = matches!(
      cursor,
      ScanCursor::BucketStart | ScanCursor::AfterBucket { .. }
    );
    let mut begin = match cursor {
      ScanCursor::Start | ScanCursor::BucketStart => {
        meta_db_prefix(self.org_id, self.phys_db.get())
      }
      ScanCursor::AfterKey { hash8, key } => {
        let mut next = self.meta_key_of_cursor(hash8, key);
        next.push(0);
        next
      }
      ScanCursor::AfterBucket { hash8 } => {
        let mut next = meta_db_prefix(self.org_id, self.phys_db.get());
        match u64::from_be_bytes(*hash8).checked_add(1) {
          Some(hash) => next.extend_from_slice(&hash.to_be_bytes()),
          None => next = end.clone(),
        }
        next
      }
    };
    let work_budget = count.saturating_mul(SCAN_WORK_FACTOR);
    let mut scanned = 0_usize;
    let mut key_li = Vec::with_capacity(count.min(SCAN_MAX_COUNT));
    let mut last = ScanCursor::start();
    let mut exhausted = false;
    let mut expired_li = Vec::new();
    loop {
      if !bucket_mode && (key_li.len() >= count || scanned >= work_budget) {
        break;
      }
      let need = if bucket_mode {
        count
      } else {
        (count - key_li.len()).min(work_budget - scanned)
      };
      let need = u32::try_from(need).unwrap_or(u32::MAX);
      let pair_li = self.view_scan(&view, &begin, &end, need).await?;
      if pair_li.is_empty() {
        exhausted = true;
        break;
      }
      let page_len = pair_li.len();
      let mut boundary = false;
      for (meta_key, raw) in pair_li {
        let (hash8, user_key) = self.split_meta_key(&meta_key)?;
        // A bucket-aligned page never splits a hash bucket: once the page is
        // full, a row from the next bucket ends the page before it is consumed
        // and the next call resumes at that bucket.
        if bucket_mode && key_li.len() >= count {
          if !matches!(&last, ScanCursor::AfterBucket { hash8: held } if *held == hash8) {
            boundary = true;
            break;
          }
        } else if !bucket_mode && key_li.len() >= count {
          break;
        }
        begin = meta_key.clone();
        begin.push(0);
        last = if bucket_mode {
          ScanCursor::AfterBucket { hash8 }
        } else {
          ScanCursor::AfterKey {
            hash8,
            key: user_key.to_vec(),
          }
        };
        let meta = decode_meta(&raw)?;
        // A hash without a container-level TTL can still have every field
        // expired; such a container is absent from the key space just like an
        // expired container.
        if is_expired(&meta, now) || hash_all_expired(&meta, now)? {
          expired_li.push((user_key.to_vec(), meta));
          continue;
        }
        if let Some(pattern) = cfg.pattern.as_deref()
          && !glob_match(pattern, user_key)
        {
          continue;
        }
        if let Some(tp) = cfg.type_filter
          && meta.kind.type_name() != tp.type_name()
        {
          continue;
        }
        key_li.push(user_key.to_vec());
      }
      scanned = scanned.saturating_add(page_len);
      if boundary {
        break;
      }
      if page_len < need as usize {
        exhausted = true;
        break;
      }
      if !bucket_mode && key_li.len() >= count {
        break;
      }
    }
    self.defer_expired(expired_li);
    Ok(ScanPage {
      cursor: if exhausted { ScanCursor::start() } else { last },
      key_li,
    })
  }

  /// `KEYS`: every live key matching one glob.
  pub async fn keys(&self, pattern: &[u8]) -> Result<Vec<Vec<u8>>> {
    let cfg = ScanCfg {
      pattern: Some(pattern.to_vec()),
      count: SCAN_MAX_COUNT,
      type_filter: None,
    };
    let mut cursor = ScanCursor::start();
    let mut out = Vec::new();
    loop {
      let page = self.scan(&cursor, &cfg).await?;
      out.extend(page.key_li);
      cursor = page.cursor;
      if cursor.is_start() {
        break;
      }
    }
    Ok(out)
  }

  /// `RANDOMKEY`: one live key sampled from a random physical cursor.
  pub async fn random_key(&self) -> Result<Option<Vec<u8>>> {
    let cfg = ScanCfg {
      pattern: None,
      count: 1,
      type_filter: None,
    };
    // The local counter seeds the cursor without a TSO round trip.
    let salt = mix64(self.next_sample_seed());
    let mut cursor = ScanCursor::AfterKey {
      hash8: salt.to_be_bytes(),
      key: Vec::new(),
    };
    let mut wrapped = false;
    loop {
      let page = self.scan(&cursor, &cfg).await?;
      if let Some(key) = page.key_li.into_iter().next() {
        return Ok(Some(key));
      }
      if !page.cursor.is_start() {
        // The page was exhausted by expired rows, so keep moving forward
        // instead of reporting an empty database.
        cursor = page.cursor;
        continue;
      }
      // The random start may have skipped the head of the keyspace; retry once
      // from the very beginning before answering `None`.
      if wrapped || cursor.is_start() {
        return Ok(None);
      }
      wrapped = true;
      cursor = ScanCursor::start();
    }
  }
}
