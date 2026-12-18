//! Member-ordered input streams of the streaming algebra merge.
//!
//! An inline source buffers its rows whole; an external source streams its
//! member-order data range page by page, so the merge holds one bounded page
//! per source instead of the whole result.

use std::collections::VecDeque;

use anydb_kv::KvClient;

use super::ZSET_BATCH_MAX;
use crate::{
  Error, Result, ValkeyStore,
  store::View,
  zset::{ZItem, zset_data_end, zset_data_start, zset_score_decode},
};

/// One member-ordered input of a streaming algebra merge.
pub(super) struct ZMergeStream<'a, B: KvClient + 'static> {
  store: &'a ValkeyStore<B>,
  view: &'a View<'a, B>,
  /// Where the remaining rows come from.
  input: ZMergeInput,
  /// Buffered rows in member order, oldest first.
  buffer: VecDeque<(Vec<u8>, f64)>,
}

/// Remaining source of one merge stream.
enum ZMergeInput {
  /// Every row is already buffered.
  Buffered,
  /// Rows stream from the member-order data range of one version.
  External {
    /// Logical prefix every data row of the version starts with.
    prefix: Vec<u8>,
    /// Exclusive end of the data range.
    end: Vec<u8>,
    /// Cursor just past the last returned row, `None` once exhausted.
    cursor: Option<Vec<u8>>,
  },
}

impl<'a, B: KvClient + 'static> ZMergeStream<'a, B> {
  /// Stream with no rows at all.
  pub(super) fn empty(store: &'a ValkeyStore<B>, view: &'a View<'a, B>) -> Self {
    Self {
      store,
      view,
      input: ZMergeInput::Buffered,
      buffer: VecDeque::new(),
    }
  }

  /// Inline source whose rows are buffered whole and ordered by member.
  pub(super) fn inline(
    store: &'a ValkeyStore<B>,
    view: &'a View<'a, B>,
    item_li: Vec<ZItem>,
  ) -> Self {
    let buffer: VecDeque<(Vec<u8>, f64)> = item_li
      .into_iter()
      .map(|item| (item.member, item.score))
      .collect();
    Self {
      store,
      view,
      input: ZMergeInput::Buffered,
      buffer,
    }
  }

  /// External source streaming its member-order data range.
  pub(super) fn external(store: &'a ValkeyStore<B>, view: &'a View<'a, B>, version: u64) -> Self {
    let prefix = zset_data_start(store.org_id, store.phys_db.get(), version);
    let end = zset_data_end(store.org_id, store.phys_db.get(), version);
    let cursor = prefix.clone();
    Self {
      store,
      view,
      input: ZMergeInput::External {
        prefix,
        end,
        cursor: Some(cursor),
      },
      buffer: VecDeque::new(),
    }
  }

  /// Smallest buffered member, refilling from the scan when drained.
  pub(super) async fn head(&mut self) -> Result<Option<&(Vec<u8>, f64)>> {
    if self.buffer.is_empty() {
      self.fill().await?;
    }
    Ok(self.buffer.front())
  }

  /// Removes the smallest buffered member.
  pub(super) fn pop(&mut self) -> Option<(Vec<u8>, f64)> {
    self.buffer.pop_front()
  }

  /// Buffers the next page of an external scan.
  async fn fill(&mut self) -> Result<()> {
    let (prefix, end, cursor) = match &mut self.input {
      ZMergeInput::Buffered => return Ok(()),
      ZMergeInput::External {
        prefix,
        end,
        cursor,
      } => {
        let Some(cursor) = cursor.clone() else {
          return Ok(());
        };
        (prefix.clone(), end.clone(), cursor)
      }
    };
    let pair_li = self
      .store
      .view_scan(self.view, &cursor, &end, ZSET_BATCH_MAX as u32)
      .await?;
    if pair_li.is_empty() {
      if let ZMergeInput::External { cursor, .. } = &mut self.input {
        *cursor = None;
      }
      return Ok(());
    }
    let page_len = pair_li.len();
    let mut last = None;
    for (row_key, raw) in pair_li {
      let member = row_key
        .strip_prefix(prefix.as_slice())
        .ok_or(Error::CorruptZSet)?
        .to_vec();
      let score = zset_score_decode(&raw)?;
      self.buffer.push_back((member, score));
      last = Some(row_key);
    }
    let mut advanced = last.ok_or(Error::CorruptZSet)?;
    advanced.push(0);
    if let ZMergeInput::External { cursor, .. } = &mut self.input {
      *cursor = if page_len < ZSET_BATCH_MAX {
        None
      } else {
        Some(advanced)
      };
    }
    Ok(())
  }
}
