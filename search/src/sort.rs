//! Sortable field column index and bounded top-k selection.
//!
//! A `SORTABLE` field keeps one compact row per document in a per-field key
//! space ordered by `(encoded value, node)`. Values reuse the shared scalar
//! encoding for numbers and a byte-lexicographic escaping for text, so a sort
//! scan never reads document rows. The final window reads document rows only
//! for the `LIMIT` hits.

use core::cmp::Ordering;
use std::collections::BinaryHeap;

use anydb_base::{cpu, strinc};
use anydb_fts::DocSet;
use anydb_kv::{KvClient, TiKvTxn};
use anydb_valkey_store::zset_sortable_encode;
use ihash::{HashMap, HashSet, HashSetExt};

use crate::{
  codec::{SCAN_PAGE, norm_float, prefix_fail},
  document::FieldValue,
  error::{Error, Result},
  index::SearchIndex,
  key::ValkeySearchKey,
  option::SortOrder,
  plan::after_key,
  schema::FieldKind,
};

/// Trailing node id width of one sort row key.
const NODE_KEY_LEN: usize = size_of::<u64>();
/// Fixed width of one encoded numeric sort value.
const NUMERIC_VALUE_LEN: usize = size_of::<u64>();

/// Inputs of one bounded sort page query.
pub(crate) struct SortPage<'a> {
  /// Sortable field id.
  pub field_id: u32,
  /// Requested direction.
  pub order: SortOrder,
  /// Candidate nodes surviving every index filter.
  pub eligible: &'a DocSet,
  /// Candidate relevance score or distance kept in the sort tie breaker.
  pub score_map: &'a HashMap<u64, f64>,
  /// Total number of eligible candidates.
  pub total: usize,
  /// Number of leading entries skipped by `LIMIT`.
  pub offset: usize,
  /// Maximum number of returned entries.
  pub num: usize,
}

/// Whether one field kind maintains a sortable column.
#[must_use]
pub(crate) const fn sortable_kind(kind: &FieldKind) -> bool {
  matches!(
    kind,
    FieldKind::Text { .. } | FieldKind::Tag { .. } | FieldKind::Numeric
  )
}

/// Encodes one numeric sortable value with the shared scalar encoding.
#[must_use]
fn numeric_value(value: f64) -> [u8; NUMERIC_VALUE_LEN] {
  zset_sortable_encode(norm_float(value)).to_be_bytes()
}

/// Encodes one text sortable value in byte-lexicographic order.
///
/// Zero bytes escape to `00 01` and a `00 00` terminator keeps prefix order
/// identical to the original `str` order.
fn text_value(text: &str) -> Vec<u8> {
  let byte_li = text.as_bytes();
  let mut out = Vec::with_capacity(byte_li.len().saturating_add(2));
  for &byte in byte_li {
    if byte == 0 {
      out.push(0);
      out.push(1);
    } else {
      out.push(byte);
    }
  }
  out.extend_from_slice(&[0, 0]);
  out
}

/// Builds the column row key of one field value.
fn row_key(
  key: &ValkeySearchKey,
  index_id: u64,
  field_id: u32,
  value: &FieldValue,
  node_id: u64,
) -> Option<Vec<u8>> {
  match value {
    FieldValue::Number(value) => {
      Some(key.sort_key(index_id, field_id, &numeric_value(*value), node_id))
    }
    FieldValue::Text(text) | FieldValue::Tag(text) => {
      Some(key.sort_key(index_id, field_id, &text_value(text), node_id))
    }
    FieldValue::Vector(_) => None,
  }
}

/// Writes one sortable column row.
pub(crate) fn put_row<B: KvClient + Clone + 'static>(
  index: &SearchIndex,
  txn: &mut TiKvTxn<B>,
  field_id: u32,
  value: &FieldValue,
  node_id: u64,
) -> Result<()> {
  if let Some(key) = row_key(index.key(), index.index_id(), field_id, value, node_id) {
    txn.put(&key, &[])?;
  }
  Ok(())
}

/// Removes one sortable column row.
pub(crate) fn delete_row<B: KvClient + Clone + 'static>(
  index: &SearchIndex,
  txn: &mut TiKvTxn<B>,
  field_id: u32,
  value: &FieldValue,
  node_id: u64,
) -> Result<()> {
  if let Some(key) = row_key(index.key(), index.index_id(), field_id, value, node_id) {
    txn.delete(&key)?;
  }
  Ok(())
}

/// One candidate retained by the bounded sort heap.
#[derive(Debug, Clone)]
struct SortHit {
  node_id: u64,
  score: f64,
  value: Option<Vec<u8>>,
  desc: bool,
}

impl SortHit {
  /// Total result order: null last, field value, score descending, node ascending.
  fn result_cmp(&self, other: &Self) -> Ordering {
    let value_order = match (&self.value, &other.value) {
      (None, None) => Ordering::Equal,
      (None, Some(_)) => Ordering::Greater,
      (Some(_), None) => Ordering::Less,
      (Some(left), Some(right)) => {
        let order = left.cmp(right);
        if self.desc { order.reverse() } else { order }
      }
    };
    value_order
      .then_with(|| other.score.total_cmp(&self.score))
      .then_with(|| self.node_id.cmp(&other.node_id))
  }
}

impl PartialEq for SortHit {
  fn eq(&self, other: &Self) -> bool {
    self.result_cmp(other) == Ordering::Equal
  }
}

impl Eq for SortHit {}

impl PartialOrd for SortHit {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for SortHit {
  fn cmp(&self, other: &Self) -> Ordering {
    self.result_cmp(other)
  }
}

/// Retains the best `cap` entries of a max-heap whose root is the worst.
fn push_bounded(heap: &mut BinaryHeap<SortHit>, cap: usize, hit: SortHit) {
  if cap == 0 {
    return;
  }
  if heap.len() < cap {
    heap.push(hit);
  } else if let Some(worst) = heap.peek()
    && hit < *worst
  {
    heap.pop();
    heap.push(hit);
  }
}

/// Consumes one sort row, returning whether the scan may stop early.
fn visit_row(
  prefix: &[u8],
  key: &[u8],
  page: &SortPage<'_>,
  cap: usize,
  heap: &mut BinaryHeap<SortHit>,
) -> Result<bool> {
  let rest = key
    .strip_prefix(prefix)
    .ok_or_else(|| Error::Corrupt(Box::from("sort key prefix")))?;
  let value_len = rest
    .len()
    .checked_sub(NODE_KEY_LEN)
    .ok_or_else(|| Error::Corrupt(Box::from("sort key width")))?;
  let value = &rest[..value_len];
  let node_raw: [u8; NODE_KEY_LEN] = rest[value_len..]
    .try_into()
    .map_err(|_| Error::Corrupt(Box::from("sort key width")))?;
  let node_id = u64::from_be_bytes(node_raw);
  if heap.len() == cap
    && let Some(worst) = heap.peek()
    && let Some(worst_value) = worst.value.as_deref()
  {
    let stop = match page.order {
      SortOrder::Asc => value > worst_value,
      SortOrder::Desc => value < worst_value,
    };
    if stop {
      return Ok(true);
    }
  }
  if page.eligible.contains(node_id) {
    let score = *page
      .score_map
      .get(&node_id)
      .ok_or_else(|| Error::Corrupt(Box::from("sort score missing")))?;
    push_bounded(
      heap,
      cap,
      SortHit {
        node_id,
        score,
        value: Some(value.to_vec()),
        desc: page.order == SortOrder::Desc,
      },
    );
  }
  Ok(false)
}

/// Returns the requested `LIMIT` page in sort order without reading documents.
///
/// Only `offset + num` candidates are retained, and the sort index scan stops
/// once no later row can enter the retained window. Null field values follow
/// every present value in both directions, ordered by score and node id.
pub(crate) async fn top_k_page<B: KvClient + Clone + 'static>(
  index: &SearchIndex,
  txn: &mut TiKvTxn<B>,
  page: &SortPage<'_>,
) -> Result<Vec<(u64, f64)>> {
  if page.num == 0 || page.offset >= page.total {
    return Ok(Vec::new());
  }
  let cap = page.offset.saturating_add(page.num).min(page.total);
  let prefix = index.key().sort_prefix(index.index_id(), page.field_id);
  let end = strinc(&prefix).ok_or_else(prefix_fail)?;
  let mut heap = BinaryHeap::with_capacity(cap.saturating_add(1));
  if page.order == SortOrder::Asc {
    let mut cursor = prefix.clone();
    loop {
      cpu::checkpoint()?;
      let row_li = txn.scan(&cursor, &end, SCAN_PAGE).await?;
      let Some((last, _)) = row_li.last() else {
        break;
      };
      let short = row_li.len() < SCAN_PAGE as usize;
      let mut stop = false;
      for (key, _) in &row_li {
        cpu::checkpoint()?;
        if visit_row(&prefix, key, page, cap, &mut heap)? {
          stop = true;
          break;
        }
      }
      if stop || short {
        break;
      }
      cursor = after_key(last);
    }
  } else {
    let mut upper = end;
    loop {
      cpu::checkpoint()?;
      let row_li = txn.scan_reverse(&prefix, &upper, SCAN_PAGE).await?;
      let Some((last, _)) = row_li.last() else {
        break;
      };
      let short = row_li.len() < SCAN_PAGE as usize;
      let mut stop = false;
      for (key, _) in &row_li {
        cpu::checkpoint()?;
        if visit_row(&prefix, key, page, cap, &mut heap)? {
          stop = true;
          break;
        }
      }
      if stop || short {
        break;
      }
      // The last descending key is the exclusive upper bound of the next page.
      upper = last.clone();
    }
  }
  let mut entry_li = heap.into_vec();
  if entry_li.len() < cap {
    // The scan exhausted every present value, so all retained present entries
    // are the complete non-null set. Remaining eligible nodes are nulls.
    let mut present = HashSet::with_capacity(entry_li.len());
    for entry in &entry_li {
      present.insert(entry.node_id);
    }
    let remaining = cap - entry_li.len();
    let mut null_heap = BinaryHeap::with_capacity(remaining.saturating_add(1));
    for node_id in page.eligible.iter() {
      cpu::checkpoint()?;
      if present.contains(&node_id) {
        continue;
      }
      let score = *page
        .score_map
        .get(&node_id)
        .ok_or_else(|| Error::Corrupt(Box::from("sort score missing")))?;
      push_bounded(
        &mut null_heap,
        remaining,
        SortHit {
          node_id,
          score,
          value: None,
          desc: page.order == SortOrder::Desc,
        },
      );
    }
    entry_li.extend(null_heap.into_vec());
  }
  entry_li.sort();
  let start = page.offset.min(entry_li.len());
  let stop = start.saturating_add(page.num).min(entry_li.len());
  Ok(
    entry_li[start..stop]
      .iter()
      .map(|entry| (entry.node_id, entry.score))
      .collect(),
  )
}
