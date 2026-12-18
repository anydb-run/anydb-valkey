//! Exact and HNSW vector candidate evaluation for `FT.SEARCH`.

use core::cmp::Ordering;
use std::collections::BinaryHeap;

use anydb_base::{TimeoutBudget, cpu};
use anydb_fts::DocSet;
use anydb_index::VectorMetric;
use anydb_kv::{KvClient, TiKvTxn};

use crate::{
  codec::SCAN_PAGE,
  error::{Error, Result},
  index::SearchIndex,
  param::ParamBag,
  plan::{resolve_param, scan_vector_field},
  query::{KnnClause, MAX_KNN_K},
  schema::FieldKind,
  vector::{VectorAlgo, distance},
};

/// Largest number of KNN candidates requested before filter intersection.
const KNN_OVERFETCH: usize = 8;
/// Smallest eligible set always served by direct batch vector pre-filtering.
const PREFILTER_SMALL_LEN: usize = 32;
/// Largest eligible set considered for selective batch vector pre-filtering.
const PREFILTER_MAX_LEN: usize = SCAN_PAGE as usize;
/// Selectivity denominator (`1 / 20 = 5%`) triggering exact batch pre-filtering.
const PREFILTER_SELECTIVITY_DENOM: usize = 20;
/// Maximum HNSW expansion request before falling back to exact vector evaluation.
const HNSW_FILTER_CAP: usize = 2_048;

/// Parameters of one exact vector KNN evaluation.
struct ExactVectorQuery<'a> {
  field_id: u32,
  dim: usize,
  metric: VectorMetric,
  value: &'a [f32],
  k: usize,
  vec_cnt: usize,
}

/// Bounded max-heap item retaining the `k` smallest `(distance, node_id)` hits.
#[derive(Debug, Clone, Copy)]
struct ExactHit {
  node_id: u64,
  distance: f64,
}

impl ExactHit {
  fn ord_key(self) -> f64 {
    if self.distance.is_nan() {
      f64::INFINITY
    } else {
      self.distance
    }
  }
}

impl PartialEq for ExactHit {
  fn eq(&self, other: &Self) -> bool {
    self.node_id == other.node_id && self.ord_key().total_cmp(&other.ord_key()) == Ordering::Equal
  }
}

impl Eq for ExactHit {}

impl PartialOrd for ExactHit {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for ExactHit {
  fn cmp(&self, other: &Self) -> Ordering {
    self
      .ord_key()
      .total_cmp(&other.ord_key())
      .then_with(|| self.node_id.cmp(&other.node_id))
  }
}

fn push_top_k(heap: &mut BinaryHeap<ExactHit>, k: usize, node_id: u64, distance: f64) {
  if k == 0 {
    return;
  }
  let candidate = ExactHit { node_id, distance };
  if heap.len() < k {
    heap.push(candidate);
  } else if let Some(&worst) = heap.peek()
    && candidate < worst
  {
    heap.pop();
    heap.push(candidate);
  }
}

fn finish_top_k(heap: BinaryHeap<ExactHit>) -> Vec<(u64, f64)> {
  let mut hit_li: Vec<ExactHit> = heap.into_iter().collect();
  hit_li.sort();
  hit_li
    .into_iter()
    .map(|hit| (hit.node_id, hit.distance))
    .collect()
}

async fn score_batch_chunk<B: KvClient + Clone + 'static>(
  txn: &mut TiKvTxn<B>,
  query: &ExactVectorQuery<'_>,
  node_li: &[u64],
  key_li: &[Vec<u8>],
  heap: &mut BinaryHeap<ExactHit>,
) -> Result<()> {
  let raw_li = txn.batch_get(key_li).await?;
  for (&node_id, raw) in node_li.iter().zip(raw_li) {
    cpu::checkpoint()?;
    let Some(raw) = raw else {
      continue;
    };
    let vector = anydb_index::decode_vector(&raw)?;
    if vector.len() != query.dim {
      continue;
    }
    let dist = distance(query.metric, query.value, &vector)?;
    push_top_k(heap, query.k, node_id, dist);
  }
  Ok(())
}

/// Evaluates exact KNN by batch-reading persisted vectors of `filter_set`.
async fn exact_batch_knn<B: KvClient + Clone + 'static>(
  index: &SearchIndex,
  txn: &mut TiKvTxn<B>,
  query: &ExactVectorQuery<'_>,
  filter_set: &DocSet,
) -> Result<Vec<(u64, f64)>> {
  let mut heap = BinaryHeap::with_capacity(query.k.saturating_add(1));
  let mut node_chunk = Vec::with_capacity(SCAN_PAGE as usize);
  let mut key_chunk = Vec::with_capacity(SCAN_PAGE as usize);
  for node_id in filter_set.iter() {
    cpu::checkpoint()?;
    node_chunk.push(node_id);
    key_chunk.push(index.vector_key(query.field_id, node_id));
    if key_chunk.len() >= SCAN_PAGE as usize {
      score_batch_chunk(txn, query, &node_chunk, &key_chunk, &mut heap).await?;
      node_chunk.clear();
      key_chunk.clear();
    }
  }
  if !key_chunk.is_empty() {
    score_batch_chunk(txn, query, &node_chunk, &key_chunk, &mut heap).await?;
  }
  Ok(finish_top_k(heap))
}

/// Evaluates exact KNN by scanning persisted vectors and keeping `filter_set`.
async fn exact_scan_knn<B: KvClient + Clone + 'static>(
  index: &SearchIndex,
  txn: &mut TiKvTxn<B>,
  query: &ExactVectorQuery<'_>,
  filter_set: &DocSet,
) -> Result<Vec<(u64, f64)>> {
  let mut heap = BinaryHeap::with_capacity(query.k.saturating_add(1));
  scan_vector_field(index, txn, query.field_id, query.dim, |node_id, vector| {
    if filter_set.contains(node_id) {
      let dist = distance(query.metric, query.value, vector)?;
      push_top_k(&mut heap, query.k, node_id, dist);
    }
    Ok(())
  })
  .await?;
  Ok(finish_top_k(heap))
}

/// Picks the cheaper exact vector evaluation between batch lookup and prefix scan.
async fn exact_knn<B: KvClient + Clone + 'static>(
  index: &SearchIndex,
  txn: &mut TiKvTxn<B>,
  query: &ExactVectorQuery<'_>,
  filter_set: &DocSet,
) -> Result<Vec<(u64, f64)>> {
  let filter_len = usize::try_from(filter_set.len()).unwrap_or(usize::MAX);
  if filter_len <= query.vec_cnt / 2
    || (filter_len <= PREFILTER_SMALL_LEN && filter_len <= query.vec_cnt)
  {
    exact_batch_knn(index, txn, query, filter_set).await
  } else {
    exact_scan_knn(index, txn, query, filter_set).await
  }
}

/// Runs the KNN stage and intersects it with the eligible document set.
///
/// The eligible set already carries the boolean filter, `INKEYS` and numeric
/// `FILTER`, so truncation to `knn.k` happens only after every restriction.
pub(crate) async fn knn_candidate_li<B: KvClient + Clone + 'static>(
  index: &SearchIndex,
  txn: &mut TiKvTxn<B>,
  knn: &KnnClause,
  bag: &ParamBag,
  filter_set: &DocSet,
  budget: TimeoutBudget,
) -> Result<Vec<(u64, f64)>> {
  let (field_id, spec) = index.field(&knn.field)?;
  let (algo, dim, metric) = match &spec.kind {
    FieldKind::Vector {
      algo, dim, metric, ..
    } => (*algo, *dim, *metric),
    _ => {
      return Err(Error::FieldType {
        field: knn.field.clone(),
        expected: "VECTOR",
      });
    }
  };
  let value = resolve_param(bag, &knn.param, dim)?;
  if filter_set.is_empty() || knn.k == 0 {
    return Ok(Vec::new());
  }
  let (doc_cnt, _) = index.index_stat(txn).await?;
  if doc_cnt == 0 {
    return Ok(Vec::new());
  }
  let vec_doc_cnt = index.field_stat(txn, field_id).await?.doc_cnt;
  if vec_doc_cnt == 0 {
    return Ok(Vec::new());
  }
  let vec_cnt = usize::try_from(vec_doc_cnt)
    .map_err(|_| Error::Corrupt(Box::from("document count overflow")))?;
  let exact_query = ExactVectorQuery {
    field_id,
    dim,
    metric,
    value: &value,
    k: knn.k,
    vec_cnt,
  };
  if algo == VectorAlgo::Flat {
    return exact_knn(index, txn, &exact_query, filter_set).await;
  }
  let filter_all = filter_set.len() == doc_cnt;
  let filter_len = usize::try_from(filter_set.len()).unwrap_or(usize::MAX);
  let use_prefilter = !filter_all
    && (filter_len <= PREFILTER_SMALL_LEN
      || (filter_len <= PREFILTER_MAX_LEN
        && (filter_len.saturating_mul(PREFILTER_SELECTIVITY_DENOM) <= vec_cnt
          || filter_len <= knn.k.saturating_mul(2))));
  if use_prefilter {
    if filter_len <= vec_cnt {
      return exact_batch_knn(index, txn, &exact_query, filter_set).await;
    }
    return exact_scan_knn(index, txn, &exact_query, filter_set).await;
  }
  let vec_cap = vec_cnt.clamp(1, MAX_KNN_K);
  let hnsw_cap = if filter_all {
    vec_cap
  } else {
    vec_cap
      .min(HNSW_FILTER_CAP)
      .min(filter_len.max(knn.k.saturating_mul(KNN_OVERFETCH)))
      .max(1)
  };
  let ef = knn
    .ef_runtime
    .or_else(|| spec.kind.vector_hnsw().map(|(_, _, ef_runtime)| ef_runtime))
    .unwrap_or(64);
  let hnsw = index.hnsw(field_id, spec, txn.client().clone(), 256)?;
  let mut req = if filter_all {
    knn
      .k
      .saturating_mul(KNN_OVERFETCH)
      .max(knn.k.saturating_add(64))
      .min(hnsw_cap)
  } else {
    let est_u128 = (knn.k as u128)
      .saturating_mul(vec_cnt as u128)
      .saturating_mul(2)
      / (filter_len.max(1) as u128);
    let est = usize::try_from(est_u128).unwrap_or(hnsw_cap);
    est
      .max(knn.k.saturating_mul(2))
      .max(PREFILTER_SMALL_LEN)
      .min(hnsw_cap)
  };
  let target = knn.k.min(if filter_all { vec_cnt } else { filter_len });
  let mut last_hit_cnt;
  let mut out = Vec::new();
  loop {
    cpu::checkpoint()?;
    let hit_li = hnsw
      .search_at(&value, req, ef, txn.start_ts(), budget)
      .await?;
    last_hit_cnt = hit_li.len();
    out.clear();
    for (node_id, distance) in &hit_li {
      cpu::checkpoint()?;
      if filter_all || filter_set.contains(*node_id) {
        out.push((*node_id, *distance));
        if out.len() >= knn.k {
          break;
        }
      }
    }
    // Widen progressively until `target` eligible nodes are found, HNSW reaches
    // its expansion cap, or the graph returns fewer hits than requested.
    if out.len() >= target || req >= hnsw_cap || last_hit_cnt < req {
      break;
    }
    req = req.saturating_mul(2).min(hnsw_cap);
  }
  if out.len() < target && last_hit_cnt < vec_cnt {
    return exact_knn(index, txn, &exact_query, filter_set).await;
  }
  Ok(out)
}
