//! Per-generation snapshot list and JSON baselines consumed by outbound encoders.
//!
//! A full resync cursor records every chunked or AutoID list and every external
//! JSON document it exports as one
//! immutable seed of a unique snapshot generation. Each encoder owns a
//! consumer cursor over one generation and drains only the seed events newer
//! than its cursor after its processed commit watermark reaches the snapshot
//! timestamp. Seeds are shared by reference through their raw encoded chunks.
//! Retention bounds only prune closed generations: the generation that is
//! still serving the snapshot and its active encoders is never dropped, so an
//! oversized list keeps a complete baseline instead of failing CDC later.

use std::{
  cell::{Cell, RefCell},
  collections::BTreeMap,
  ops::Bound,
  rc::Rc,
};

use anydb_valkey_store::{JsonLayout, PhysDb};

use super::OutboundCfg;

/// Soft byte content retained across closed snapshot generations.
///
/// The actively served generation is allowed to exceed this threshold because
/// dropping one of its list baselines would make the first incremental CDC
/// edit of that list unprojectable. Pruning only reclaims older closed
/// generations until the retained total falls back under the bound.
const MAX_SEED_BYTE_GLOBAL: usize = 32 * 1024 * 1024;
/// Largest number of retained generations across all scopes.
const MAX_GENERATION_CNT: usize = 64;
/// Largest number of retained generations inside one exported scope.
const MAX_SCOPE_GENERATION_CNT: usize = 4;

/// Raw chunk payload to encoded chunk rows of one list baseline.
pub(super) type RawChunkMap = BTreeMap<Vec<u8>, Vec<u8>>;

/// Complete content of one list version captured by a snapshot pass.
#[derive(Debug, Clone)]
pub(super) struct SnapshotListSeed {
  /// User key owning the list.
  pub(super) key: Vec<u8>,
  /// Live container version of the list.
  pub(super) version: u64,
  /// Snapshot timestamp that captured this baseline.
  pub(super) ts: u64,
  /// Encoded chunk rows keyed by their order payload.
  pub(super) raw_chunk_map: RawChunkMap,
  /// Accounted byte size of this seed.
  byte_cnt: usize,
}

impl SnapshotListSeed {
  /// Builds one seed with its byte accounting.
  pub(super) fn new(key: Vec<u8>, version: u64, ts: u64, raw_chunk_map: RawChunkMap) -> Self {
    let mut byte_cnt = key.len();
    for (payload, raw) in &raw_chunk_map {
      byte_cnt = byte_cnt
        .saturating_add(payload.len())
        .saturating_add(raw.len())
        .saturating_add(64);
    }
    Self {
      key,
      version,
      ts,
      raw_chunk_map,
      byte_cnt,
    }
  }
}

/// Complete row baseline of one external JSON version captured by a snapshot.
#[derive(Debug, Clone)]
pub(super) struct SnapshotJsonSeed {
  /// User key owning the document.
  pub(super) key: Vec<u8>,
  /// Live container version of the document.
  pub(super) version: u64,
  /// Snapshot timestamp that captured this baseline.
  pub(super) ts: u64,
  /// Row layout of the captured document.
  pub(super) layout: JsonLayout,
  /// External row payload mapped to its stored value bytes.
  pub(super) row_map: BTreeMap<Vec<u8>, Vec<u8>>,
  /// Accounted byte size of this seed.
  byte_cnt: usize,
}

impl SnapshotJsonSeed {
  /// Builds one JSON baseline seed with its byte accounting.
  pub(super) fn new(
    key: Vec<u8>,
    version: u64,
    ts: u64,
    layout: JsonLayout,
    row_map: BTreeMap<Vec<u8>, Vec<u8>>,
  ) -> Self {
    let mut byte_cnt = key.len();
    for (payload, raw) in &row_map {
      byte_cnt = byte_cnt
        .saturating_add(payload.len())
        .saturating_add(raw.len())
        .saturating_add(64);
    }
    Self {
      key,
      version,
      ts,
      layout,
      row_map,
      byte_cnt,
    }
  }
}

/// One seeded list entry and its event sequence.
#[derive(Debug)]
struct SeedEntry {
  seed: Rc<SnapshotListSeed>,
  seq: u64,
}

/// One seeded JSON entry and its event sequence.
#[derive(Debug)]
struct JsonSeedEntry {
  seed: Rc<SnapshotJsonSeed>,
  seq: u64,
}

/// Immutable snapshot baseline generation produced by one cursor.
#[derive(Debug)]
struct SeedGeneration {
  org_id: u64,
  db_id: u64,
  phys_db: PhysDb,
  ts: u64,
  active: usize,
  closed: bool,
  seq: u64,
  total_byte_cnt: usize,
  seed_map: BTreeMap<Vec<u8>, SeedEntry>,
  event_map: BTreeMap<u64, Vec<u8>>,
  json_seed_map: BTreeMap<Vec<u8>, JsonSeedEntry>,
  json_event_map: BTreeMap<u64, Vec<u8>>,
}

/// Per-encoder cursor over one snapshot generation event stream.
#[derive(Debug, Clone, Default)]
pub(super) struct SeedConsumer {
  generation: Option<Rc<RefCell<SeedGeneration>>>,
  generation_id: u64,
  seq: u64,
}

type SeedKey = (u64, u64, PhysDb);
type GenerationRef = Rc<RefCell<SeedGeneration>>;
type GenerationMap = BTreeMap<u64, GenerationRef>;
type GenerationChoice = (u64, u64, GenerationRef);

thread_local! {
  /// Retained snapshot generations keyed by their unique identifier.
  static SEED_GENERATION: RefCell<GenerationMap> =
    const { RefCell::new(BTreeMap::new()) };
  /// Generation identifiers belonging to one exported scope.
  static SEED_SCOPE: RefCell<BTreeMap<SeedKey, Vec<u64>>> =
    const { RefCell::new(BTreeMap::new()) };
  /// Globally monotonic snapshot generation identifier.
  static SEED_NEXT_ID: Cell<u64> = const { Cell::new(1) };
}

fn scope_key(cfg: &OutboundCfg) -> SeedKey {
  (cfg.org_id.get(), cfg.db_id.get(), cfg.phys_db)
}

fn next_generation_id() -> u64 {
  SEED_NEXT_ID.with(|cell| {
    let next = cell.get().wrapping_add(1).max(1);
    cell.set(next);
    next
  })
}

/// Removes one generation from the scope index and shared registry.
fn unlink_generation(id: u64) {
  let removed = SEED_GENERATION.with(|cell| cell.borrow_mut().remove(&id));
  let Some(generation) = removed else {
    return;
  };
  let scope = {
    let generation = generation.borrow();
    (generation.org_id, generation.db_id, generation.phys_db)
  };
  SEED_SCOPE.with(|cell| {
    let mut map = cell.borrow_mut();
    if let Some(id_li) = map.get_mut(&scope) {
      id_li.retain(|current| *current != id);
      if id_li.is_empty() {
        map.remove(&scope);
      }
    }
  });
}

/// Oldest closed generation of one scope, excluding `protect_id`.
fn scope_victim(scope: SeedKey, protect_id: u64) -> Option<u64> {
  let id_li = SEED_SCOPE.with(|cell| cell.borrow().get(&scope).cloned())?;
  let mut best: Option<(u64, u64)> = None;
  for id in id_li {
    if id == protect_id {
      continue;
    }
    let generation = SEED_GENERATION.with(|cell| cell.borrow().get(&id).cloned());
    let Some(generation) = generation else {
      continue;
    };
    let generation = generation.borrow();
    if !generation.closed {
      continue;
    }
    let key = (generation.ts, id);
    if best.is_none_or(|current| key < current) {
      best = Some(key);
    }
  }
  best.map(|(_, id)| id)
}

/// Oldest closed generation across every scope, excluding `protect_id`.
fn global_victim(protect_id: u64) -> Option<u64> {
  let id_li: Vec<u64> = SEED_GENERATION.with(|cell| cell.borrow().keys().copied().collect());
  let mut best: Option<(u64, u64)> = None;
  for id in id_li {
    if id == protect_id {
      continue;
    }
    let generation = SEED_GENERATION.with(|cell| cell.borrow().get(&id).cloned());
    let Some(generation) = generation else {
      continue;
    };
    let generation = generation.borrow();
    if !generation.closed {
      continue;
    }
    let key = (generation.ts, id);
    if best.is_none_or(|current| key < current) {
      best = Some(key);
    }
  }
  best.map(|(_, id)| id)
}

/// Drops oldest closed generations until the retention bounds hold.
fn prune_generation(protect_id: u64, scope: SeedKey) {
  loop {
    let scope_len = SEED_SCOPE.with(|cell| cell.borrow().get(&scope).map_or(0, Vec::len));
    if scope_len <= MAX_SCOPE_GENERATION_CNT {
      break;
    }
    let Some(victim) = scope_victim(scope, protect_id) else {
      break;
    };
    unlink_generation(victim);
  }
  loop {
    let total = SEED_GENERATION.with(|cell| cell.borrow().len());
    if total <= MAX_GENERATION_CNT {
      break;
    }
    let Some(victim) = global_victim(protect_id) else {
      break;
    };
    unlink_generation(victim);
  }
}

/// Starts one snapshot generation for a cursor timestamp.
pub(super) fn snapshot_seed_begin(org_id: u64, db_id: u64, phys_db: PhysDb, ts: u64) -> u64 {
  let id = next_generation_id();
  let generation = Rc::new(RefCell::new(SeedGeneration {
    org_id,
    db_id,
    phys_db,
    ts,
    active: 1,
    closed: false,
    seq: 0,
    total_byte_cnt: 0,
    seed_map: BTreeMap::new(),
    event_map: BTreeMap::new(),
    json_seed_map: BTreeMap::new(),
    json_event_map: BTreeMap::new(),
  }));
  let scope = (org_id, db_id, phys_db);
  SEED_GENERATION.with(|cell| {
    cell.borrow_mut().insert(id, generation);
  });
  SEED_SCOPE.with(|cell| {
    cell.borrow_mut().entry(scope).or_default().push(id);
  });
  loop {
    let older: Option<u64> = SEED_SCOPE.with(|cell| {
      let map = cell.borrow();
      map.get(&scope).and_then(|id_li| {
        id_li
          .iter()
          .filter(|other| **other != id)
          .find(|other| {
            let generation = SEED_GENERATION.with(|gen_cell| gen_cell.borrow().get(other).cloned());
            generation.is_some_and(|generation| generation.borrow().closed)
          })
          .copied()
      })
    });
    let Some(older) = older else {
      break;
    };
    unlink_generation(older);
  }
  prune_generation(id, scope);
  id
}

/// Closes one snapshot generation after its cursor drains.
///
/// The generation stays visible to a late encoder until a newer generation or
/// the global retention bound supersedes it. Existing encoder consumers keep
/// their own reference counted handle independently.
pub(super) fn snapshot_seed_end(id: u64) {
  SEED_GENERATION.with(|cell| {
    let map = cell.borrow();
    let Some(generation) = map.get(&id) else {
      return;
    };
    let mut generation = generation.borrow_mut();
    generation.active = generation.active.saturating_sub(1);
    if generation.active == 0 {
      generation.closed = true;
    }
  });
}

/// Stores one list baseline inside one snapshot generation.
///
/// The active generation always keeps every baseline: an oversized list must
/// still be projected incrementally after the snapshot. Instead of dropping a
/// baseline, closed generations are pruned until the global soft bound holds.
pub(super) fn snapshot_seed_put(id: u64, seed: SnapshotListSeed) {
  SEED_GENERATION.with(|cell| {
    let generation = cell.borrow().get(&id).cloned();
    let Some(generation) = generation else {
      return;
    };
    let mut generation = generation.borrow_mut();
    if generation.closed || seed.ts != generation.ts {
      return;
    }
    let old_byte_cnt = generation
      .seed_map
      .get(&seed.key)
      .map_or(0, |entry| entry.seed.byte_cnt);
    let next_byte_cnt = generation
      .total_byte_cnt
      .saturating_sub(old_byte_cnt)
      .saturating_add(seed.byte_cnt);
    if let Some(old) = generation.seed_map.remove(&seed.key) {
      generation.event_map.remove(&old.seq);
    }
    let seq = generation.seq.wrapping_add(1).max(1);
    generation.seq = seq;
    generation.total_byte_cnt = next_byte_cnt;
    generation.event_map.insert(seq, seed.key.clone());
    generation.seed_map.insert(
      seed.key.clone(),
      SeedEntry {
        seed: Rc::new(seed),
        seq,
      },
    );
  });
  prune_seed_byte(id);
}

/// Stores one JSON row baseline inside one snapshot generation.
pub(super) fn snapshot_json_seed_put(id: u64, seed: SnapshotJsonSeed) {
  SEED_GENERATION.with(|cell| {
    let generation = cell.borrow().get(&id).cloned();
    let Some(generation) = generation else {
      return;
    };
    let mut generation = generation.borrow_mut();
    if generation.closed || seed.ts != generation.ts {
      return;
    }
    let old_byte_cnt = generation
      .json_seed_map
      .get(&seed.key)
      .map_or(0, |entry| entry.seed.byte_cnt);
    let next_byte_cnt = generation
      .total_byte_cnt
      .saturating_sub(old_byte_cnt)
      .saturating_add(seed.byte_cnt);
    if let Some(old) = generation.json_seed_map.remove(&seed.key) {
      generation.json_event_map.remove(&old.seq);
    }
    let seq = generation.seq.wrapping_add(1).max(1);
    generation.seq = seq;
    generation.total_byte_cnt = next_byte_cnt;
    generation.json_event_map.insert(seq, seed.key.clone());
    generation.json_seed_map.insert(
      seed.key.clone(),
      JsonSeedEntry {
        seed: Rc::new(seed),
        seq,
      },
    );
  });
  prune_seed_byte(id);
}

/// Prunes oldest closed generations until the retained bytes fit the soft bound.
fn prune_seed_byte(protect_id: u64) {
  loop {
    let total = SEED_GENERATION.with(|cell| {
      let map = cell.borrow();
      let mut total = 0_usize;
      for generation in map.values() {
        total = total.saturating_add(generation.borrow().total_byte_cnt);
      }
      total
    });
    if total <= MAX_SEED_BYTE_GLOBAL {
      return;
    }
    let Some(victim) = global_victim(protect_id) else {
      return;
    };
    unlink_generation(victim);
  }
}

/// Selects the newest eligible generation for one consumer cursor.
fn active_generation(
  cfg: &OutboundCfg,
  consumer: &mut SeedConsumer,
  watermark: u64,
) -> Option<GenerationRef> {
  let scope = scope_key(cfg);
  let candidate_li = SEED_SCOPE.with(|cell| cell.borrow().get(&scope).cloned());
  let mut chosen: Option<GenerationChoice> = None;
  if let Some(id_li) = candidate_li {
    for id in id_li {
      let generation = SEED_GENERATION.with(|cell| cell.borrow().get(&id).cloned());
      let Some(generation) = generation else {
        continue;
      };
      let ts = generation.borrow().ts;
      if ts > watermark {
        continue;
      }
      let replace = chosen
        .as_ref()
        .is_none_or(|(best_ts, best_id, _)| (ts, id) > (*best_ts, *best_id));
      if replace {
        chosen = Some((ts, id, generation));
      }
    }
  }
  if let Some(current) = consumer.generation.as_ref() {
    let current_ts = current.borrow().ts;
    if current_ts <= watermark {
      let current_key = (current_ts, consumer.generation_id);
      let replace = chosen
        .as_ref()
        .is_none_or(|(best_ts, best_id, _)| current_key > (*best_ts, *best_id));
      if replace {
        chosen = Some((current_ts, consumer.generation_id, Rc::clone(current)));
      }
    }
  }
  match chosen {
    Some((_, id, generation)) => {
      if consumer.generation_id != id {
        consumer.generation_id = id;
        consumer.seq = 0;
        consumer.generation = Some(Rc::clone(&generation));
      } else if consumer.generation.is_none() {
        consumer.generation = Some(Rc::clone(&generation));
      }
      Some(generation)
    }
    None => {
      let generation = consumer.generation.as_ref()?;
      if generation.borrow().ts > watermark {
        return None;
      }
      Some(Rc::clone(generation))
    }
  }
}

/// Drains the list seeds of the newest eligible generation past `consumer`.
///
/// Only generations whose timestamp is at or below `watermark` may deliver a
/// baseline. Each encoder owns its consumer cursor, so several encoders can
/// consume the same generation without sharing a revision or a seed position.
pub(super) fn snapshot_seed_sync(
  cfg: &OutboundCfg,
  consumer: &mut SeedConsumer,
  watermark: u64,
  out: &mut Vec<Rc<SnapshotListSeed>>,
) {
  let Some(active) = active_generation(cfg, consumer, watermark) else {
    return;
  };
  let generation = active.borrow();
  let mut max_seq = consumer.seq;
  for (seq, key) in generation
    .event_map
    .range((Bound::Excluded(consumer.seq), Bound::Unbounded))
  {
    if *seq > max_seq {
      max_seq = *seq;
    }
    let Some(entry) = generation.seed_map.get(key) else {
      continue;
    };
    if entry.seq == *seq {
      out.push(Rc::clone(&entry.seed));
    }
  }
  consumer.seq = max_seq;
}

/// Drains the JSON row seeds of the newest eligible generation past `consumer`.
pub(super) fn snapshot_json_seed_sync(
  cfg: &OutboundCfg,
  consumer: &mut SeedConsumer,
  watermark: u64,
  out: &mut Vec<Rc<SnapshotJsonSeed>>,
) {
  let Some(active) = active_generation(cfg, consumer, watermark) else {
    return;
  };
  let generation = active.borrow();
  let mut max_seq = consumer.seq;
  for (seq, key) in generation
    .json_event_map
    .range((Bound::Excluded(consumer.seq), Bound::Unbounded))
  {
    if *seq > max_seq {
      max_seq = *seq;
    }
    let Some(entry) = generation.json_seed_map.get(key) else {
      continue;
    };
    if entry.seq == *seq {
      out.push(Rc::clone(&entry.seed));
    }
  }
  consumer.seq = max_seq;
}
