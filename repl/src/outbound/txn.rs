//! Explicit state of one outbound transaction streamed across CDC slices.
//!
//! The CDC pipeline may cut a transaction larger than `batch_max` into ordered
//! slices that share the same commit timestamp. The outbound encoder keeps only
//! the state that cannot be projected yet: orphan sub-rows waiting for their
//! container metadata, incomplete chunked JSON bodies and deferred key
//! deadlines. Every projected row is written to the reply stream immediately,
//! so a large transaction never buffers its full mutation list.

use std::{collections::BTreeMap, fmt, rc::Rc};

use anydb_base::{Tso, ValkeyKeyKind, cpu, parse_valkey_data_key};
use anydb_cdc::CdcChange;
use anydb_engine_spi::{CdcOrigin, ChangeOp, LogicalMutation, MutationChange};
use anydb_valkey_store::{JsonLayout, PhysDb, SubTag};

use super::ValkeyCdcEncoder;
use crate::error::{Error, Result};

/// Shared immutable chunk payload bytes accumulated by an open transaction.
pub(super) type ChunkBytes = Rc<[u8]>;

/// One JSON row payload with an optional after-image; `None` deletes the row.
pub(super) type JsonRowBytes = (Vec<u8>, Option<ChunkBytes>);

/// One owned mutation retained while its container metadata is still missing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PendingRow {
  /// Put or delete operation.
  pub(super) op: ChangeOp,
  /// Physical key.
  pub(super) key: Vec<u8>,
  /// After-image of a put, shared so folding into a chunked document never
  /// clones the value bytes again.
  pub(super) value: Option<ChunkBytes>,
  /// Before-image when the CDC source supplied one.
  pub(super) old_value: Option<ChunkBytes>,
  /// Transaction start timestamp.
  pub(super) start_ts: Tso,
  /// Transaction commit timestamp.
  pub(super) commit_ts: Tso,
  /// Replication origin tag.
  pub(super) origin: CdcOrigin,
}

impl PendingRow {
  /// Copies one borrowed logical mutation into owned transaction state.
  pub(super) fn from_mutation(mutation: &LogicalMutation<'_>) -> Self {
    Self {
      op: mutation.op(),
      key: mutation.key.to_vec(),
      value: mutation.value().map(Rc::<[u8]>::from),
      old_value: mutation.old_value.map(Rc::<[u8]>::from),
      start_ts: mutation.start_ts,
      commit_ts: mutation.commit_ts,
      origin: mutation.origin,
    }
  }

  /// Owned bytes retained by this staged row.
  pub(super) fn byte_cnt(&self) -> usize {
    let mut total = self.key.len();
    if let Some(value) = &self.value {
      total = total.saturating_add(value.len());
    }
    if let Some(value) = &self.old_value {
      total = total.saturating_add(value.len());
    }
    total
  }

  /// Borrows this owned row as a logical mutation.
  pub(super) fn as_mutation(&self) -> LogicalMutation<'_> {
    let change = match (self.op, self.value.as_deref()) {
      (ChangeOp::Put, Some(value)) => MutationChange::Put(value),
      (ChangeOp::Put, None) => MutationChange::Put(&[]),
      (ChangeOp::Delete, _) => MutationChange::Delete,
    };
    LogicalMutation {
      key: &self.key,
      change,
      old_value: self.old_value.as_deref(),
      start_ts: self.start_ts,
      commit_ts: self.commit_ts,
      origin: self.origin,
    }
  }
}

/// Shared orphan row retained by both the encoder queue and its undo journal.
pub(super) type PendingRef = Rc<PendingRow>;

/// Metadata head of one chunked JSON document spanning slices.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct TxnJsonHead {
  /// Metadata mutations retained until the document body is complete.
  pub(super) meta_li: Vec<PendingRow>,
  /// Declared byte length of the assembled document.
  pub(super) exact_len: i64,
  /// Row layout carried by the latest metadata row.
  pub(super) layout: Option<JsonLayout>,
  /// Whether the version was already live before this metadata row.
  pub(super) known: bool,
}

/// Row accumulator of one chunked JSON document spanning slices.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct TxnJsonState {
  /// Deferred metadata head of the document.
  pub(super) head: TxnJsonHead,
  /// Row payload and optional after-image observed so far; `None` deletes one
  /// member row.
  pub(super) row_li: Vec<JsonRowBytes>,
}

/// Cached complete row set of one live object-layout JSON version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct JsonDocCache {
  /// Layout of the cached document.
  pub(super) layout: JsonLayout,
  /// Row payload mapped to its standalone JSONB value.
  pub(super) row_map: BTreeMap<Vec<u8>, ChunkBytes>,
  /// Accounted byte size of the cached rows.
  pub(super) byte_cnt: usize,
}

impl JsonDocCache {
  /// Builds one cache entry and computes its accounted bytes.
  pub(super) fn new(layout: JsonLayout, row_map: BTreeMap<Vec<u8>, ChunkBytes>) -> Self {
    let byte_cnt = row_map.iter().fold(0_usize, |acc, (payload, value)| {
      acc
        .saturating_add(payload.len())
        .saturating_add(value.len())
        .saturating_add(48)
    });
    Self {
      layout,
      row_map,
      byte_cnt,
    }
  }
}

/// Identity of one already projected transaction slice.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SliceSpan {
  /// First metadata key in the slice, if the slice carried metadata rows.
  meta_first: Option<Vec<u8>>,
  /// Last metadata key in the slice, if the slice carried metadata rows.
  meta_last: Option<Vec<u8>>,
  /// First versioned sub-row key in the slice, if any.
  data_first: Option<Vec<u8>>,
  /// Last versioned sub-row key in the slice, if any.
  data_last: Option<Vec<u8>>,
  /// Number of rows in the slice.
  len: usize,
  /// Keyed 128-bit digest of every row key, operation and image in the slice.
  digest: [u64; 2],
}

/// Classification of one incoming slice against an open transaction.
pub(super) enum SliceMatch {
  /// Exact replay of an already projected slice.
  Duplicate,
  /// New slice strictly after every projected slice.
  New,
}

/// Largest number of slices retained by one open outbound transaction.
const MAX_OPEN_TXN_SLICE_CNT: usize = 1_024;
/// Largest number of boundary key bytes retained by one open transaction.
const MAX_OPEN_TXN_SLICE_BYTE_CNT: usize = 4 << 20;

/// Monotone boundary accumulator for one slice row class.
#[derive(Debug, Default)]
struct BoundaryTrack {
  /// First key of the tracked rows.
  first: Option<Vec<u8>>,
  /// Last key pushed so far.
  last: Vec<u8>,
}

/// First and last key of one slice boundary row class.
type BoundaryPair = (Vec<u8>, Vec<u8>);
/// Borrowed first and last key of one slice track, if the track has rows.
type TrackBound<'a> = Option<(&'a [u8], &'a [u8])>;

impl BoundaryTrack {
  /// Appends one key while rejecting a descending slice order.
  fn push(&mut self, key: &[u8]) -> Result<()> {
    if self.first.is_some() && key < self.last.as_slice() {
      return Err(Error::Protocol("out-of-order outbound transaction slice"));
    }
    if self.first.is_none() {
      self.first = Some(key.to_vec());
    }
    self.last.clear();
    self.last.extend_from_slice(key);
    Ok(())
  }

  /// Converts a non-empty tracker into its boundary tuple.
  fn into_boundary(self) -> Option<BoundaryPair> {
    self.first.map(|first| (first, self.last))
  }
}

/// Per-stream secret key pair of the slice boundary digest.
#[derive(Clone)]
pub(super) struct SliceDigestKey {
  /// Key pair of the primary SipHash state.
  first: (u64, u64),
  /// Key pair of the secondary SipHash state.
  second: (u64, u64),
}

impl fmt::Debug for SliceDigestKey {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("SliceDigestKey(<redacted>)")
  }
}

impl SliceDigestKey {
  /// Loads four little-endian key words from thirty-two random bytes.
  pub(super) fn from_bytes(bytes: [u8; 32]) -> Self {
    let mut word_li = [0_u64; 4];
    let (chunk_li, _) = bytes.as_slice().as_chunks::<8>();
    for (index, chunk) in chunk_li.iter().enumerate() {
      word_li[index] = u64::from_le_bytes(*chunk);
    }
    Self {
      first: (word_li[0], word_li[1]),
      second: (word_li[2], word_li[3]),
    }
  }
}

/// Initial SipHash-2-4 state constants.
const SIP_INIT: [u64; 4] = [
  0x736f_6d65_7073_6575,
  0x646f_7261_6e64_6f6d,
  0x6c79_6765_6e65_7261,
  0x7465_6462_7974_6573,
];

/// Executes one SipHash compression round on four state words.
fn sip_round(state: &mut [u64; 4]) {
  state[0] = state[0].wrapping_add(state[1]);
  state[1] = state[1].rotate_left(13);
  state[1] ^= state[0];
  state[0] = state[0].rotate_left(32);
  state[2] = state[2].wrapping_add(state[3]);
  state[3] = state[3].rotate_left(16);
  state[3] ^= state[2];
  state[0] = state[0].wrapping_add(state[3]);
  state[3] = state[3].rotate_left(21);
  state[3] ^= state[0];
  state[2] = state[2].wrapping_add(state[1]);
  state[1] = state[1].rotate_left(17);
  state[1] ^= state[2];
  state[2] = state[2].rotate_left(32);
}

/// Streaming SipHash-2-4 state used for one half of a slice digest.
#[derive(Debug, Clone)]
struct SipState {
  /// Four-word compression state.
  v: [u64; 4],
  /// Bytes of the partial trailing word.
  tail: u64,
  /// Number of valid low bytes in `tail`.
  tail_len: usize,
}

impl SipState {
  /// Builds a keyed streaming state.
  fn new(key: (u64, u64)) -> Self {
    Self {
      v: [
        key.0 ^ SIP_INIT[0],
        key.1 ^ SIP_INIT[1],
        key.0 ^ SIP_INIT[2],
        key.1 ^ SIP_INIT[3],
      ],
      tail: 0,
      tail_len: 0,
    }
  }

  /// Absorbs one complete little-endian word.
  fn compress(&mut self, word: u64) {
    self.v[3] ^= word;
    sip_round(&mut self.v);
    sip_round(&mut self.v);
    self.v[0] ^= word;
  }

  /// Absorbs an arbitrary byte string.
  fn write(&mut self, mut bytes: &[u8]) {
    if self.tail_len != 0 {
      let take = (8 - self.tail_len).min(bytes.len());
      let mut shift = self.tail_len * 8;
      for &byte in &bytes[..take] {
        self.tail |= u64::from(byte) << shift;
        shift += 8;
      }
      self.tail_len += take;
      bytes = &bytes[take..];
      if self.tail_len == 8 {
        self.compress(self.tail);
        self.tail = 0;
        self.tail_len = 0;
      }
    }
    let (chunk_li, rest) = bytes.as_chunks::<8>();
    for chunk in chunk_li {
      self.compress(u64::from_le_bytes(*chunk));
    }
    if !rest.is_empty() {
      let mut tail = 0_u64;
      for (index, &byte) in rest.iter().enumerate() {
        tail |= u64::from(byte) << (index * 8);
      }
      self.tail = tail;
      self.tail_len = rest.len();
    }
  }

  /// Finalizes the digest with the total message length.
  fn finish(mut self, len: u64) -> u64 {
    let last = self.tail | ((len & 0xff) << 56);
    self.compress(last);
    self.v[2] ^= 0xff;
    for _ in 0..4 {
      sip_round(&mut self.v);
    }
    self.v[0] ^ self.v[1] ^ self.v[2] ^ self.v[3]
  }
}

/// Dual-keyed streaming digest of one transaction slice.
#[derive(Debug, Clone)]
struct SliceDigest {
  /// Primary SipHash state.
  first: SipState,
  /// Secondary SipHash state.
  second: SipState,
  /// Total absorbed byte count.
  len: u64,
}

impl SliceDigest {
  /// Builds a dual-keyed digest for one stream.
  fn new(key: &SliceDigestKey) -> Self {
    Self {
      first: SipState::new(key.first),
      second: SipState::new(key.second),
      len: 0,
    }
  }

  /// Absorbs raw bytes without a length prefix.
  fn write_raw(&mut self, bytes: &[u8]) {
    self.first.write(bytes);
    self.second.write(bytes);
    self.len = self.len.saturating_add(bytes.len() as u64);
  }

  /// Absorbs bytes while charging large payloads to the CPU meter.
  fn write_checked(&mut self, bytes: &[u8]) -> Result<()> {
    for chunk in bytes.chunks(4_096) {
      cpu::checkpoint()?;
      self.write_raw(chunk);
    }
    Ok(())
  }

  /// Absorbs one length-prefixed byte string.
  fn write_field(&mut self, bytes: &[u8]) -> Result<()> {
    let len = u64::try_from(bytes.len()).map_err(|_| Error::Corrupt)?;
    self.write_raw(&len.to_be_bytes());
    self.write_checked(bytes)
  }

  /// Finalizes both keyed halves.
  fn finish(self) -> [u64; 2] {
    let len = self.len;
    [self.first.finish(len), self.second.finish(len)]
  }
}

impl SliceSpan {
  /// Builds the boundary identity of one non-empty transaction slice.
  ///
  /// Only rows this stream can project participate in the boundary, so rows
  /// of another scope or origin tag never shift the slice interval.
  pub(super) fn of(
    slice: &[CdcChange],
    key: &SliceDigestKey,
    encoder: &ValkeyCdcEncoder,
  ) -> Result<Option<Self>> {
    let mut digest = SliceDigest::new(key);
    let mut data_track = BoundaryTrack::default();
    let mut meta_track = BoundaryTrack::default();
    let mut len = 0_usize;
    for (index, change) in slice.iter().enumerate() {
      if index & 63 == 0 {
        cpu::checkpoint()?;
      }
      let Some(row_class) = encoder.slice_row_class(change) else {
        continue;
      };
      match row_class {
        SliceRowClass::Meta => meta_track.push(&change.key)?,
        SliceRowClass::Data => data_track.push(&change.key)?,
      }
      len = len.saturating_add(1);
      digest.write_field(&change.key)?;
      let op = match change.op {
        ChangeOp::Put => 1_u8,
        ChangeOp::Delete => 2_u8,
      };
      digest.write_raw(&[op, u8::from(change.origin.is_replica())]);
      match change.value.as_deref() {
        Some(value) => {
          digest.write_raw(&[1]);
          digest.write_field(value)?;
        }
        None => digest.write_raw(&[0]),
      }
      match change.old_value.as_deref() {
        Some(value) => {
          digest.write_raw(&[1]);
          digest.write_field(value)?;
        }
        None => digest.write_raw(&[0]),
      }
    }
    let meta_bound = meta_track.into_boundary();
    let data_bound = data_track.into_boundary();
    if meta_bound.is_none() && data_bound.is_none() {
      return Ok(None);
    }
    let (meta_first, meta_last) = match meta_bound {
      Some((first, last)) => (Some(first), Some(last)),
      None => (None, None),
    };
    let (data_first, data_last) = match data_bound {
      Some((first, last)) => (Some(first), Some(last)),
      None => (None, None),
    };
    Ok(Some(Self {
      meta_first,
      meta_last,
      data_first,
      data_last,
      len,
      digest: digest.finish(),
    }))
  }

  /// First and last metadata key of this slice.
  fn meta_bound(&self) -> TrackBound<'_> {
    match (&self.meta_first, &self.meta_last) {
      (Some(first), Some(last)) => Some((first, last)),
      _ => None,
    }
  }

  /// First and last versioned sub-row key of this slice.
  fn data_bound(&self) -> TrackBound<'_> {
    match (&self.data_first, &self.data_last) {
      (Some(first), Some(last)) => Some((first, last)),
      _ => None,
    }
  }

  /// Owned boundary key bytes retained by this slice.
  pub(super) fn byte_cnt(&self) -> usize {
    let mut total = 0_usize;
    for key in [
      &self.meta_first,
      &self.meta_last,
      &self.data_first,
      &self.data_last,
    ]
    .into_iter()
    .flatten()
    {
      total = total.saturating_add(key.len());
    }
    total
  }

  /// Whether another boundary describes the same slice rows.
  pub(super) fn same_as(&self, other: &Self) -> bool {
    self.len == other.len
      && self.digest == other.digest
      && self.meta_first == other.meta_first
      && self.meta_last == other.meta_last
      && self.data_first == other.data_first
      && self.data_last == other.data_last
  }
}

/// Rejects an incoming track interval that overlaps or precedes an existing one.
fn check_track_order(existing: TrackBound<'_>, incoming: TrackBound<'_>) -> Result<()> {
  if let (Some((_, existing_last)), Some((incoming_first, _))) = (existing, incoming)
    && incoming_first <= existing_last
  {
    return Err(Error::Protocol(
      "outbound transaction slice overlaps or precedes a projected slice",
    ));
  }
  Ok(())
}

/// Whether two spans start on the same key of at least one shared track.
fn shares_track_start(existing: &SliceSpan, span: &SliceSpan) -> bool {
  let meta_match = match (existing.meta_bound(), span.meta_bound()) {
    (Some((existing_first, _)), Some((span_first, _))) => existing_first == span_first,
    _ => false,
  };
  let data_match = match (existing.data_bound(), span.data_bound()) {
    (Some((existing_first, _)), Some((span_first, _))) => existing_first == span_first,
    _ => false,
  };
  meta_match || data_match
}

/// Classifies one incoming slice against the spans of an open transaction.
pub(super) fn classify_slice(
  span_li: &[SliceSpan],
  added: &[SliceSpan],
  span: &SliceSpan,
) -> Result<SliceMatch> {
  let mut duplicate = false;
  for existing in span_li.iter().chain(added.iter()) {
    cpu::checkpoint()?;
    if shares_track_start(existing, span) {
      if !existing.same_as(span) {
        return Err(Error::Protocol(
          "outbound transaction slice does not match its projected boundary",
        ));
      }
      duplicate = true;
    }
  }
  if duplicate {
    return Ok(SliceMatch::Duplicate);
  }
  for existing in span_li.iter().chain(added.iter()) {
    cpu::checkpoint()?;
    check_track_order(existing.meta_bound(), span.meta_bound())?;
    check_track_order(existing.data_bound(), span.data_bound())?;
  }
  Ok(SliceMatch::New)
}

/// Enforces the explicit slice count and boundary byte bounds of one open txn.
pub(super) fn check_slice_bound(
  span_li: &[SliceSpan],
  added: &[SliceSpan],
  span: &SliceSpan,
) -> Result<()> {
  let slice_cnt = span_li.len().saturating_add(added.len()).saturating_add(1);
  if slice_cnt > MAX_OPEN_TXN_SLICE_CNT {
    return Err(Error::Protocol(
      "outbound transaction slice count exceeded its bound",
    ));
  }
  let mut byte_cnt = span.byte_cnt();
  for item in span_li.iter().chain(added.iter()) {
    cpu::checkpoint()?;
    byte_cnt = byte_cnt.saturating_add(item.byte_cnt());
  }
  if byte_cnt > MAX_OPEN_TXN_SLICE_BYTE_CNT {
    return Err(Error::Protocol(
      "outbound transaction slice boundary exceeded its bound",
    ));
  }
  Ok(())
}

/// Row class of one in-scope slice row.
enum SliceRowClass {
  /// Metadata row.
  Meta,
  /// Versioned sub-row.
  Data,
}

impl ValkeyCdcEncoder {
  /// Stores or replaces one live JSON row baseline and enforces cache bounds.
  pub(super) fn json_cache_put(&mut self, version: u64, cache: JsonDocCache) {
    if let Some(old) = self.json_doc_map.insert(version, cache) {
      self.json_doc_byte_cnt = self.json_doc_byte_cnt.saturating_sub(old.byte_cnt);
    }
    let added = self
      .json_doc_map
      .get(&version)
      .map_or(0, |cache| cache.byte_cnt);
    self.json_doc_byte_cnt = self.json_doc_byte_cnt.saturating_add(added);
    self.json_cache_trim();
  }

  /// Removes one retired JSON row baseline.
  pub(super) fn json_cache_remove(&mut self, version: u64) {
    if let Some(old) = self.json_doc_map.remove(&version) {
      self.json_doc_byte_cnt = self.json_doc_byte_cnt.saturating_sub(old.byte_cnt);
    }
  }

  /// Evicts oldest cached JSON documents until both cache limits hold.
  fn json_cache_trim(&mut self) {
    while self.json_doc_map.len() > super::MAX_JSON_DOC_CACHE_CNT
      || self.json_doc_byte_cnt > super::MAX_JSON_DOC_CACHE_BYTE_CNT
    {
      let Some((_, old)) = self.json_doc_map.pop_first() else {
        break;
      };
      self.json_doc_byte_cnt = self.json_doc_byte_cnt.saturating_sub(old.byte_cnt);
    }
  }

  /// Classifies one slice row while parsing its physical key only once.
  fn slice_row_class(&self, change: &CdcChange) -> Option<SliceRowClass> {
    if change.origin.is_replica() {
      return None;
    }
    let (head, kind) = parse_valkey_data_key(&change.key)?;
    let phys_db = PhysDb::from_head(head)?;
    if !self.in_scope(head.org_id, phys_db) {
      return None;
    }
    match kind {
      ValkeyKeyKind::Meta { .. } => Some(SliceRowClass::Meta),
      ValkeyKeyKind::Version { sub_tag, .. } => {
        SubTag::from_tag(sub_tag)?;
        Some(SliceRowClass::Data)
      }
      ValkeyKeyKind::SearchMeta { .. } => None,
    }
  }
}
