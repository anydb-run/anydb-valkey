//! Stream metadata extension wire format and logical trim floor.

use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, byteorder::big_endian::U64,
};

use crate::{
  error::{Error, Result},
  stream::StreamId,
};

/// Byte width of the stream-specific metadata extension.
pub(crate) const STREAM_STATE_LEN: usize = 64;

/// Fixed big-endian stream state extension.
#[repr(C)]
#[derive(Debug, Clone, Copy, FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct StreamStateWire {
  last_ms: U64,
  last_seq: U64,
  entries_added: U64,
  max_deleted_ms: U64,
  max_deleted_seq: U64,
  group_cnt: U64,
  floor_ms: U64,
  floor_seq: U64,
}

/// Stream-specific metadata extension.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StreamState {
  /// Last generated identifier.
  pub last_id: StreamId,
  /// Total number of entries ever added.
  pub entries_added: u64,
  /// Largest identifier deleted so far.
  pub max_deleted_id: StreamId,
  /// Number of consumer groups.
  pub group_cnt: u64,
  /// Logical lower bound of live entries.
  pub trim_floor: StreamId,
}

impl StreamState {
  /// Empty stream state.
  pub(crate) const fn new() -> Self {
    Self {
      last_id: StreamId::ZERO,
      entries_added: 0,
      max_deleted_id: StreamId::ZERO,
      group_cnt: 0,
      trim_floor: StreamId::ZERO,
    }
  }

  /// Serializes the extension bytes.
  pub(crate) fn encode(&self) -> [u8; STREAM_STATE_LEN] {
    let wire = StreamStateWire {
      last_ms: U64::new(self.last_id.ms),
      last_seq: U64::new(self.last_id.seq),
      entries_added: U64::new(self.entries_added),
      max_deleted_ms: U64::new(self.max_deleted_id.ms),
      max_deleted_seq: U64::new(self.max_deleted_id.seq),
      group_cnt: U64::new(self.group_cnt),
      floor_ms: U64::new(self.trim_floor.ms),
      floor_seq: U64::new(self.trim_floor.seq),
    };
    let mut out = [0_u8; STREAM_STATE_LEN];
    out.copy_from_slice(wire.as_bytes());
    out
  }

  /// Reads the extension bytes.
  pub(crate) fn decode(raw: &[u8]) -> Result<Self> {
    let (wire, rest) = StreamStateWire::ref_from_prefix(raw).map_err(|_| Error::CorruptStream)?;
    if !rest.is_empty() {
      return Err(Error::CorruptStream);
    }
    Ok(Self {
      last_id: StreamId::new(wire.last_ms.get(), wire.last_seq.get()),
      entries_added: wire.entries_added.get(),
      max_deleted_id: StreamId::new(wire.max_deleted_ms.get(), wire.max_deleted_seq.get()),
      group_cnt: wire.group_cnt.get(),
      trim_floor: StreamId::new(wire.floor_ms.get(), wire.floor_seq.get()),
    })
  }
}

/// Decodes the logical trim floor from one stream metadata extension.
///
/// A row whose extension is not a complete stream state yields `None` so a
/// replicating projector can ignore a foreign fixture instead of failing on a
/// stream it did not create.
#[must_use]
pub fn stream_trim_floor(ext_header: &[u8]) -> Option<StreamId> {
  StreamState::decode(ext_header)
    .ok()
    .map(|state| state.trim_floor)
}
