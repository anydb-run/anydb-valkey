//! Cross-core mesh event payload definitions.

use core::mem::size_of;

use anydb_base::OrgId;

/// One published message crossing a core boundary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MeshPub {
  /// Org owning both the publisher and the subscribers.
  pub org_id: OrgId,
  /// Whether the channel is a shard channel.
  pub is_shard: bool,
  /// Published channel or shard channel.
  pub channel: Vec<u8>,
  /// Message payload.
  pub payload: Vec<u8>,
}

/// Node replication progress summary of one sending core.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplProg {
  /// Exported scope, as `(org, database)` wire identifiers.
  pub scope: (u64, u64),
  /// Worker core index of the sender.
  pub from_core: u32,
  /// Acknowledged offset of every replica attached to the sender's stream.
  ///
  /// Carrying each attachment's own offset keeps a `WAIT` that asks for a
  /// mid-stream offset from projecting the stream maximum onto replicas that
  /// have not reached it yet.
  pub ack_offset_li: Vec<u64>,
  /// Highest commit timestamp acknowledged by each replica attached to the sender.
  pub ack_ts_li: Vec<u64>,
  /// Projection watermark the sender's stream reached.
  pub resolved_ts: u64,
}

/// Kind of one cross-core tracking control frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MeshTrackKind {
  /// Invalidation delivered to the target connection.
  Invalidate,
  /// Ask the owner core whether a redirect target exists in a data scope.
  Probe,
  /// Answer of the owner core to one redirect probe.
  ProbeReply(bool),
}

/// One client tracking invalidation routed to another worker core.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MeshTracking {
  /// Org owning both the tracked key and the recipient.
  pub org_id: OrgId,
  /// Connection that receives the invalidation.
  pub target_id: u64,
  /// Tracking client that owns the key entries.
  pub source_id: u64,
  /// Invalidated keys; empty only when `null` is set.
  pub key_li: Vec<Vec<u8>>,
  /// Send the flush-all null invalidation.
  pub null: bool,
  /// Invalidation, redirect probe or probe reply.
  pub kind: MeshTrackKind,
}

/// Notification that a redirected tracking target no longer exists.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MeshTrackingBroken {
  /// Org owning the tracking client.
  pub org_id: OrgId,
  /// Tracking client whose redirect target disappeared.
  pub source_id: u64,
  /// Missing redirect target connection identifier.
  pub redirect_id: u64,
}

/// One event carried by a worker core's mesh inbox.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MeshEvent {
  /// A published pub/sub message.
  Pub(MeshPub),
  /// A node replication progress summary.
  Repl(ReplProg),
  /// A cross-core client tracking invalidation.
  Tracking(MeshTracking),
  /// A redirect target of a tracking client disappeared on its owner core.
  TrackingBroken(MeshTrackingBroken),
}

impl MeshEvent {
  /// Approximate retained byte width of a [`MeshEvent::Pub`] without
  /// constructing or cloning its channel and payload.
  #[inline]
  pub(crate) fn pub_byte_len(channel_len: usize, payload_len: usize) -> usize {
    size_of::<Self>()
      .saturating_add(channel_len)
      .saturating_add(payload_len)
  }

  /// Approximate retained byte width of this event.
  ///
  /// Counts the inline enum storage plus the owned channel, payload and
  /// acknowledgement buffers. Allocator capacity slack, heap rounding and the
  /// separate allocation headers are not included, so the value is a lower
  /// bound on the heap footprint and a safe budget estimate for retained
  /// payload bytes.
  pub(crate) fn byte_len(&self) -> usize {
    match self {
      Self::Pub(message) => Self::pub_byte_len(message.channel.len(), message.payload.len()),
      Self::Repl(prog) => size_of::<Self>()
        .saturating_add(prog.ack_offset_li.len().saturating_mul(size_of::<u64>()))
        .saturating_add(prog.ack_ts_li.len().saturating_mul(size_of::<u64>())),
      Self::Tracking(track) => size_of::<Self>().saturating_add(
        track
          .key_li
          .iter()
          .map(|key| key.len())
          .fold(0_usize, usize::saturating_add),
      ),
      Self::TrackingBroken(_) => size_of::<Self>(),
    }
  }
}

impl From<MeshPub> for MeshEvent {
  #[inline]
  fn from(pub_msg: MeshPub) -> Self {
    Self::Pub(pub_msg)
  }
}
