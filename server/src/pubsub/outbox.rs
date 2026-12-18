//! Bounded pub/sub outbox and push frame encoding.

use core::{cell::RefCell, result::Result as CoreResult};
use std::{collections::VecDeque, rc::Rc};

use anydb_valkey_proto::{
  RespVersion, put_array_len, put_bulk, put_integer, put_null, put_push_len,
};
use hio_buf::LocalBufMut;
use hio_sync::Notify;

use crate::error::Result;

/// Default encoded-byte budget of one subscriber outbox.
pub(crate) const PUBSUB_OUTBOX_MAX_BYTE: usize = 32 * 1024 * 1024;
/// Encoded byte width of a RESP push or array header with one digit.
const PUSH_HEADER_BYTE: usize = 4;

/// Cumulative drop counters produced by one bounded outbox operation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct DropStat {
  /// Total dropped item count.
  pub(crate) dropped_cnt: usize,
  /// Total dropped encoded bytes.
  pub(crate) dropped_byte: usize,
  /// Number of operations that dropped at least one item.
  pub(crate) overflow_cnt: usize,
}

impl DropStat {
  /// Adds another drop increment into this cumulative value.
  pub(crate) fn merge(&mut self, other: Self) {
    self.dropped_cnt = self.dropped_cnt.saturating_add(other.dropped_cnt);
    self.dropped_byte = self.dropped_byte.saturating_add(other.dropped_byte);
    self.overflow_cnt = self.overflow_cnt.saturating_add(other.overflow_cnt);
  }

  /// Drop increment of one fully rejected item.
  fn rejected(byte: usize) -> Self {
    Self {
      dropped_cnt: 1,
      dropped_byte: byte,
      overflow_cnt: 1,
    }
  }
}

/// Cumulative occupancy and drop counters of one bounded outbox.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct OutboxStat {
  /// Buffered item count.
  pub(crate) pending_cnt: usize,
  /// Buffered encoded bytes.
  pub(crate) pending_byte: usize,
  /// Total dropped item count, including evicted oldest items.
  pub(crate) dropped_cnt: usize,
  /// Total dropped encoded bytes.
  pub(crate) dropped_byte: usize,
  /// Number of pushes or trims that had to drop at least one item.
  pub(crate) overflow_cnt: usize,
}

impl OutboxStat {
  /// Builds an aggregate holding only server-lifetime drop counters.
  pub(crate) fn from_drop(drop: DropStat) -> Self {
    Self {
      pending_cnt: 0,
      pending_byte: 0,
      dropped_cnt: drop.dropped_cnt,
      dropped_byte: drop.dropped_byte,
      overflow_cnt: drop.overflow_cnt,
    }
  }
}

/// FIFO outbox with an encoded-byte budget and an optional item count limit.
///
/// Normal pushes never drop while inside the budget. An over-budget push
/// evicts the oldest items until the new item fits; an item larger than the
/// whole budget is rejected and counted instead of retained.
pub(crate) struct ByteOutbox<T> {
  /// Buffered items and their accounted encoded byte width.
  item_li: VecDeque<(T, usize)>,
  /// Sum of the encoded byte widths of every buffered item.
  byte: usize,
  /// Hard encoded-byte budget.
  max_byte: usize,
  /// Optional hard item count limit.
  max_cnt: Option<usize>,
}

impl<T> ByteOutbox<T> {
  /// Builds an empty outbox bounded by `max_byte` and an optional item count.
  pub(crate) fn new(max_byte: usize, max_cnt: Option<usize>) -> Self {
    Self {
      item_li: VecDeque::new(),
      byte: 0,
      max_byte,
      max_cnt,
    }
  }

  /// Current encoded-byte budget.
  #[inline]
  pub(crate) const fn max_byte(&self) -> usize {
    self.max_byte
  }

  /// Updates both limits, trims the oldest items and reports the dropped bytes.
  pub(crate) fn set_limit(&mut self, max_byte: usize, max_cnt: Option<usize>) -> DropStat {
    self.max_byte = max_byte;
    self.max_cnt = max_cnt;
    let mut drop = DropStat::default();
    while self.byte > self.max_byte
      || self
        .max_cnt
        .is_some_and(|max_cnt| self.item_li.len() > max_cnt)
    {
      let Some((_, old_byte)) = self.item_li.pop_front() else {
        break;
      };
      self.byte = self.byte.saturating_sub(old_byte);
      drop.dropped_cnt = drop.dropped_cnt.saturating_add(1);
      drop.dropped_byte = drop.dropped_byte.saturating_add(old_byte);
      if drop.overflow_cnt == 0 {
        drop.overflow_cnt = 1;
      }
    }
    drop
  }

  /// Whether one item of `byte` bytes can ever be stored by this outbox.
  ///
  /// A caller checks this before cloning a large payload so an item that cannot
  /// fit is rejected without building it.
  #[inline]
  pub(crate) fn accepts(&self, byte: usize) -> bool {
    byte <= self.max_byte && self.max_cnt.is_none_or(|max_cnt| max_cnt > 0)
  }

  /// Whether adding `byte` requires evicting at least one buffered item.
  fn needs_room_for(&self, byte: usize) -> bool {
    self.byte.saturating_add(byte) > self.max_byte
      || self
        .max_cnt
        .is_some_and(|max_cnt| self.item_li.len() >= max_cnt)
  }

  /// Rejects one item without building it, reporting its encoded byte width.
  pub(crate) fn reject(&self, byte: usize) -> DropStat {
    DropStat::rejected(byte)
  }

  /// Appends one item, evicting oldest entries until it fits.
  ///
  /// Returns whether the item was stored together with the drop increment of
  /// this push. The item is rejected when it alone exceeds the byte budget or
  /// the queue cannot make room for it.
  pub(crate) fn push(&mut self, item: T, byte: usize) -> (bool, DropStat) {
    let mut drop = DropStat::default();
    if byte > self.max_byte {
      drop.merge(DropStat::rejected(byte));
      return (false, drop);
    }
    let mut evicted = false;
    while self.needs_room_for(byte) {
      let Some((_, old_byte)) = self.item_li.pop_front() else {
        break;
      };
      self.byte = self.byte.saturating_sub(old_byte);
      drop.dropped_cnt = drop.dropped_cnt.saturating_add(1);
      drop.dropped_byte = drop.dropped_byte.saturating_add(old_byte);
      evicted = true;
    }
    if self.needs_room_for(byte) {
      drop.merge(DropStat::rejected(byte));
      return (false, drop);
    }
    if evicted {
      drop.overflow_cnt = drop.overflow_cnt.saturating_add(1);
    }
    self.byte = self.byte.saturating_add(byte);
    self.item_li.push_back((item, byte));
    (true, drop)
  }

  /// Removes the oldest item and releases its byte accounting.
  pub(crate) fn pop_front(&mut self) -> Option<T> {
    let (item, byte) = self.item_li.pop_front()?;
    self.byte = self.byte.saturating_sub(byte);
    Some(item)
  }

  /// Encodes and removes every buffered item in FIFO order, rolling back output
  /// bytes written by a frame whose encoding fails.
  ///
  /// The front item stays buffered until its encoding succeeds, so an
  /// encoding failure never drops an item or leaves a partial frame in `out`.
  pub(crate) fn drain_into<E>(
    &mut self,
    out: &mut LocalBufMut,
    mut encode: impl FnMut(&T, &mut LocalBufMut) -> CoreResult<(), E>,
  ) -> CoreResult<(), E> {
    while let Some((item, _)) = self.item_li.front() {
      let start = out.len();
      if let Err(err) = encode(item, out) {
        out.truncate(start);
        return Err(err);
      }
      self.pop_front();
    }
    Ok(())
  }

  /// Drops every buffered item without counting it as an overflow.
  pub(crate) fn clear(&mut self) {
    self.item_li.clear();
    self.byte = 0;
  }

  /// Snapshot of the current occupancy, with zero drop counters.
  ///
  /// The owning hub accumulates drop counters for the server lifetime, so an
  /// outbox snapshot never reports a drop history.
  pub(crate) fn stat(&self) -> OutboxStat {
    OutboxStat {
      pending_cnt: self.item_li.len(),
      pending_byte: self.byte,
      dropped_cnt: 0,
      dropped_byte: 0,
      overflow_cnt: 0,
    }
  }
}

/// One subscribed client and the outbox of its session.
#[derive(Clone)]
pub(crate) struct PubSubSub {
  /// Client identifier of the subscriber.
  pub client_id: u64,
  /// Outbox shared with the session.
  pub outbox: Rc<RefCell<ByteOutbox<PubSubPush>>>,
  /// Wake signal shared with the parked active loop of the session.
  pub wake: Rc<Notify>,
}

/// Subscription class of one channel name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SubKind {
  /// Exact channel.
  Chan,
  /// Glob pattern.
  Pattern,
  /// Shard channel.
  Shard,
}

/// One out-of-band message queued for a subscriber.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PubSubPush {
  /// `message` delivered to an exact channel subscriber.
  Message {
    /// Published channel.
    channel: Vec<u8>,
    /// Message payload.
    payload: Vec<u8>,
  },
  /// `pmessage` delivered to a pattern subscriber.
  Pattern {
    /// Pattern that matched.
    pattern: Vec<u8>,
    /// Published channel.
    channel: Vec<u8>,
    /// Message payload.
    payload: Vec<u8>,
  },
  /// `smessage` delivered to a shard channel subscriber.
  Shard {
    /// Published shard channel.
    channel: Vec<u8>,
    /// Message payload.
    payload: Vec<u8>,
  },
  /// Client tracking invalidation frame.
  Invalidate {
    /// Invalidated keys; empty only when `null` is set.
    key_li: Vec<Vec<u8>>,
    /// Send the flush-all null invalidation.
    null: bool,
  },
  /// Redirect target of a tracking client is gone.
  RedirBroken {
    /// Missing redirect target client identifier.
    redirect: u64,
  },
}

impl PubSubPush {
  /// Encodes this message as a RESP2 array or a RESP3 push frame.
  pub(super) fn encode(&self, version: RespVersion, out: &mut LocalBufMut) -> Result<()> {
    match self {
      Self::Message { channel, payload } => {
        put_push_len(out, version, 3)?;
        put_bulk(out, Some(b"message"))?;
        put_bulk(out, Some(channel))?;
        put_bulk(out, Some(payload))?;
      }
      Self::Pattern {
        pattern,
        channel,
        payload,
      } => {
        put_push_len(out, version, 4)?;
        put_bulk(out, Some(b"pmessage"))?;
        put_bulk(out, Some(pattern))?;
        put_bulk(out, Some(channel))?;
        put_bulk(out, Some(payload))?;
      }
      Self::Shard { channel, payload } => {
        put_push_len(out, version, 3)?;
        put_bulk(out, Some(b"smessage"))?;
        put_bulk(out, Some(channel))?;
        put_bulk(out, Some(payload))?;
      }
      Self::Invalidate { key_li, null } => match version {
        RespVersion::Resp3 => {
          put_push_len(out, version, 2)?;
          put_bulk(out, Some(b"invalidate"))?;
          if *null {
            put_null(out, version)?;
          } else {
            put_array_len(out, Some(key_li.len()))?;
            for key in key_li {
              put_bulk(out, Some(key))?;
            }
          }
        }
        RespVersion::Resp2 => {
          put_array_len(out, Some(3))?;
          put_bulk(out, Some(b"message"))?;
          put_bulk(out, Some(b"__redis__:invalidate"))?;
          if *null {
            put_bulk(out, None)?;
          } else {
            put_array_len(out, Some(key_li.len()))?;
            for key in key_li {
              put_bulk(out, Some(key))?;
            }
          }
        }
      },
      Self::RedirBroken { redirect } => {
        if version == RespVersion::Resp3 {
          put_push_len(out, version, 2)?;
          put_bulk(out, Some(b"tracking-redir-broken"))?;
          put_integer(out, i64::try_from(*redirect).unwrap_or(i64::MAX))?;
        }
      }
    }
    Ok(())
  }

  /// Conservative encoded byte width of this push frame.
  pub(crate) fn frame_byte(&self) -> usize {
    match self {
      Self::Message { channel, payload } => message_frame_byte(channel.len(), payload.len()),
      Self::Pattern {
        pattern,
        channel,
        payload,
      } => pattern_frame_byte(pattern.len(), channel.len(), payload.len()),
      Self::Shard { channel, payload } => shard_frame_byte(channel.len(), payload.len()),
      Self::Invalidate { key_li, null } => {
        let payload: usize = key_li
          .iter()
          .map(|key| bulk_byte(key.len()))
          .sum::<usize>()
          .saturating_add(if *null {
            bulk_byte(0)
          } else {
            PUSH_HEADER_BYTE
          });
        bulk_byte(b"message".len())
          .saturating_add(bulk_byte(b"__redis__:invalidate".len()))
          .saturating_add(PUSH_HEADER_BYTE)
          .saturating_add(payload)
      }
      Self::RedirBroken { .. } => PUSH_HEADER_BYTE
        .saturating_add(bulk_byte(b"tracking-redir-broken".len()))
        .saturating_add(8),
    }
  }
}

/// Exact encoded byte width of one `message` push frame.
///
/// RESP2 and RESP3 only differ in the one-byte header character, so the width
/// is independent of the session dialect.
pub(crate) fn message_frame_byte(channel_len: usize, payload_len: usize) -> usize {
  PUSH_HEADER_BYTE
    .saturating_add(bulk_byte(b"message".len()))
    .saturating_add(bulk_byte(channel_len))
    .saturating_add(bulk_byte(payload_len))
}

/// Exact encoded byte width of one `pmessage` push frame.
pub(crate) fn pattern_frame_byte(
  pattern_len: usize,
  channel_len: usize,
  payload_len: usize,
) -> usize {
  PUSH_HEADER_BYTE
    .saturating_add(bulk_byte(b"pmessage".len()))
    .saturating_add(bulk_byte(pattern_len))
    .saturating_add(bulk_byte(channel_len))
    .saturating_add(bulk_byte(payload_len))
}

/// Exact encoded byte width of one `smessage` push frame.
pub(crate) fn shard_frame_byte(channel_len: usize, payload_len: usize) -> usize {
  PUSH_HEADER_BYTE
    .saturating_add(bulk_byte(b"smessage".len()))
    .saturating_add(bulk_byte(channel_len))
    .saturating_add(bulk_byte(payload_len))
}

/// Decimal digit count of an unsigned length.
const fn dec_digit_cnt(mut value: usize) -> usize {
  let mut cnt = 1;
  while value >= 10 {
    value /= 10;
    cnt += 1;
  }
  cnt
}

/// Encoded byte width of one non-null RESP bulk string.
const fn bulk_byte(len: usize) -> usize {
  dec_digit_cnt(len).saturating_add(5).saturating_add(len)
}
