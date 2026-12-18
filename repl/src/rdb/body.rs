//! Container body decoding of the RDB v10/v11 and Valkey 9 (80/81) reader.
//!
//! The parser in [`super::decode`] commits one top-level item at a time; this
//! module decodes the container body of one key record, rejecting every length,
//! element count or stream identifier that does not fit the configured bound.

use core::str::from_utf8;

use crate::{
  error::{Error, Result},
  rdb::{
    decode::{
      Attempt, Decoded, PREALLOC_CAP, RdbLimit, element_cnt, plain_len, read_string, slice_at,
    },
    listpack::{decode_intset, decode_listpack},
    model::{
      HashField, SnapshotValue, StreamConsumer, StreamGroup, StreamId, StreamListpack,
      StreamPending, StreamRecord, ZSetItem,
    },
    write::{
      EXPIRY_NONE, RDB_MODULE_OPCODE_EOF, RDB_MODULE_OPCODE_STRING, RDB_TYPE_HASH, RDB_TYPE_HASH_2,
      RDB_TYPE_HASH_LISTPACK, RDB_TYPE_LIST, RDB_TYPE_LIST_QUICKLIST_2, RDB_TYPE_MODULE_2,
      RDB_TYPE_SET, RDB_TYPE_SET_INTSET, RDB_TYPE_SET_LISTPACK, RDB_TYPE_STREAM_LISTPACKS_2,
      RDB_TYPE_STREAM_LISTPACKS_3, RDB_TYPE_STRING, RDB_TYPE_ZSET_2, RDB_TYPE_ZSET_LISTPACK,
      RdbVersion, read_le_u64,
    },
  },
};

/// Decodes the body of one key record.
pub(super) fn read_body(
  raw: &[u8],
  at: usize,
  value_type: u8,
  version: RdbVersion,
  limit: &RdbLimit,
) -> Attempt<SnapshotValue> {
  // `RDB_TYPE_HASH_2` is a Valkey-defined type, so a Redis-magic file that
  // declares it is corrupt rather than silently misread.
  if value_type == RDB_TYPE_HASH_2 && !version.is_valkey_magic() {
    return Err(Error::Corrupt);
  }
  match value_type {
    RDB_TYPE_STRING => match read_string(raw, at, limit)? {
      Decoded::Done(value, next) => Ok(Decoded::Done(SnapshotValue::String(value), next)),
      Decoded::Incomplete => Ok(Decoded::Incomplete),
    },
    RDB_TYPE_LIST => read_string_list(raw, at, limit, false),
    RDB_TYPE_SET => read_string_list(raw, at, limit, true),
    RDB_TYPE_HASH => read_hash(raw, at, limit, false),
    RDB_TYPE_HASH_2 => read_hash(raw, at, limit, true),
    RDB_TYPE_ZSET_2 => read_zset(raw, at, limit),
    RDB_TYPE_SET_INTSET => read_intset(raw, at, limit),
    RDB_TYPE_HASH_LISTPACK => read_hash_listpack(raw, at, limit),
    RDB_TYPE_ZSET_LISTPACK => read_zset_listpack(raw, at, limit),
    RDB_TYPE_LIST_QUICKLIST_2 => read_quicklist2(raw, at, limit),
    RDB_TYPE_SET_LISTPACK => read_set_listpack(raw, at, limit),
    RDB_TYPE_STREAM_LISTPACKS_2 => read_stream(raw, at, limit, false),
    RDB_TYPE_STREAM_LISTPACKS_3 => read_stream(raw, at, limit, true),
    _ => Err(Error::Corrupt),
  }
}

/// Decodes one module record carrying a single string payload.
pub(super) fn read_module_string(
  raw: &[u8],
  at: usize,
  value_type: u8,
  limit: &RdbLimit,
) -> Attempt<(u64, Vec<u8>)> {
  if value_type != RDB_TYPE_MODULE_2 {
    return Err(Error::Corrupt);
  }
  let Decoded::Done((module_id, mut cursor), _) = plain_len(raw, at)? else {
    return Ok(Decoded::Incomplete);
  };
  let Some(&opcode) = raw.get(cursor) else {
    return Ok(Decoded::Incomplete);
  };
  if opcode != RDB_MODULE_OPCODE_STRING {
    return Err(Error::Corrupt);
  }
  cursor += 1;
  let Decoded::Done(payload, next) = read_string(raw, cursor, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  match raw.get(next) {
    None => Ok(Decoded::Incomplete),
    Some(&RDB_MODULE_OPCODE_EOF) => Ok(Decoded::Done((module_id, payload), next + 1)),
    Some(_) => Err(Error::Corrupt),
  }
}

/// Decodes one compact intset body.
fn read_intset(raw: &[u8], at: usize, limit: &RdbLimit) -> Attempt<SnapshotValue> {
  let Decoded::Done(blob, next) = read_string(raw, at, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  Ok(Decoded::Done(
    SnapshotValue::Set(decode_intset(&blob, limit.element_cnt)?),
    next,
  ))
}

/// Decodes one hash stored as a flat listpack of field/value pairs.
fn read_hash_listpack(raw: &[u8], at: usize, limit: &RdbLimit) -> Attempt<SnapshotValue> {
  let Decoded::Done(blob, next) = read_string(raw, at, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  let item_li = decode_listpack(&blob, limit.element_cnt)?;
  if !item_li.len().is_multiple_of(2) {
    return Err(Error::Corrupt);
  }
  let field_li = item_li
    .as_chunks::<2>()
    .0
    .iter()
    .map(|pair| HashField {
      field: pair[0].clone(),
      value: pair[1].clone(),
      expire_at_ms: None,
    })
    .collect();
  Ok(Decoded::Done(SnapshotValue::Hash(field_li), next))
}

/// Decodes one sorted set stored as a flat listpack of member/score pairs.
fn read_zset_listpack(raw: &[u8], at: usize, limit: &RdbLimit) -> Attempt<SnapshotValue> {
  let Decoded::Done(blob, next) = read_string(raw, at, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  let item_li = decode_listpack(&blob, limit.element_cnt)?;
  if !item_li.len().is_multiple_of(2) {
    return Err(Error::Corrupt);
  }
  let mut zset_li = Vec::with_capacity(item_li.len() / 2);
  for pair in item_li.as_chunks::<2>().0 {
    zset_li.push(ZSetItem {
      member: pair[0].clone(),
      score: parse_score(&pair[1])?,
    });
  }
  Ok(Decoded::Done(SnapshotValue::ZSet(zset_li), next))
}

/// Decodes one set stored as a flat listpack of members.
fn read_set_listpack(raw: &[u8], at: usize, limit: &RdbLimit) -> Attempt<SnapshotValue> {
  let Decoded::Done(blob, next) = read_string(raw, at, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  Ok(Decoded::Done(
    SnapshotValue::Set(decode_listpack(&blob, limit.element_cnt)?),
    next,
  ))
}

/// Decodes one quicklist of plain or listpack nodes.
fn read_quicklist2(raw: &[u8], at: usize, limit: &RdbLimit) -> Attempt<SnapshotValue> {
  let Decoded::Done((node_cnt, mut cursor), _) = element_cnt(raw, at, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  let mut element_li = Vec::with_capacity(node_cnt.min(PREALLOC_CAP));
  let mut total_cnt = 0_u64;
  for _ in 0..node_cnt {
    let Decoded::Done((container, body_at), _) = plain_len(raw, cursor)? else {
      return Ok(Decoded::Incomplete);
    };
    let Decoded::Done(node, next) = read_string(raw, body_at, limit)? else {
      return Ok(Decoded::Incomplete);
    };
    cursor = next;
    let added = match container {
      // A plain node carries one raw element.
      1 => {
        element_li.push(node);
        1
      }
      // A packed node carries a listpack of elements. Only the remaining
      // cross-node budget is in scope, so one oversized node cannot pass the
      // per-listpack check and then overflow the container limit.
      2 => {
        let remain = limit
          .element_cnt
          .checked_sub(total_cnt)
          .ok_or(Error::Corrupt)?;
        let item_li = decode_listpack(&node, remain)?;
        let added = u64::try_from(item_li.len()).map_err(|_| Error::Corrupt)?;
        element_li.extend(item_li);
        added
      }
      _ => return Err(Error::Corrupt),
    };
    // The cross-node total must stay bounded even when every node is legal.
    total_cnt = total_cnt.checked_add(added).ok_or(Error::Corrupt)?;
    if total_cnt > limit.element_cnt {
      return Err(Error::Corrupt);
    }
  }
  Ok(Decoded::Done(SnapshotValue::List(element_li), cursor))
}

/// Parses one textual sorted-set score.
fn parse_score(raw: &[u8]) -> Result<f64> {
  let text = from_utf8(raw).map_err(|_| Error::Corrupt)?;
  let score = text.parse::<f64>().map_err(|_| Error::Corrupt)?;
  if score.is_nan() {
    return Err(Error::Corrupt);
  }
  Ok(score)
}

/// Decodes one list or set body.
fn read_string_list(
  raw: &[u8],
  at: usize,
  limit: &RdbLimit,
  as_set: bool,
) -> Attempt<SnapshotValue> {
  let Decoded::Done((cnt, mut cursor), _) = element_cnt(raw, at, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  let mut item_li = Vec::with_capacity(cnt.min(PREALLOC_CAP));
  for _ in 0..cnt {
    let Decoded::Done(item, next) = read_string(raw, cursor, limit)? else {
      return Ok(Decoded::Incomplete);
    };
    item_li.push(item);
    cursor = next;
  }
  let value = if as_set {
    SnapshotValue::Set(item_li)
  } else {
    SnapshotValue::List(item_li)
  };
  Ok(Decoded::Done(value, cursor))
}

/// Decodes one hash body, including the per-field deadlines of `HASH_2`.
fn read_hash(raw: &[u8], at: usize, limit: &RdbLimit, field_ttl: bool) -> Attempt<SnapshotValue> {
  let Decoded::Done((cnt, mut cursor), _) = element_cnt(raw, at, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  let mut field_li = Vec::with_capacity(cnt.min(PREALLOC_CAP));
  for _ in 0..cnt {
    let Decoded::Done(field, field_next) = read_string(raw, cursor, limit)? else {
      return Ok(Decoded::Incomplete);
    };
    let Decoded::Done(value, value_next) = read_string(raw, field_next, limit)? else {
      return Ok(Decoded::Incomplete);
    };
    cursor = value_next;
    let expire_at_ms = if field_ttl {
      let Some(rest) = raw.get(cursor..) else {
        return Ok(Decoded::Incomplete);
      };
      let Some((expire_at_ms, width)) = read_le_u64(rest) else {
        return Ok(Decoded::Incomplete);
      };
      cursor += width;
      // Valkey writes -1 for a persistent field; every smaller negative value
      // is out of range and would be read as an enormous absolute deadline.
      if expire_at_ms == EXPIRY_NONE {
        None
      } else if expire_at_ms > i64::MAX as u64 {
        return Err(Error::Corrupt);
      } else {
        Some(expire_at_ms)
      }
    } else {
      None
    };
    field_li.push(HashField {
      field,
      value,
      expire_at_ms,
    });
  }
  Ok(Decoded::Done(SnapshotValue::Hash(field_li), cursor))
}

/// Decodes one binary-double sorted set body.
fn read_zset(raw: &[u8], at: usize, limit: &RdbLimit) -> Attempt<SnapshotValue> {
  let Decoded::Done((cnt, mut cursor), _) = element_cnt(raw, at, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  let mut item_li = Vec::with_capacity(cnt.min(PREALLOC_CAP));
  for _ in 0..cnt {
    let Decoded::Done(member, member_next) = read_string(raw, cursor, limit)? else {
      return Ok(Decoded::Incomplete);
    };
    let Some(rest) = raw.get(member_next..) else {
      return Ok(Decoded::Incomplete);
    };
    let Some((score, width)) = read_le_u64(rest) else {
      return Ok(Decoded::Incomplete);
    };
    let score = f64::from_bits(score);
    if score.is_nan() {
      return Err(Error::Corrupt);
    }
    cursor = member_next + width;
    item_li.push(ZSetItem { member, score });
  }
  Ok(Decoded::Done(SnapshotValue::ZSet(item_li), cursor))
}

/// Decodes one stream body and its consumer groups.
fn read_stream(
  raw: &[u8],
  at: usize,
  limit: &RdbLimit,
  active_time: bool,
) -> Attempt<SnapshotValue> {
  let Decoded::Done((listpack_cnt, mut cursor), _) = element_cnt(raw, at, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  let mut listpack_li = Vec::with_capacity(listpack_cnt.min(PREALLOC_CAP));
  for _ in 0..listpack_cnt {
    let Decoded::Done(id, id_next) = read_string(raw, cursor, limit)? else {
      return Ok(Decoded::Incomplete);
    };
    if id.len() != 16 {
      return Err(Error::Corrupt);
    }
    let Decoded::Done(body, body_next) = read_string(raw, id_next, limit)? else {
      return Ok(Decoded::Incomplete);
    };
    cursor = body_next;
    listpack_li.push(StreamListpack {
      id: id.try_into().map_err(|_| Error::Corrupt)?,
      body,
    });
  }
  let Decoded::Done((length, length_next), _) = element_cnt(raw, cursor, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  let length = u64::try_from(length).map_err(|_| Error::Corrupt)?;
  cursor = length_next;
  let Decoded::Done((last_id, first_id, max_deleted_id, id_next), _) =
    read_stream_id_triple(raw, cursor)?
  else {
    return Ok(Decoded::Incomplete);
  };
  cursor = id_next;
  let Decoded::Done((entries_added, added_next), _) = plain_len(raw, cursor)? else {
    return Ok(Decoded::Incomplete);
  };
  cursor = added_next;
  let Decoded::Done((group_cnt, group_next), _) = element_cnt(raw, cursor, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  cursor = group_next;
  let mut group_li = Vec::with_capacity(group_cnt.min(PREALLOC_CAP));
  for _ in 0..group_cnt {
    let Decoded::Done((group, group_end), _) = read_stream_group(raw, cursor, limit, active_time)?
    else {
      return Ok(Decoded::Incomplete);
    };
    group_li.push(group);
    cursor = group_end;
  }
  Ok(Decoded::Done(
    SnapshotValue::Stream(Box::new(StreamRecord {
      listpack_li,
      length,
      last_id,
      first_id,
      max_deleted_id,
      entries_added,
      group_li,
    })),
    cursor,
  ))
}

/// Reads the three stream identifiers that follow the live entry count.
fn read_stream_id_triple(raw: &[u8], at: usize) -> Attempt<(StreamId, StreamId, StreamId, usize)> {
  let Decoded::Done((last_id, last_next), _) = read_stream_id(raw, at)? else {
    return Ok(Decoded::Incomplete);
  };
  let Decoded::Done((first_id, first_next), _) = read_stream_id(raw, last_next)? else {
    return Ok(Decoded::Incomplete);
  };
  let Decoded::Done((max_deleted_id, deleted_next), _) = read_stream_id(raw, first_next)? else {
    return Ok(Decoded::Incomplete);
  };
  Ok(Decoded::Done(
    (last_id, first_id, max_deleted_id, deleted_next),
    deleted_next,
  ))
}

/// Reads one 128-bit stream identifier stored as two plain lengths.
fn read_stream_id(raw: &[u8], at: usize) -> Attempt<(StreamId, usize)> {
  let Decoded::Done((ms, ms_next), _) = plain_len(raw, at)? else {
    return Ok(Decoded::Incomplete);
  };
  let Decoded::Done((seq, seq_next), _) = plain_len(raw, ms_next)? else {
    return Ok(Decoded::Incomplete);
  };
  Ok(Decoded::Done((StreamId::new(ms, seq), seq_next), seq_next))
}

/// Decodes one consumer group with its pending list and consumers.
fn read_stream_group(
  raw: &[u8],
  at: usize,
  limit: &RdbLimit,
  active_time: bool,
) -> Attempt<(StreamGroup, usize)> {
  let Decoded::Done(name, mut cursor) = read_string(raw, at, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  let Decoded::Done((last_id, last_next), _) = read_stream_id(raw, cursor)? else {
    return Ok(Decoded::Incomplete);
  };
  let Decoded::Done((entries_read, read_next), _) = plain_len(raw, last_next)? else {
    return Ok(Decoded::Incomplete);
  };
  let Decoded::Done((pending_cnt, pending_next), _) = element_cnt(raw, read_next, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  cursor = pending_next;
  let mut pending_li = Vec::with_capacity(pending_cnt.min(PREALLOC_CAP));
  for _ in 0..pending_cnt {
    let Some(raw_id) = slice_at(raw, cursor, 16) else {
      return Ok(Decoded::Incomplete);
    };
    let Some(rest) = raw.get(cursor + 16..) else {
      return Ok(Decoded::Incomplete);
    };
    let Some((delivery_time_ms, width)) = read_le_u64(rest) else {
      return Ok(Decoded::Incomplete);
    };
    cursor += 16 + width;
    let Decoded::Done((delivery_count, count_next), _) = plain_len(raw, cursor)? else {
      return Ok(Decoded::Incomplete);
    };
    cursor = count_next;
    pending_li.push(StreamPending {
      id: stream_id_of(raw_id)?,
      delivery_time_ms,
      delivery_count,
    });
  }
  let Decoded::Done((consumer_cnt, consumer_next), _) = element_cnt(raw, cursor, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  cursor = consumer_next;
  let mut consumer_li = Vec::with_capacity(consumer_cnt.min(PREALLOC_CAP));
  for _ in 0..consumer_cnt {
    let Decoded::Done((consumer, consumer_end), _) =
      read_stream_consumer(raw, cursor, limit, active_time)?
    else {
      return Ok(Decoded::Incomplete);
    };
    consumer_li.push(consumer);
    cursor = consumer_end;
  }
  Ok(Decoded::Done(
    (
      StreamGroup {
        name,
        last_id,
        entries_read,
        pending_li,
        consumer_li,
      },
      cursor,
    ),
    cursor,
  ))
}

/// Decodes one stream consumer with its pending identifier list.
fn read_stream_consumer(
  raw: &[u8],
  at: usize,
  limit: &RdbLimit,
  active_time: bool,
) -> Attempt<(StreamConsumer, usize)> {
  let Decoded::Done(name, mut cursor) = read_string(raw, at, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  let Some(rest) = raw.get(cursor..) else {
    return Ok(Decoded::Incomplete);
  };
  let Some((seen_time_ms, width)) = read_le_u64(rest) else {
    return Ok(Decoded::Incomplete);
  };
  cursor += width;
  let active_time_ms = if active_time {
    let Some(rest) = raw.get(cursor..) else {
      return Ok(Decoded::Incomplete);
    };
    let Some((active_time_ms, width)) = read_le_u64(rest) else {
      return Ok(Decoded::Incomplete);
    };
    cursor += width;
    active_time_ms
  } else {
    0
  };
  let Decoded::Done((pel_cnt, pel_next), _) = element_cnt(raw, cursor, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  cursor = pel_next;
  let mut pel_id_li = Vec::with_capacity(pel_cnt.min(PREALLOC_CAP));
  for _ in 0..pel_cnt {
    let Some(raw_id) = slice_at(raw, cursor, 16) else {
      return Ok(Decoded::Incomplete);
    };
    cursor += 16;
    pel_id_li.push(stream_id_of(raw_id)?);
  }
  Ok(Decoded::Done(
    (
      StreamConsumer {
        name,
        seen_time_ms,
        active_time_ms,
        pel_id_li,
      },
      cursor,
    ),
    cursor,
  ))
}

/// Decodes one 16-byte big-endian stream identifier.
fn stream_id_of(raw: &[u8]) -> Result<StreamId> {
  StreamId::from_wire(raw)
}
