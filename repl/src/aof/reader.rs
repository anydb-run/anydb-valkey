//! Streaming RESP command reader of the AOF replayer.

use anydb_base::TimeoutBudget;
use anydb_valkey_proto::RespDecoder;
use hio_sync::AbortToken;
use ihash::{HashMap, HashMapExt};

use crate::{
  aof::{
    AofEntry, AofStreamEntry, AofStreamField, AofValue, MAX_AOF_FRAME_BYTES, checkpoint,
    frame_arg_li, parse_score, parse_stream_id, parse_u64,
  },
  error::{Error, Result},
  rdb::{HashField, ZSetItem},
};

/// Command names understood by the reader.
const CMD_SELECT: &[u8] = b"SELECT";
const CMD_DEL: &[u8] = b"DEL";
const CMD_SET: &[u8] = b"SET";
const CMD_PEXPIREAT: &[u8] = b"PEXPIREAT";
const CMD_HSET: &[u8] = b"HSET";
const CMD_HMSET: &[u8] = b"HMSET";
const CMD_HPEXPIREAT: &[u8] = b"HPEXPIREAT";
const CMD_RPUSH: &[u8] = b"RPUSH";
const CMD_SADD: &[u8] = b"SADD";
const CMD_ZADD: &[u8] = b"ZADD";
const CMD_XADD: &[u8] = b"XADD";
const TOKEN_FIELDS: &[u8] = b"FIELDS";

/// Streaming RESP command reader.
#[derive(Debug)]
pub struct AofReader<'a> {
  raw: &'a [u8],
  pos: usize,
  db_id: u64,
  pending: Option<AofEntry>,
  /// Position of every element of the pending hash, set or sorted set.
  pending_index: HashMap<Vec<u8>, usize>,
}

impl<'a> AofReader<'a> {
  /// Wraps one complete AOF byte string.
  #[must_use]
  pub fn new(raw: &'a [u8]) -> Self {
    Self {
      raw,
      pos: 0,
      db_id: 0,
      pending: None,
      pending_index: HashMap::new(),
    }
  }

  /// Database selected after the records decoded so far.
  #[inline]
  #[must_use]
  pub const fn db_id(&self) -> u64 {
    self.db_id
  }

  /// Returns the next complete record, or `None` at the end of the payload.
  ///
  /// # Errors
  ///
  /// Rejects a cancelled or timed-out call, a truncated frame, an oversized
  /// frame and any command outside the AOF rewrite subset.
  pub fn next_entry(
    &mut self,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Option<AofEntry>> {
    loop {
      checkpoint(budget, abort)?;
      if self.pos == self.raw.len() {
        return Ok(self.take_pending());
      }
      let mut decoder = RespDecoder::new(&self.raw[self.pos..]);
      let frame = match decoder.next_frame() {
        Ok(Some(frame)) => frame,
        // Trailing bytes that do not form a complete frame are a truncated
        // payload, never a clean end of stream.
        Ok(None) => return Err(Error::Corrupt),
        Err(_) => return Err(Error::Corrupt),
      };
      let used = decoder.position();
      if used == 0 || used > MAX_AOF_FRAME_BYTES {
        return Err(Error::Corrupt);
      }
      self.pos = self.pos.checked_add(used).ok_or(Error::Corrupt)?;
      let arg_li = frame_arg_li(&frame)?;
      if let Some(entry) = self.apply(&arg_li)? {
        return Ok(Some(entry));
      }
    }
  }

  /// Merges one command into the pending record.
  fn apply(&mut self, arg_li: &[Vec<u8>]) -> Result<Option<AofEntry>> {
    let Some((name, rest)) = arg_li.split_first() else {
      return Err(Error::Corrupt);
    };
    if name.eq_ignore_ascii_case(CMD_SELECT) {
      let [db] = rest else {
        return Err(Error::Corrupt);
      };
      self.db_id = parse_u64(db)?;
      return Ok(self.take_pending());
    }
    if name.eq_ignore_ascii_case(CMD_DEL) {
      let [key] = rest else {
        return Err(Error::Corrupt);
      };
      let entry = AofEntry::Delete {
        db_id: self.db_id,
        key: key.clone(),
      };
      let previous = self.take_pending();
      self.pending = Some(entry);
      return Ok(previous);
    }
    if name.eq_ignore_ascii_case(CMD_SET) {
      let [key, value] = rest else {
        return Err(Error::Corrupt);
      };
      return Ok(self.start_put(key, AofValue::String(value.clone())));
    }
    if name.eq_ignore_ascii_case(CMD_PEXPIREAT) {
      let [key, expire] = rest else {
        return Err(Error::Corrupt);
      };
      let expire_at_ms = parse_u64(expire)?;
      let Some(AofEntry::Put {
        key: pending_key,
        expire_at_ms: pending_expire,
        ..
      }) = self.pending.as_mut()
      else {
        return Err(Error::Corrupt);
      };
      if pending_key != key {
        return Err(Error::Corrupt);
      }
      *pending_expire = Some(expire_at_ms);
      return Ok(None);
    }
    if name.eq_ignore_ascii_case(CMD_HSET) || name.eq_ignore_ascii_case(CMD_HMSET) {
      let Some((key, pair_li)) = rest.split_first() else {
        return Err(Error::Corrupt);
      };
      if pair_li.is_empty() || !pair_li.len().is_multiple_of(2) {
        return Err(Error::Corrupt);
      }
      let field_li = pair_li
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| HashField {
          field: pair[0].clone(),
          value: pair[1].clone(),
          expire_at_ms: None,
        })
        .collect();
      return self.merge_hash(key, field_li);
    }
    if name.eq_ignore_ascii_case(CMD_HPEXPIREAT) {
      let Some((key, tail)) = rest.split_first() else {
        return Err(Error::Corrupt);
      };
      let [expire, token, cnt, field_li @ ..] = tail else {
        return Err(Error::Corrupt);
      };
      if !token.eq_ignore_ascii_case(TOKEN_FIELDS) {
        return Err(Error::Corrupt);
      }
      let expire_at_ms = parse_u64(expire)?;
      let cnt = parse_u64(cnt)?;
      if usize::try_from(cnt).ok() != Some(field_li.len()) {
        return Err(Error::Corrupt);
      }
      let mut index_li = Vec::with_capacity(field_li.len());
      for field in field_li {
        let Some(&index) = self.pending_index.get(field) else {
          return Err(Error::Corrupt);
        };
        index_li.push(index);
      }
      let Some(AofEntry::Put {
        key: pending_key,
        value: AofValue::Hash(hash_li),
        ..
      }) = self.pending.as_mut()
      else {
        return Err(Error::Corrupt);
      };
      if pending_key != key {
        return Err(Error::Corrupt);
      }
      for index in index_li {
        hash_li.get_mut(index).ok_or(Error::Corrupt)?.expire_at_ms = Some(expire_at_ms);
      }
      return Ok(None);
    }
    if name.eq_ignore_ascii_case(CMD_RPUSH) {
      let Some((key, element_li)) = rest.split_first() else {
        return Err(Error::Corrupt);
      };
      if element_li.is_empty() {
        return Err(Error::Corrupt);
      }
      return self.merge_list(key, element_li);
    }
    if name.eq_ignore_ascii_case(CMD_SADD) {
      let Some((key, member_li)) = rest.split_first() else {
        return Err(Error::Corrupt);
      };
      if member_li.is_empty() {
        return Err(Error::Corrupt);
      }
      return self.merge_set(key, member_li);
    }
    if name.eq_ignore_ascii_case(CMD_ZADD) {
      let Some((key, pair_li)) = rest.split_first() else {
        return Err(Error::Corrupt);
      };
      if pair_li.is_empty() || !pair_li.len().is_multiple_of(2) {
        return Err(Error::Corrupt);
      }
      let mut item_li = Vec::with_capacity(pair_li.len() / 2);
      for pair in pair_li.as_chunks::<2>().0 {
        let score = parse_score(&pair[0])?;
        item_li.push(ZSetItem {
          member: pair[1].clone(),
          score,
        });
      }
      return self.merge_zset(key, item_li);
    }
    if name.eq_ignore_ascii_case(CMD_XADD) {
      let Some((key, tail)) = rest.split_first() else {
        return Err(Error::Corrupt);
      };
      let Some((id, field_value_li)) = tail.split_first() else {
        return Err(Error::Corrupt);
      };
      if field_value_li.is_empty() || !field_value_li.len().is_multiple_of(2) {
        return Err(Error::Corrupt);
      }
      let field_li = field_value_li
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| AofStreamField {
          field: pair[0].clone(),
          value: pair[1].clone(),
        })
        .collect();
      let entry = AofStreamEntry {
        id: parse_stream_id(id)?,
        field_li,
      };
      return self.merge_stream(key, entry);
    }
    Err(Error::Corrupt)
  }

  /// Starts one new record and clears the element index it invalidates.
  fn start_put(&mut self, key: &[u8], value: AofValue) -> Option<AofEntry> {
    self.pending_index.clear();
    self.pending.replace(AofEntry::Put {
      db_id: self.db_id,
      key: key.to_vec(),
      expire_at_ms: None,
      value,
    })
  }

  /// Returns the pending record and clears its element index.
  fn take_pending(&mut self) -> Option<AofEntry> {
    self.pending_index.clear();
    self.pending.take()
  }

  /// Extends a same-key hash body or starts a new one.
  ///
  /// The element index lives across commands, so merging one more `HSET` costs
  /// one hash lookup per field instead of rescanning the whole body.
  fn merge_hash(&mut self, key: &[u8], new_li: Vec<HashField>) -> Result<Option<AofEntry>> {
    if self.pending_value(key).is_none() {
      let mut field_li = Vec::with_capacity(new_li.len());
      let mut index = HashMap::with_capacity(new_li.len());
      for field in new_li {
        match index.get(&field.field) {
          Some(&position) => field_li[position] = field,
          None => {
            index.insert(field.field.clone(), field_li.len());
            field_li.push(field);
          }
        }
      }
      self.pending_index = index;
      return Ok(self.pending.replace(AofEntry::Put {
        db_id: self.db_id,
        key: key.to_vec(),
        expire_at_ms: None,
        value: AofValue::Hash(field_li),
      }));
    }
    let Some(AofEntry::Put {
      value: AofValue::Hash(field_li),
      ..
    }) = self.pending.as_mut()
    else {
      return Err(Error::Corrupt);
    };
    for field in new_li {
      if let Some(&position) = self.pending_index.get(&field.field) {
        let target = field_li.get_mut(position).ok_or(Error::Corrupt)?;
        target.value = field.value;
        if field.expire_at_ms.is_some() {
          target.expire_at_ms = field.expire_at_ms;
        }
      } else {
        self
          .pending_index
          .insert(field.field.clone(), field_li.len());
        field_li.push(field);
      }
    }
    Ok(None)
  }

  /// Appends list elements or starts a new list.
  fn merge_list(&mut self, key: &[u8], new_li: &[Vec<u8>]) -> Result<Option<AofEntry>> {
    if self.pending_value(key).is_none() {
      return Ok(self.start_put(key, AofValue::List(new_li.to_vec())));
    }
    let Some(AofEntry::Put {
      value: AofValue::List(element_li),
      ..
    }) = self.pending.as_mut()
    else {
      return Err(Error::Corrupt);
    };
    element_li.extend_from_slice(new_li);
    Ok(None)
  }

  /// Adds set members or starts a new set.
  fn merge_set(&mut self, key: &[u8], new_li: &[Vec<u8>]) -> Result<Option<AofEntry>> {
    if self.pending_value(key).is_none() {
      let mut member_li = Vec::with_capacity(new_li.len());
      let mut index = HashMap::with_capacity(new_li.len());
      for member in new_li {
        if index.contains_key(member) {
          continue;
        }
        index.insert(member.clone(), member_li.len());
        member_li.push(member.clone());
      }
      self.pending_index = index;
      return Ok(self.pending.replace(AofEntry::Put {
        db_id: self.db_id,
        key: key.to_vec(),
        expire_at_ms: None,
        value: AofValue::Set(member_li),
      }));
    }
    let Some(AofEntry::Put {
      value: AofValue::Set(member_li),
      ..
    }) = self.pending.as_mut()
    else {
      return Err(Error::Corrupt);
    };
    for member in new_li {
      if self.pending_index.contains_key(member) {
        continue;
      }
      self.pending_index.insert(member.clone(), member_li.len());
      member_li.push(member.clone());
    }
    Ok(None)
  }

  /// Adds sorted-set members or starts a new sorted set.
  fn merge_zset(&mut self, key: &[u8], new_li: Vec<ZSetItem>) -> Result<Option<AofEntry>> {
    if self.pending_value(key).is_none() {
      let mut item_li = Vec::with_capacity(new_li.len());
      let mut index = HashMap::with_capacity(new_li.len());
      for item in new_li {
        match index.get(&item.member) {
          Some(&position) => item_li[position] = item,
          None => {
            index.insert(item.member.clone(), item_li.len());
            item_li.push(item);
          }
        }
      }
      self.pending_index = index;
      return Ok(self.pending.replace(AofEntry::Put {
        db_id: self.db_id,
        key: key.to_vec(),
        expire_at_ms: None,
        value: AofValue::ZSet(item_li),
      }));
    }
    let Some(AofEntry::Put {
      value: AofValue::ZSet(item_li),
      ..
    }) = self.pending.as_mut()
    else {
      return Err(Error::Corrupt);
    };
    for item in new_li {
      if let Some(&position) = self.pending_index.get(&item.member) {
        if let Some(slot) = item_li.get_mut(position) {
          slot.score = item.score;
        }
      } else {
        self
          .pending_index
          .insert(item.member.clone(), item_li.len());
        item_li.push(item);
      }
    }
    Ok(None)
  }

  /// Appends stream entries or starts a new stream.
  fn merge_stream(&mut self, key: &[u8], entry: AofStreamEntry) -> Result<Option<AofEntry>> {
    if self.pending_value(key).is_none() {
      return Ok(self.start_put(key, AofValue::Stream(vec![entry])));
    }
    let Some(AofEntry::Put {
      value: AofValue::Stream(entry_li),
      ..
    }) = self.pending.as_mut()
    else {
      return Err(Error::Corrupt);
    };
    entry_li.push(entry);
    Ok(None)
  }

  /// Body of the pending record when it belongs to `key` in the selected database.
  fn pending_value(&self, key: &[u8]) -> Option<&AofValue> {
    match self.pending.as_ref() {
      Some(AofEntry::Put {
        db_id,
        key: pending_key,
        value,
        ..
      }) if *db_id == self.db_id && pending_key == key => Some(value),
      _ => None,
    }
  }
}
