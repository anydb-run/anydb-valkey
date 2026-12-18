//! Key argument positions of the data commands for ACL key-pattern checks.
//!
//! The static protocol catalogue declares every key access rule, so one scan
//! resolves the exact key arguments of a command before it reaches storage.

use core::str::from_utf8;

use anydb_valkey_proto::{CmdArg, CommandSpec, KeyBeginSearch, KeyFind, KeySpec, KeySpecFlags};

use crate::acl::{AclSelector, PERM_ALL, PERM_READ, PERM_WRITE, key_perm};

/// First key argument of `name` that `selector` cannot access.
///
/// The declarative key specs of the static catalogue resolve every command
/// key argument. A command without a catalogue row fails closed at its first
/// argument so an unknown or module command can never bypass a restricted key
/// rule. An unknown key specification also fails closed unless the invocation
/// has no arguments beyond the command name, as with `EXEC` whose queued
/// commands were checked individually. The check stays per selector: a key
/// that one selector denies cannot be allowed by another selector of the same
/// user.
pub(crate) fn selector_key_deny(
  selector: &AclSelector,
  name: &[u8],
  spec: Option<&CommandSpec>,
  arg_li: &[CmdArg<'_>],
) -> Option<usize> {
  // `allkeys` grants every key, so an unknown command or a spec without
  // argument positions must reach its handler instead of failing closed.
  if selector.allows_all_keys(PERM_ALL) {
    return None;
  }
  if name.eq_ignore_ascii_case(b"SORT") || name.eq_ignore_ascii_case(b"SORT_RO") {
    return sort_key_deny(selector, name.eq_ignore_ascii_case(b"SORT_RO"), arg_li);
  }
  let Some(spec) = spec else {
    return Some(1);
  };
  spec_key_deny(selector, name, spec.key_spec_li, arg_li)
}

/// Evaluates `SORT` and `SORT_RO` key rules, matching Valkey's
/// unrestricted-read requirement on `BY *` / `GET` patterns while keeping
/// key-pattern checks exact for the source and `STORE` destination keys.
fn sort_key_deny(selector: &AclSelector, read_only: bool, arg_li: &[CmdArg<'_>]) -> Option<usize> {
  if arg_li.len() > 1 && !arg_allowed(selector, arg_li, 1, PERM_READ) {
    return Some(1);
  }
  let mut idx = 2_usize;
  while let Some(opt) = arg_li.get(idx).map(CmdArg::as_bytes) {
    if opt.eq_ignore_ascii_case(b"ASC")
      || opt.eq_ignore_ascii_case(b"DESC")
      || opt.eq_ignore_ascii_case(b"ALPHA")
    {
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"LIMIT") {
      if idx + 2 >= arg_li.len() {
        return None;
      }
      idx += 3;
    } else if opt.eq_ignore_ascii_case(b"BY") {
      let pat = arg_li.get(idx + 1)?.as_bytes();
      if pat.contains(&b'*') && !selector.allows_all_keys(PERM_READ) {
        return Some(idx + 1);
      }
      idx += 2;
    } else if opt.eq_ignore_ascii_case(b"GET") {
      let pat = arg_li.get(idx + 1)?.as_bytes();
      if pat != b"#" && !selector.allows_all_keys(PERM_READ) {
        return Some(idx + 1);
      }
      idx += 2;
    } else if !read_only && opt.eq_ignore_ascii_case(b"STORE") {
      if idx + 1 >= arg_li.len() {
        return None;
      }
      if !arg_allowed(selector, arg_li, idx + 1, PERM_WRITE) {
        return Some(idx + 1);
      }
      idx += 2;
    } else {
      return None;
    }
  }
  None
}

/// First key argument denied by the declarative key specs of one selector.
fn spec_key_deny(
  selector: &AclSelector,
  name: &[u8],
  key_spec_li: &[KeySpec],
  arg_li: &[CmdArg<'_>],
) -> Option<usize> {
  for key_spec in key_spec_li {
    // `NOT_KEY` marks an argument that resembles a key but is not one.
    if key_spec.flag.contains(KeySpecFlags::NOT_KEY) {
      continue;
    }
    let index_li = match key_index_li(key_spec, arg_li) {
      Ok(Some(index_li)) => index_li,
      Ok(None) => {
        // An unknown key specification cannot name its key positions. An
        // invocation with no trailing arguments has no key to check, as `EXEC`
        // replays already checked queue entries; anything else fails closed.
        if arg_li.len() <= 1 {
          continue;
        }
        return Some(1);
      }
      Err(()) => return Some(0),
    };
    let perm = key_perm(name, key_spec.flag, arg_li);
    if let Some(idx) = index_li
      .into_iter()
      .find(|&idx| !arg_allowed(selector, arg_li, idx, perm))
    {
      return Some(idx);
    }
  }
  None
}

/// Key argument positions selected by one key spec.
///
/// Returns `Ok(None)` when the spec has no statically resolvable argument
/// positions, and `Err(())` when the arguments are malformed or the selected
/// position is out of range.
pub(crate) fn key_index_li(
  key_spec: &KeySpec,
  arg_li: &[CmdArg<'_>],
) -> Result<Option<Vec<usize>>, ()> {
  let start = match key_spec.begin_search {
    KeyBeginSearch::Index { pos } => usize::try_from(pos).map_err(|_| ())?,
    KeyBeginSearch::Keyword {
      keyword,
      start_from,
    } => {
      let from = usize::try_from(start_from).map_err(|_| ())?;
      match arg_li
        .iter()
        .enumerate()
        .skip(from)
        .find(|(_, arg)| arg.as_bytes().eq_ignore_ascii_case(keyword))
      {
        Some((idx, _)) => idx.checked_add(1).ok_or(())?,
        // An optional clause such as `STORE`, `KEYS` or `STREAMS` is absent,
        // so this spec selects no key at all.
        None => return Ok(Some(Vec::new())),
      }
    }
    KeyBeginSearch::Unknown => return Ok(None),
  };
  let index_li = match key_spec.key_find {
    KeyFind::Range {
      last_key,
      step,
      limit,
    } => range_index_li(start, last_key, step, limit, arg_li.len()).ok_or(())?,
    KeyFind::KeyNum {
      key_num_idx,
      first_key,
      step,
    } => {
      let num_idx = start
        .checked_add(usize::try_from(key_num_idx).map_err(|_| ())?)
        .ok_or(())?;
      let count_arg = arg_li.get(num_idx).ok_or(())?;
      let count = usize::try_from(parse_i64(count_arg.as_bytes()).ok_or(())?).map_err(|_| ())?;
      let first = start
        .checked_add(usize::try_from(first_key).map_err(|_| ())?)
        .ok_or(())?;
      let step = usize::try_from(step).map_err(|_| ())?;
      if step == 0 {
        return Err(());
      }
      // The count cannot exceed the remaining argument span, so a hostile
      // key count can never drive an unbounded allocation or a silent skip.
      let span = arg_li.len().checked_sub(first).ok_or(())?;
      if count > span {
        return Err(());
      }
      let mut index_li = Vec::with_capacity(count);
      for idx in 0..count {
        let pos = first
          .checked_add(idx.checked_mul(step).ok_or(())?)
          .ok_or(())?;
        if pos >= arg_li.len() {
          return Err(());
        }
        index_li.push(pos);
      }
      index_li
    }
    KeyFind::Unknown => return Ok(None),
  };
  Ok(Some(index_li))
}

/// Absolute key positions of one `Range` spec.
fn range_index_li(
  start: usize,
  last_key: i32,
  step: i32,
  limit: i32,
  arg_cnt: usize,
) -> Option<Vec<usize>> {
  let step = usize::try_from(step).ok()?;
  if step == 0 || start >= arg_cnt {
    return Some(Vec::new());
  }
  let last = if last_key >= 0 {
    start.checked_add(usize::try_from(last_key).ok()?)?
  } else {
    arg_cnt.checked_sub(usize::try_from(last_key.unsigned_abs()).ok()?)?
  };
  let last = last.min(arg_cnt.saturating_sub(1));
  // `limit` stops after 1/limit of the remaining arguments.
  let cap = if limit > 1 {
    Some(arg_cnt.saturating_sub(start) / usize::try_from(limit).ok()?)
  } else {
    None
  };
  if cap == Some(0) {
    return Some(Vec::new());
  }
  let mut index_li = Vec::new();
  let mut idx = start;
  while idx <= last {
    index_li.push(idx);
    if cap.is_some_and(|cap| index_li.len() >= cap) {
      break;
    }
    idx = idx.checked_add(step)?;
  }
  Some(index_li)
}

/// Whether one positional argument is allowed as a key.
fn arg_allowed(selector: &AclSelector, arg_li: &[CmdArg<'_>], idx: usize, perm: u8) -> bool {
  arg_li
    .get(idx)
    .is_none_or(|arg| selector.allows_key_access(arg.as_bytes(), perm))
}

/// Parses a strict signed integer argument.
fn parse_i64(raw: &[u8]) -> Option<i64> {
  from_utf8(raw).ok()?.parse().ok()
}
