//! `JSON.ARR*` commands.

use anydb_valkey_store::JsonBlobStore;
use sonic_rs::{Array, JsonValueMutTrait, Value};

use crate::{
  command::{JsonEngine, command_path_li, single_match},
  edit::{doc_value, loc_value_mut, parse_text, value_doc},
  error::{Error, Result},
  eval::eval_values,
  path::parse_path,
};

impl<S: JsonBlobStore> JsonEngine<S> {
  /// `JSON.ARRLEN`: array length of each path.
  pub async fn arr_len(&self, key: &[u8], path_li: &[&str]) -> Result<Vec<Option<usize>>> {
    let parsed_path_li = command_path_li(path_li)?;
    let Some(doc) = self.doc(key).await? else {
      return Ok(vec![None; parsed_path_li.len()]);
    };
    let mut out = Vec::with_capacity(parsed_path_li.len());
    for path in &parsed_path_li {
      match eval_values(doc.as_ref(), path).first() {
        Some(value) => {
          let len = value
            .as_container()
            .and_then(|container| container.array_len())
            .ok_or(Error::NotArray)?;
          out.push(Some(len));
        }
        None => out.push(None),
      }
    }
    Ok(out)
  }

  /// `JSON.ARRAPPEND`: appends values and returns the new length.
  pub async fn arr_append(&self, key: &[u8], path: &str, value_li: &[&str]) -> Result<usize> {
    let path = parse_path(path)?;
    let value_li = parse_text_li(value_li)?;
    self
      .edit(key, |old| {
        let Some(old) = old else {
          return Err(Error::PathNotFound);
        };
        let item = single_match(old, &path)?;
        let mut root = doc_value(old)?;
        let Some(slot) = loc_value_mut(&mut root, &item.loc) else {
          return Err(Error::PathNotFound);
        };
        let Some(array) = slot.as_array_mut() else {
          return Err(Error::NotArray);
        };
        for value in &value_li {
          array.push(value.clone());
        }
        let len = array.len();
        Ok((Some(value_doc(&root)?), len))
      })
      .await
  }

  /// `JSON.ARRINSERT`: inserts values before one index.
  pub async fn arr_insert(
    &self,
    key: &[u8],
    path: &str,
    index: i64,
    value_li: &[&str],
  ) -> Result<usize> {
    let path = parse_path(path)?;
    let value_li = parse_text_li(value_li)?;
    self
      .edit(key, |old| {
        let Some(old) = old else {
          return Err(Error::PathNotFound);
        };
        let item = single_match(old, &path)?;
        let mut root = doc_value(old)?;
        let Some(slot) = loc_value_mut(&mut root, &item.loc) else {
          return Err(Error::PathNotFound);
        };
        let Some(array) = slot.as_array_mut() else {
          return Err(Error::NotArray);
        };
        let pos = resolve_insert(index, array.len()).ok_or(Error::IndexRange)?;
        for (offset, value) in value_li.iter().enumerate() {
          array.insert(pos + offset, value.clone());
        }
        let len = array.len();
        Ok((Some(value_doc(&root)?), len))
      })
      .await
  }

  /// `JSON.ARRPOP`: removes and returns one array element.
  pub async fn arr_pop(
    &self,
    key: &[u8],
    path: &str,
    index: Option<i64>,
  ) -> Result<Option<String>> {
    let path = parse_path(path)?;
    self
      .edit(key, |old| {
        let Some(old) = old else {
          return Ok((None, None));
        };
        let item = match single_match(old, &path) {
          Ok(item) => item,
          Err(Error::PathMulti) => return Err(Error::PathMulti),
          Err(_) => return Ok((Some(old.clone()), None)),
        };
        let mut root = doc_value(old)?;
        let Some(slot) = loc_value_mut(&mut root, &item.loc) else {
          return Ok((Some(old.clone()), None));
        };
        let Some(array) = slot.as_array_mut() else {
          return Err(Error::NotArray);
        };
        if array.is_empty() {
          return Ok((Some(old.clone()), None));
        }
        let len = i64::try_from(array.len()).map_err(|_| Error::IndexRange)?;
        let raw = index.unwrap_or(-1);
        let resolved = if raw < 0 { len + raw } else { raw };
        let pos = resolved.clamp(0, len - 1) as usize;
        let popped = array[pos].clone();
        array.remove(pos);
        let text = sonic_rs::to_string(&popped).map_err(Error::text)?;
        Ok((Some(value_doc(&root)?), Some(text)))
      })
      .await
  }

  /// `JSON.ARRTRIM`: keeps an inclusive index range and returns the new length.
  pub async fn arr_trim(&self, key: &[u8], path: &str, start: i64, stop: i64) -> Result<usize> {
    let path = parse_path(path)?;
    self
      .edit(key, |old| {
        let Some(old) = old else {
          return Err(Error::PathNotFound);
        };
        let item = single_match(old, &path)?;
        let mut root = doc_value(old)?;
        let Some(slot) = loc_value_mut(&mut root, &item.loc) else {
          return Err(Error::PathNotFound);
        };
        let Some(array) = slot.as_array_mut() else {
          return Err(Error::NotArray);
        };
        let len = array.len();
        let Some((first, last)) = trim_bound(start, stop, len) else {
          *array = Array::new();
          return Ok((Some(value_doc(&root)?), 0));
        };
        let mut next = Array::new();
        for idx in first..=last {
          next.push(array[idx].clone());
        }
        *array = next;
        let kept = array.len();
        Ok((Some(value_doc(&root)?), kept))
      })
      .await
  }

  /// `JSON.ARRINDEX`: first index of one value inside a range.
  pub async fn arr_index(
    &self,
    key: &[u8],
    path: &str,
    value: &str,
    start: Option<i64>,
    stop: Option<i64>,
  ) -> Result<i64> {
    let path = parse_path(path)?;
    let query = parse_text(value.as_bytes())?;
    let query_doc = value_doc(&query)?;
    let Some(doc) = self.doc(key).await? else {
      return Ok(-1);
    };
    let item = match single_match(&doc, &path) {
      Ok(item) => item,
      Err(Error::PathMulti) => return Err(Error::PathMulti),
      Err(_) => return Ok(-1),
    };
    let Some(container) = item.val.as_container() else {
      return Err(Error::NotArray);
    };
    let Some(len) = container.array_len() else {
      return Err(Error::NotArray);
    };
    let Some((first, end)) = search_bound(start, stop, len) else {
      return Ok(-1);
    };
    let target = query_doc.as_ref();
    let mut item_bin = Vec::new();
    for idx in first..end {
      let Some(child) = container.get_index_usize(idx) else {
        continue;
      };
      item_bin.clear();
      if child.write_root_bin_ref(&mut item_bin) == target {
        return i64::try_from(idx).map_err(|_| Error::IndexRange);
      }
    }
    Ok(-1)
  }
}

fn parse_text_li(value_li: &[&str]) -> Result<Vec<Value>> {
  value_li
    .iter()
    .map(|raw| parse_text(raw.as_bytes()))
    .collect()
}

fn resolve_insert(index: i64, len: usize) -> Option<usize> {
  let len_i = i64::try_from(len).ok()?;
  let pos = if index < 0 {
    len_i.checked_add(index)?
  } else {
    index
  };
  if pos < 0 || pos > len_i {
    None
  } else {
    usize::try_from(pos).ok()
  }
}

fn trim_bound(start: i64, stop: i64, len: usize) -> Option<(usize, usize)> {
  let len_i = i64::try_from(len).ok()?;
  if len_i == 0 {
    return None;
  }
  let first_raw = if start < 0 { len_i + start } else { start };
  if first_raw >= len_i {
    return None;
  }
  let first = first_raw.max(0);
  let last_raw = if stop < 0 { len_i + stop } else { stop };
  let last = last_raw.min(len_i - 1);
  if first > last || last < 0 {
    return None;
  }
  Some((usize::try_from(first).ok()?, usize::try_from(last).ok()?))
}

/// Resolves an inclusive start and an exclusive stop; `stop == 0` means the
/// array tail, matching Valkey JSON and Kvrocks.
fn search_bound(start: Option<i64>, stop: Option<i64>, len: usize) -> Option<(usize, usize)> {
  let len_i = i64::try_from(len).ok()?;
  if len_i == 0 {
    return None;
  }
  let first = match start.unwrap_or(0) {
    value if value < 0 => (len_i + value).max(0),
    value => value,
  };
  let end = match stop.unwrap_or(len_i) {
    0 => len_i,
    value if value < 0 => (len_i + value).max(0),
    value => value.min(len_i),
  };
  if first >= len_i || first >= end || end <= 0 {
    return None;
  }
  Some((usize::try_from(first).ok()?, usize::try_from(end).ok()?))
}
