//! Core `JSON.*` commands: create, read, multi-key writes, deletion and
//! document-level diagnostics.
//!
//! Every mutation runs inside one `JsonBlobStore` transaction. The path engine
//! selects borrowed values and concrete locations; the mutation replays those
//! locations on one parsed document and stores the encoded result.

use core::cmp::Ordering;

use anydb_base::{JsonbDoc, JsonbRef, JsonbValRef};
use anydb_valkey_store::{JsonBlobStore, JsonEdit};
use sonic_rs::{JsonType, JsonValueTrait, Object, Value};

use crate::{
  edit::{
    delete_loc, doc_value, insert_member, loc_value_mut, merge_patch, parse_text, set_loc,
    value_doc,
  },
  error::{Error, Result},
  eval::{LocSeg, OwnedMatch, eval_path, eval_values},
  path::{JsonPath, Seg, Selector, parse_path},
  reply::{
    JsonResp, Writer, depth_of, field_count, format_value, json_text, memory_of, resp_of, type_name,
  },
  type_def::{GetCfg, MSetItem, SetCfg},
};

/// Executes `JSON.*` commands over one JSON document store.
#[derive(Debug, Clone)]
pub struct JsonEngine<S> {
  pub(crate) store: S,
}

impl<S: JsonBlobStore> JsonEngine<S> {
  /// Binds the command engine to a document store.
  #[inline]
  #[must_use]
  pub const fn new(store: S) -> Self {
    Self { store }
  }

  /// Loads one document.
  pub(crate) async fn doc(&self, key: &[u8]) -> Result<Option<JsonbDoc>> {
    Ok(self.store.json_load(key).await?)
  }

  /// Applies one atomic document edit.
  pub(crate) async fn edit<T, F>(&self, key: &[u8], edit: F) -> Result<T>
  where
    F: FnOnce(Option<&JsonbDoc>) -> Result<(Option<JsonbDoc>, T)>,
  {
    let out = self
      .store
      .json_edit::<T, Error, _>(key, |doc| {
        let (next, value) = edit(doc)?;
        Ok(JsonEdit { doc: next, value })
      })
      .await?;
    Ok(out.value)
  }

  /// `JSON.SET`: writes one value with optional `NX` / `XX` guards.
  pub async fn set(&self, key: &[u8], path: &str, value: &[u8], cfg: SetCfg) -> Result<bool> {
    if cfg.nx && cfg.xx {
      return Err(Error::Path("NX and XX are mutually exclusive".into()));
    }
    let path = parse_path(path)?;
    let patch = parse_text(value)?;
    let patch_doc = value_doc(&patch)?;
    self
      .edit(key, |old| apply_set(old, &path, &patch, &patch_doc, cfg))
      .await
  }

  /// `JSON.GET`: reads one path or an object of several paths.
  pub async fn get(&self, key: &[u8], path_li: &[&str], cfg: &GetCfg) -> Result<Option<String>> {
    let parsed_path_li = command_path_li(path_li)?;
    let loaded = match top_key_li(&parsed_path_li) {
      Some(top_key_li) => self.store.json_load_top_li(key, &top_key_li).await?,
      None => self.store.json_load(key).await?,
    };
    let Some(doc) = loaded else {
      return Ok(None);
    };
    if parsed_path_li.len() == 1 {
      let found = eval_values(doc.as_ref(), &parsed_path_li[0]);
      // A key that exists but a path that selects nothing is a missing path,
      // not a null value: upstream clients distinguish the two.
      if found.is_empty() {
        return Err(Error::PathNotFound);
      }
      return Ok(match found.len() {
        1 => Some(format_value(found[0], cfg)?),
        _ => {
          let mut writer = Writer::new(cfg);
          writer.value_li(&found)?;
          Some(writer.into_string())
        }
      });
    }
    let mut writer = Writer::new(cfg);
    writer.begin_object();
    let mut first = true;
    for (raw, path) in path_li.iter().zip(parsed_path_li.iter()) {
      let found = eval_values(doc.as_ref(), path);
      if found.is_empty() {
        continue;
      }
      writer.before_member(&mut first);
      writer.member_key(raw);
      if found.len() == 1 {
        writer.value(found[0])?;
      } else {
        writer.value_li(&found)?;
      }
    }
    writer.end_object(first);
    Ok(Some(writer.into_string()))
  }

  /// `JSON.MGET`: reads one path of several documents.
  pub async fn mget(&self, key_li: &[Vec<u8>], path_raw: &str) -> Result<Vec<Option<String>>> {
    let path = parse_path(path_raw)?;
    let doc_li = self.store.json_load_many(key_li).await?;
    let mut out = Vec::with_capacity(doc_li.len());
    for doc in &doc_li {
      let Some(doc) = doc.as_ref() else {
        out.push(None);
        continue;
      };
      let found = eval_values(doc.as_ref(), &path);
      // JSONPath queries report every match as one array, while a simple
      // member path still returns its single value.
      let array_reply = path_raw.starts_with('$')
        && (path_raw.contains("..")
          || path_raw.contains('[')
          || path_raw.contains('*')
          || path_raw.contains(',')
          || path_raw.contains('?'));
      let text = if array_reply {
        let cfg = GetCfg::default();
        let mut writer = Writer::new(&cfg);
        writer.value_li(&found)?;
        Some(writer.into_string())
      } else {
        match found.len() {
          0 => None,
          1 => Some(json_text(found[0])),
          _ => {
            let cfg = GetCfg::default();
            let mut writer = Writer::new(&cfg);
            writer.value_li(&found)?;
            Some(writer.into_string())
          }
        }
      };
      out.push(text);
    }
    Ok(out)
  }

  /// `JSON.MSET`: atomically writes several `key path value` triples.
  ///
  /// Repeated keys are merged in argument order, and every key commits in one
  /// transaction, so an interleaved writer never observes a half-applied batch.
  pub async fn mset(&self, item_li: &[MSetItem]) -> Result<()> {
    let mut key_li: Vec<Vec<u8>> = Vec::new();
    let mut group_li: Vec<Vec<usize>> = Vec::new();
    for (idx, item) in item_li.iter().enumerate() {
      match key_li.iter().position(|key| key == &item.key) {
        Some(pos) => group_li[pos].push(idx),
        None => {
          key_li.push(item.key.clone());
          group_li.push(vec![idx]);
        }
      }
    }
    let mut patch_li = Vec::with_capacity(item_li.len());
    for item in item_li {
      patch_li.push((parse_path(&item.path)?, parse_text(&item.value)?));
    }
    self
      .store
      .json_edit_many::<(), Error, _>(&key_li, |doc_li| {
        let mut next_li = Vec::with_capacity(doc_li.len());
        for (pos, idx_li) in group_li.iter().enumerate() {
          let mut current = doc_li[pos].clone();
          for &idx in idx_li {
            let (path, patch) = &patch_li[idx];
            let patch_doc = value_doc(patch)?;
            let (next, _) =
              apply_set(current.as_ref(), path, patch, &patch_doc, SetCfg::default())?;
            current = next;
          }
          next_li.push(current);
        }
        Ok((next_li, ()))
      })
      .await?;
    Ok(())
  }

  /// `JSON.MERGE`: applies an RFC 7396 merge patch at one path.
  pub async fn merge(&self, key: &[u8], path: &str, patch: &[u8]) -> Result<()> {
    let path = parse_path(path)?;
    let patch = parse_text(patch)?;
    self
      .edit(key, |old| {
        let Some(old) = old else {
          if !path.is_root() {
            return Err(Error::RootCreation);
          }
          let mut root = Value::from(Object::new());
          merge_patch(&mut root, &patch);
          return Ok((Some(value_doc(&root)?), ()));
        };
        let found = eval_path(old.as_ref(), &path);
        if found.is_empty() {
          return Err(Error::PathNotFound);
        }
        let mut root = doc_value(old)?;
        if !path.is_root() && patch.get_type() == JsonType::Null {
          let mut loc_li: Vec<Vec<LocSeg>> = found.iter().map(|item| item.loc.clone()).collect();
          loc_li.sort_by(|left, right| loc_order(left, right));
          for loc in &loc_li {
            delete_loc(&mut root, loc);
          }
          return Ok((Some(value_doc(&root)?), ()));
        }
        for item in &found {
          let Some(slot) = loc_value_mut(&mut root, &item.loc) else {
            return Err(Error::PathNotFound);
          };
          merge_patch(slot, &patch);
        }
        Ok((Some(value_doc(&root)?), ()))
      })
      .await
  }

  /// `JSON.DEL` / `JSON.FORGET`: deletes every selected path.
  pub async fn del(&self, key: &[u8], path_li: &[&str]) -> Result<usize> {
    let parsed_path_li = if path_li.is_empty() {
      vec![parse_path("$")?]
    } else {
      path_li
        .iter()
        .map(|path| parse_path(path))
        .collect::<Result<Vec<_>>>()?
    };
    if parsed_path_li.iter().any(JsonPath::is_root) {
      return self
        .edit(key, |old| match old {
          Some(_) => Ok((None, 1)),
          None => Ok((None, 0)),
        })
        .await;
    }
    self
      .edit(key, |old| {
        let Some(old) = old else {
          return Ok((None, 0));
        };
        let mut loc_li = Vec::new();
        for path in &parsed_path_li {
          for item in eval_path(old.as_ref(), path) {
            if !loc_li.contains(&item.loc) {
              loc_li.push(item.loc);
            }
          }
        }
        loc_li.sort_by(|left, right| loc_order(left, right));
        let mut root = doc_value(old)?;
        let mut count = 0_usize;
        for loc in &loc_li {
          if delete_loc(&mut root, loc) {
            count += 1;
          }
        }
        if count == 0 {
          return Ok((Some(old.clone()), 0));
        }
        Ok((Some(value_doc(&root)?), count))
      })
      .await
  }

  /// `JSON.FORGET`: alias of [`Self::del`].
  pub async fn forget(&self, key: &[u8], path_li: &[&str]) -> Result<usize> {
    self.del(key, path_li).await
  }

  /// `JSON.TYPE`: reports the canonical type of each path.
  pub async fn type_li(&self, key: &[u8], path_li: &[&str]) -> Result<Vec<Option<String>>> {
    let parsed_path_li = command_path_li(path_li)?;
    let Some(doc) = self.doc(key).await? else {
      return Ok(vec![None; parsed_path_li.len()]);
    };
    let mut out = Vec::new();
    for path in &parsed_path_li {
      let found = eval_values(doc.as_ref(), path);
      if found.is_empty() {
        out.push(None);
        continue;
      }
      for value in found {
        out.push(Some(type_name(value).to_owned()));
      }
    }
    Ok(out)
  }

  /// `JSON.RESP`: projects each path into its RESP-shaped value.
  pub async fn resp_li(&self, key: &[u8], path_li: &[&str]) -> Result<Vec<Option<JsonResp>>> {
    let parsed_path_li = command_path_li(path_li)?;
    let Some(doc) = self.doc(key).await? else {
      return Ok(Vec::new());
    };
    let mut out = Vec::new();
    for path in &parsed_path_li {
      for value in eval_values(doc.as_ref(), path) {
        out.push(Some(resp_of(value)?));
      }
    }
    Ok(out)
  }

  /// `JSON.DEBUG MEMORY`: standalone byte size of one selected value.
  pub async fn debug_memory(&self, key: &[u8], path: &str) -> Result<Option<usize>> {
    let path = parse_path(path)?;
    self.debug_of(key, &path, memory_of).await
  }

  /// `JSON.DEBUG DEPTH`: maximum nesting depth of one selected value.
  pub async fn debug_depth(&self, key: &[u8], path: &str) -> Result<Option<usize>> {
    let path = parse_path(path)?;
    self.debug_of(key, &path, depth_of).await
  }

  /// `JSON.DEBUG FIELDS`: recursive field count of one selected value.
  pub async fn debug_fields(&self, key: &[u8], path: &str) -> Result<Option<usize>> {
    let path = parse_path(path)?;
    self.debug_of(key, &path, field_count).await
  }

  async fn debug_of(
    &self,
    key: &[u8],
    path: &JsonPath,
    metric: fn(JsonbValRef<'_>) -> Result<usize>,
  ) -> Result<Option<usize>> {
    let Some(doc) = self.doc(key).await? else {
      return Ok(None);
    };
    match eval_values(doc.as_ref(), path).first() {
      Some(value) => Ok(Some(metric(*value)?)),
      None => Ok(None),
    }
  }
}

/// Top-level object member names observed by one read path list.
///
/// Returns `None` when any path may observe members outside a fixed set of
/// top-level names (root, wildcard, descendant, filter, slice, or array
/// selectors), so the store falls back to a complete document read.
fn top_key_li(path_li: &[JsonPath]) -> Option<Vec<&str>> {
  let mut out = Vec::new();
  for path in path_li {
    let Some(Seg::Child(sel_li)) = path.seg_li.first() else {
      return None;
    };
    if sel_li.is_empty() {
      return None;
    }
    for selector in sel_li {
      match selector {
        Selector::Name(name) => out.push(name.as_str()),
        _ => return None,
      }
    }
  }
  (!out.is_empty()).then_some(out)
}

/// Returns the only match of one path, rejecting missing or multi-valued paths.
pub(crate) fn single_match<'a>(doc: &'a JsonbDoc, path: &JsonPath) -> Result<OwnedMatch<'a>> {
  let found = eval_path(doc.as_ref(), path);
  if found.len() > 1 {
    return Err(Error::PathMulti);
  }
  found.into_iter().next().ok_or(Error::PathNotFound)
}

/// Applies one write against the current optional document.
pub(crate) fn apply_set(
  old: Option<&JsonbDoc>,
  path: &JsonPath,
  patch: &Value,
  patch_doc: &JsonbDoc,
  cfg: SetCfg,
) -> Result<(Option<JsonbDoc>, bool)> {
  let Some(old) = old else {
    if !path.is_root() {
      return if cfg.xx {
        Ok((None, false))
      } else {
        Err(Error::RootCreation)
      };
    }
    if cfg.xx {
      return Ok((None, false));
    }
    return Ok((Some(patch_doc.clone()), true));
  };
  let mut found = eval_path(old.as_ref(), path);
  if found.is_empty() {
    if cfg.xx {
      return Ok((Some(old.clone()), false));
    }
    let mut root = doc_value(old)?;
    if !create_leaf(&mut root, old.as_ref(), path, patch.clone())? {
      return Err(Error::PathNotFound);
    }
    return Ok((Some(value_doc(&root)?), true));
  }
  if cfg.nx {
    return Ok((Some(old.clone()), false));
  }
  found.sort_by(|left, right| loc_order(&left.loc, &right.loc));
  let mut root = doc_value(old)?;
  for item in &found {
    if !set_loc(&mut root, &item.loc, patch.clone()) {
      return Err(Error::PathNotFound);
    }
  }
  Ok((Some(value_doc(&root)?), true))
}

fn create_leaf(root: &mut Value, old: JsonbRef<'_>, path: &JsonPath, patch: Value) -> Result<bool> {
  let Some((last, parent_seg_li)) = path.seg_li.split_last() else {
    return Ok(false);
  };
  let Seg::Child(sel_li) = last else {
    return Ok(false);
  };
  let [Selector::Name(name)] = sel_li.as_slice() else {
    return Ok(false);
  };
  let parent_path = JsonPath {
    seg_li: parent_seg_li.to_vec(),
  };
  let parent_li = eval_path(old, &parent_path);
  let mut created = false;
  for item in &parent_li {
    if insert_member(root, &item.loc, name, patch.clone()) {
      created = true;
    }
  }
  Ok(created)
}

/// Parses the optional path list of a read command.
pub(crate) fn command_path_li(path_li: &[&str]) -> Result<Vec<JsonPath>> {
  if path_li.is_empty() {
    return Ok(vec![parse_path("$")?]);
  }
  path_li
    .iter()
    .map(|path| parse_path(path))
    .collect::<Result<Vec<_>>>()
}

/// Orders locations so deeper rows come first, then siblings from the tail.
///
/// Comparing every segment (not only the tail) keeps this a strict total
/// order, so a sort over mixed key and index locations is deterministic.
fn loc_order(left: &[LocSeg], right: &[LocSeg]) -> Ordering {
  right.len().cmp(&left.len()).then_with(|| {
    left
      .iter()
      .zip(right)
      .map(|(left, right)| seg_order(left, right))
      .find(|ord| *ord != Ordering::Equal)
      .unwrap_or(Ordering::Equal)
  })
}

fn seg_order(left: &LocSeg, right: &LocSeg) -> Ordering {
  match (left, right) {
    (LocSeg::Key(left), LocSeg::Key(right)) => right.cmp(left),
    (LocSeg::Index(left), LocSeg::Index(right)) => right.cmp(left),
    (LocSeg::Key(_), LocSeg::Index(_)) => Ordering::Less,
    (LocSeg::Index(_), LocSeg::Key(_)) => Ordering::Greater,
  }
}
