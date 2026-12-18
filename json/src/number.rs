//! Numeric, string, object and boolean `JSON.*` commands.

use anydb_base::{JsonbKind, JsonbValRef};
use anydb_valkey_store::JsonBlobStore;
use sonic_rs::Value;

use crate::{
  command::{JsonEngine, command_path_li, single_match},
  edit::{clear_value, doc_value, loc_value_mut, set_loc, value_doc},
  error::{Error, Result},
  eval::{eval_path, eval_values},
  path::parse_path,
  reply::json_text,
};

#[derive(Clone, Copy)]
enum Num {
  Int(i64),
  Float(f64),
}

impl<S: JsonBlobStore> JsonEngine<S> {
  /// `JSON.NUMINCRBY`: adds one numeric amount at a path.
  pub async fn num_incrby(&self, key: &[u8], path: &str, delta: &str) -> Result<String> {
    self.num_apply(key, path, delta, false).await
  }

  /// `JSON.NUMMULTBY`: multiplies the value at a path by one amount.
  pub async fn num_multby(&self, key: &[u8], path: &str, factor: &str) -> Result<String> {
    self.num_apply(key, path, factor, true).await
  }

  async fn num_apply(
    &self,
    key: &[u8],
    path: &str,
    operand: &str,
    multiply: bool,
  ) -> Result<String> {
    let path = parse_path(path)?;
    let operand = parse_num(operand)?;
    self
      .edit(key, |old| {
        let Some(old) = old else {
          return Err(Error::PathNotFound);
        };
        let item = single_match(old, &path)?;
        let current = val_num(item.val)?;
        let next = if multiply {
          mul_num(current, operand)?
        } else {
          add_num(current, operand)?
        };
        let mut root = doc_value(old)?;
        if !set_loc(&mut root, &item.loc, num_value(next)?) {
          return Err(Error::PathNotFound);
        }
        Ok((Some(value_doc(&root)?), num_text(next)))
      })
      .await
  }

  /// `JSON.STRAPPEND`: appends text to a string value.
  pub async fn str_append(&self, key: &[u8], path: &str, suffix: &str) -> Result<Option<usize>> {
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
        let Some(text) = item.val.as_str() else {
          return Err(Error::NotString);
        };
        let next = format!("{text}{suffix}");
        let mut root = doc_value(old)?;
        if !set_loc(&mut root, &item.loc, Value::from(next.as_str())) {
          return Err(Error::PathNotFound);
        }
        let len = next.chars().count();
        Ok((Some(value_doc(&root)?), Some(len)))
      })
      .await
  }

  /// `JSON.STRLEN`: string length of each path.
  pub async fn str_len(&self, key: &[u8], path_li: &[&str]) -> Result<Vec<Option<usize>>> {
    let parsed_path_li = command_path_li(path_li)?;
    let Some(doc) = self.doc(key).await? else {
      return Ok(vec![None; parsed_path_li.len()]);
    };
    let mut out = Vec::with_capacity(parsed_path_li.len());
    for path in &parsed_path_li {
      match eval_values(doc.as_ref(), path).first() {
        Some(value) => {
          let text = value.as_str().ok_or(Error::NotString)?;
          out.push(Some(text.chars().count()));
        }
        None => out.push(None),
      }
    }
    Ok(out)
  }

  /// `JSON.OBJKEYS`: member names of each object path.
  pub async fn obj_keys(&self, key: &[u8], path_li: &[&str]) -> Result<Vec<Option<Vec<String>>>> {
    let parsed_path_li = command_path_li(path_li)?;
    let Some(doc) = self.doc(key).await? else {
      return Ok(vec![None; parsed_path_li.len()]);
    };
    let mut out = Vec::with_capacity(parsed_path_li.len());
    for path in &parsed_path_li {
      match eval_values(doc.as_ref(), path).first() {
        Some(value) => {
          let container = value.as_container().ok_or(Error::NotObject)?;
          let len = container.object_len().ok_or(Error::NotObject)?;
          let key_li = (0..len)
            .filter_map(|idx| container.object_pair(idx).map(|(key, _)| key.to_owned()))
            .collect();
          out.push(Some(key_li));
        }
        None => out.push(None),
      }
    }
    Ok(out)
  }

  /// `JSON.OBJLEN`: member count of each object path.
  pub async fn obj_len(&self, key: &[u8], path_li: &[&str]) -> Result<Vec<Option<usize>>> {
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
            .and_then(|container| container.object_len())
            .ok_or(Error::NotObject)?;
          out.push(Some(len));
        }
        None => out.push(None),
      }
    }
    Ok(out)
  }

  /// `JSON.TOGGLE`: flips one boolean value.
  pub async fn toggle(&self, key: &[u8], path: &str) -> Result<Option<bool>> {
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
        let next = !item.val.as_bool().ok_or(Error::NotBool)?;
        let mut root = doc_value(old)?;
        if !set_loc(&mut root, &item.loc, Value::from(next)) {
          return Err(Error::PathNotFound);
        }
        Ok((Some(value_doc(&root)?), Some(next)))
      })
      .await
  }

  /// `JSON.CLEAR`: clears every selected container, number or string.
  pub async fn clear(&self, key: &[u8], path: &str) -> Result<usize> {
    let path = parse_path(path)?;
    self
      .edit(key, |old| {
        let Some(old) = old else {
          return Ok((None, 0));
        };
        let found = eval_path(old.as_ref(), &path);
        if found.is_empty() {
          return Ok((Some(old.clone()), 0));
        }
        let mut root = doc_value(old)?;
        let mut count = 0_usize;
        for item in &found {
          let Some(slot) = loc_value_mut(&mut root, &item.loc) else {
            continue;
          };
          if clear_value(slot) {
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
}

fn parse_num(raw: &str) -> Result<Num> {
  if let Ok(value) = raw.parse::<i64>() {
    return Ok(Num::Int(value));
  }
  let value = raw.parse::<f64>().map_err(|_| Error::NotNumber)?;
  if value.is_nan() {
    return Err(Error::NotNumber);
  }
  if !value.is_finite() {
    return Err(Error::Overflow);
  }
  Ok(Num::Float(value))
}

fn val_num(val: JsonbValRef<'_>) -> Result<Num> {
  if let Some(value) = val.as_i64() {
    return Ok(Num::Int(value));
  }
  if val.kind() != JsonbKind::Number {
    return Err(Error::NotNumber);
  }
  let value = json_text(val)
    .parse::<f64>()
    .map_err(|_| Error::NotNumber)?;
  if !value.is_finite() {
    return Err(Error::Overflow);
  }
  Ok(Num::Float(value))
}

fn add_num(left: Num, right: Num) -> Result<Num> {
  match (left, right) {
    (Num::Int(left), Num::Int(right)) => {
      left.checked_add(right).map(Num::Int).ok_or(Error::Overflow)
    }
    _ => finite(left.f64() + right.f64()),
  }
}

fn mul_num(left: Num, right: Num) -> Result<Num> {
  match (left, right) {
    (Num::Int(left), Num::Int(right)) => {
      left.checked_mul(right).map(Num::Int).ok_or(Error::Overflow)
    }
    _ => finite(left.f64() * right.f64()),
  }
}

impl Num {
  fn f64(self) -> f64 {
    match self {
      Self::Int(value) => value as f64,
      Self::Float(value) => value,
    }
  }
}

fn finite(value: f64) -> Result<Num> {
  if value.is_finite() {
    Ok(Num::Float(value))
  } else {
    Err(Error::Overflow)
  }
}

fn num_value(value: Num) -> Result<Value> {
  match value {
    Num::Int(value) => Ok(Value::from(value)),
    Num::Float(value) => Value::new_f64(value).ok_or(Error::Overflow),
  }
}

fn num_text(value: Num) -> String {
  match value {
    Num::Int(value) => value.to_string(),
    Num::Float(value) => value.to_string(),
  }
}
