//! In-memory document store used by the command tests.

use core::{
  cell::RefCell,
  future::Future,
  pin::pin,
  result::Result as CoreResult,
  task::{Context, Poll, Waker},
};
use std::collections::BTreeMap;

use anydb_base::JsonbDoc;
use anydb_valkey_store::{Error as StoreError, JsonBlobStore, JsonEdit, Result as StoreResult};

/// Drives one future to completion on the current thread.
pub fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(value) = fut.as_mut().poll(&mut cx) {
      return value;
    }
  }
}

/// Parses test document text.
#[must_use]
pub fn doc(text: &str) -> JsonbDoc {
  JsonbDoc::from_json_str(text).expect("test document is valid")
}

/// Collects the compact JSON text of every value selected by `path`.
#[must_use]
pub fn eval_text(doc: &JsonbDoc, path: &str) -> Vec<String> {
  let path = anydb_valkey_json::parse_path(path).expect("test path is valid");
  anydb_valkey_json::extract_path_refs(doc.as_ref(), &path)
    .into_iter()
    .map(|value| {
      let mut buf = Vec::new();
      value.write_json(&mut buf);
      String::from_utf8(buf).expect("json text is utf-8")
    })
    .collect()
}

/// Transaction-free document map with the same atomic edit contract as the store.
#[derive(Debug, Default)]
pub struct MemStore {
  map: RefCell<BTreeMap<Vec<u8>, JsonbDoc>>,
}

impl MemStore {
  /// Starts an empty store.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }
}

impl JsonBlobStore for MemStore {
  async fn json_edit<T, E, F>(&self, key: &[u8], edit: F) -> CoreResult<JsonEdit<T>, E>
  where
    F: FnOnce(Option<&JsonbDoc>) -> CoreResult<JsonEdit<T>, E>,
    E: From<StoreError>,
  {
    let current = self.map.borrow().get(key).cloned();
    let JsonEdit { doc, value } = edit(current.as_ref())?;
    match &doc {
      Some(next) => {
        self.map.borrow_mut().insert(key.to_vec(), next.clone());
      }
      None => {
        self.map.borrow_mut().remove(key);
      }
    }
    Ok(JsonEdit { doc, value })
  }

  async fn json_edit_many<T, E, F>(&self, key_li: &[Vec<u8>], edit: F) -> CoreResult<T, E>
  where
    F: FnOnce(&[Option<JsonbDoc>]) -> CoreResult<(Vec<Option<JsonbDoc>>, T), E>,
    E: From<StoreError>,
  {
    let current: Vec<Option<JsonbDoc>> = key_li
      .iter()
      .map(|key| self.map.borrow().get(key).cloned())
      .collect();
    let (next_li, value) = edit(&current)?;
    for (key, next) in key_li.iter().zip(next_li) {
      match next {
        Some(doc) => {
          self.map.borrow_mut().insert(key.clone(), doc);
        }
        None => {
          self.map.borrow_mut().remove(key);
        }
      }
    }
    Ok(value)
  }

  async fn json_load(&self, key: &[u8]) -> StoreResult<Option<JsonbDoc>> {
    Ok(self.map.borrow().get(key).cloned())
  }

  async fn json_load_many(&self, key_li: &[Vec<u8>]) -> StoreResult<Vec<Option<JsonbDoc>>> {
    Ok(
      key_li
        .iter()
        .map(|key| self.map.borrow().get(key).cloned())
        .collect(),
    )
  }
}
