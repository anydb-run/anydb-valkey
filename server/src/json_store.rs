//! [`JsonBlobStore`] adapter sharing the worker core's cached Valkey store.

use core::{future::Future, result::Result as CoreResult};
use std::rc::Rc;

use anydb_base::JsonbDoc;
use anydb_kv::KvClient;
use anydb_valkey_store::{
  Error as StoreError, JsonBlobStore, JsonEdit, Result as StoreResult, ValkeyStore,
};

use crate::{
  backend::SearchHandle,
  search_hook::{SearchHook, ensure_expire_hook},
};

/// [`JsonBlobStore`] over the shared cached store of one worker core.
///
/// The engine borrows the store through an `Rc`, so the document engine and
/// the data command family share one deferred expiry queue and one sampling
/// seed instead of opening a second store per database.
pub(crate) struct JsonStore<B: KvClient + 'static> {
  store: Rc<ValkeyStore<B>>,
  engine: SearchHandle<B>,
}

impl<B: KvClient + 'static> JsonStore<B> {
  /// Binds the document engine to one cached store and search engine.
  #[inline]
  pub(crate) fn new(store: Rc<ValkeyStore<B>>, engine: SearchHandle<B>) -> Self {
    ensure_expire_hook(&store, &engine);
    Self { store, engine }
  }

  /// Builds the secondary-index hook of one document edit.
  fn hook(&self) -> SearchHook<B> {
    SearchHook::new(Rc::clone(&self.store), Rc::clone(&self.engine))
  }
}

impl<B: KvClient + 'static> Clone for JsonStore<B> {
  fn clone(&self) -> Self {
    Self {
      store: Rc::clone(&self.store),
      engine: Rc::clone(&self.engine),
    }
  }
}

impl<B: KvClient + 'static> JsonBlobStore for JsonStore<B> {
  fn json_edit<T, E, F>(
    &self,
    key: &[u8],
    edit: F,
  ) -> impl Future<Output = CoreResult<JsonEdit<T>, E>>
  where
    F: FnOnce(Option<&JsonbDoc>) -> CoreResult<JsonEdit<T>, E>,
    E: From<StoreError>,
  {
    let store = Rc::clone(&self.store);
    let hook = self.hook();
    async move { store.json_edit_with_hook(key, &hook, edit).await }
  }

  fn json_edit_many<T, E, F>(
    &self,
    key_li: &[Vec<u8>],
    edit: F,
  ) -> impl Future<Output = CoreResult<T, E>>
  where
    F: FnOnce(&[Option<JsonbDoc>]) -> CoreResult<(Vec<Option<JsonbDoc>>, T), E>,
    E: From<StoreError>,
  {
    let store = Rc::clone(&self.store);
    let hook = self.hook();
    async move { store.json_edit_many_with_hook(key_li, &hook, edit).await }
  }

  fn json_load(&self, key: &[u8]) -> impl Future<Output = StoreResult<Option<JsonbDoc>>> {
    self.store.json_load(key)
  }

  fn json_load_many(
    &self,
    key_li: &[Vec<u8>],
  ) -> impl Future<Output = StoreResult<Vec<Option<JsonbDoc>>>> {
    self.store.json_load_many(key_li)
  }

  fn json_load_top_li(
    &self,
    key: &[u8],
    top_key_li: &[&str],
  ) -> impl Future<Output = StoreResult<Option<JsonbDoc>>> {
    let store = Rc::clone(&self.store);
    let key = key.to_vec();
    let top_key_li: Vec<String> = top_key_li.iter().map(|name| (*name).to_owned()).collect();
    async move {
      let name_li: Vec<&str> = top_key_li.iter().map(String::as_str).collect();
      store.json_load_top_li(&key, &name_li).await
    }
  }
}
