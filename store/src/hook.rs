//! Secondary-index hooks running inside one data transaction.
//!
//! A data command stages its container mutations and then hands that same
//! transaction to a [`TxnHook`]. The hook appends the index rows of every
//! affected key before the commit, so the container data and its index become
//! visible at one timestamp. Once the commit succeeds, the hook flushes the
//! pending vector merges of the indexes it reported.
//!
//! A hook is stateless with respect to the keys: the store passes every
//! affected key and the hook reads the post-write state through the open
//! transaction, so one hook instance serves every command of a database.

use core::{future::Future, result::Result as CoreResult};

use anydb_base::JsonbDoc;
use anydb_kv::{KvClient, TiKvTxn};

use crate::Error;

/// Secondary-index maintenance of one data transaction.
pub trait TxnHook<B: KvClient + 'static> {
  /// Failure reported by this hook.
  type Error;

  /// Appends the index mutations of `key_li` to `txn`.
  ///
  /// The container mutations are already staged, so every read through `txn`
  /// observes the post-write state. The returned names are the vector indexes
  /// whose pending merges must be flushed after the commit.
  fn attach<'a>(
    &'a self,
    txn: &'a mut TiKvTxn<B>,
    key_li: &'a [&'a [u8]],
  ) -> impl Future<Output = CoreResult<Vec<Box<str>>, Self::Error>> + 'a;

  /// Appends index mutations of `key_li` with the post-write JSON documents
  /// already produced by the JSON edit path.
  ///
  /// `doc_li` is aligned with `key_li`: an entry is `Some` when the staged
  /// transaction wrote that key as JSON and the caller still owns the
  /// validated document, so the hook can project it without rereading or
  /// copying the document bytes. An empty entry marks an unchanged document
  /// written by the same edit path. A hook that does not handle JSON writes
  /// falls back to [`Self::attach`].
  fn attach_json<'a>(
    &'a self,
    txn: &'a mut TiKvTxn<B>,
    key_li: &'a [&'a [u8]],
    _doc_li: &'a [Option<&'a JsonbDoc>],
  ) -> impl Future<Output = CoreResult<Vec<Box<str>>, Self::Error>> + 'a {
    self.attach(txn, key_li)
  }

  /// Flushes the pending merges of the indexes returned by [`Self::attach`].
  fn after_commit<'a>(
    &'a self,
    name_li: &'a [Box<str>],
  ) -> impl Future<Output = CoreResult<(), Self::Error>> + 'a;

  /// Index names a failed [`Self::after_commit`] left pending.
  ///
  /// The store records these names on its post-commit warning so a retry with
  /// an empty write list still reports the pending compensation list.
  fn pending_name_li(&self, _err: &Self::Error) -> Vec<Box<str>> {
    Vec::new()
  }

  /// Whether this hook performs no index maintenance and allows the store's
  /// installed lazy-expiry hook to clean dropped Search documents.
  fn is_noop(&self) -> bool {
    false
  }
}

/// Hook adapter carrying the post-write JSON documents of one edit.
pub(crate) struct JsonWriteHook<'a, H> {
  inner: &'a H,
  doc_li: &'a [Option<&'a JsonbDoc>],
}

impl<'a, H> JsonWriteHook<'a, H> {
  /// Wraps one hook with the documents produced by the same edit.
  pub(crate) fn new(inner: &'a H, doc_li: &'a [Option<&'a JsonbDoc>]) -> Self {
    Self { inner, doc_li }
  }
}

impl<B, H> TxnHook<B> for JsonWriteHook<'_, H>
where
  B: KvClient + 'static,
  H: TxnHook<B>,
{
  type Error = H::Error;

  async fn attach<'a>(
    &'a self,
    txn: &'a mut TiKvTxn<B>,
    key_li: &'a [&'a [u8]],
  ) -> CoreResult<Vec<Box<str>>, Self::Error> {
    self.inner.attach_json(txn, key_li, self.doc_li).await
  }

  async fn after_commit<'a>(&'a self, name_li: &'a [Box<str>]) -> CoreResult<(), Self::Error> {
    self.inner.after_commit(name_li).await
  }

  fn pending_name_li(&self, err: &Self::Error) -> Vec<Box<str>> {
    self.inner.pending_name_li(err)
  }

  fn is_noop(&self) -> bool {
    self.inner.is_noop()
  }
}

/// Hook of a command that maintains no secondary index.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoHook;

impl<B: KvClient + 'static> TxnHook<B> for NoHook {
  type Error = Error;

  async fn attach<'a>(
    &'a self,
    _txn: &'a mut TiKvTxn<B>,
    _key_li: &'a [&'a [u8]],
  ) -> CoreResult<Vec<Box<str>>, Error> {
    Ok(Vec::new())
  }

  async fn after_commit<'a>(&'a self, _name_li: &'a [Box<str>]) -> CoreResult<(), Error> {
    Ok(())
  }

  fn is_noop(&self) -> bool {
    true
  }
}
