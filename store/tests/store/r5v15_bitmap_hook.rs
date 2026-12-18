//! Transaction hook semantics of streamed `BITOP`.

use core::cell::{Cell, RefCell};

use anydb_kv::{KvError, TiKvTxn};
use anydb_kv_mock::MockTiKvClient;
use anydb_valkey_store::{
  BitOp, Error, STRING_CHUNK_BYTES, SetCfg, SubTag, TxnHook, ValkeyStore, decode_meta, meta_key,
  parse_version_key, version_end, version_start,
};

use super::{
  fixture::{block_on, db, org, phys},
  probe_support::{ProbeClient, ProbeFixture, drain_all, probe_fixture, raw_meta, version_key_li},
};

/// Hook that reconstructs the full staged bitmap through the transaction and
/// records the pre-commit view of an independent reader.
struct BitOpHook {
  dst: Vec<u8>,
  observer: ValkeyStore<MockTiKvClient>,
  fail_attach: bool,
  attach_cnt: Cell<usize>,
  done_cnt: Cell<usize>,
  seen_meta: Cell<bool>,
  seen_version: Cell<u64>,
  seen_end: Cell<usize>,
  seen_value: RefCell<Option<Vec<u8>>>,
  precommit_value: RefCell<Option<Option<Vec<u8>>>>,
}

impl BitOpHook {
  /// Builds one hook bound to `dst` and an observer on the same cluster.
  fn new(dst: &[u8], f: &ProbeFixture, fail_attach: bool) -> Self {
    let client = MockTiKvClient::new(f.cluster.clone(), f.keyspace.codec().clone());
    let observer = ValkeyStore::new(client, f.keyspace.clone(), org(), db()).unwrap();
    Self {
      dst: dst.to_vec(),
      observer,
      fail_attach,
      attach_cnt: Cell::new(0),
      done_cnt: Cell::new(0),
      seen_meta: Cell::new(false),
      seen_version: Cell::new(0),
      seen_end: Cell::new(0),
      seen_value: RefCell::new(None),
      precommit_value: RefCell::new(None),
    }
  }
}

impl TxnHook<ProbeClient> for BitOpHook {
  type Error = Error;

  async fn attach<'a>(
    &'a self,
    txn: &'a mut TiKvTxn<ProbeClient>,
    key_li: &'a [&'a [u8]],
  ) -> Result<Vec<Box<str>>, Error> {
    self.attach_cnt.set(self.attach_cnt.get() + key_li.len());
    if self.fail_attach {
      return Err(Error::BadOption);
    }
    let meta_logical = meta_key(org(), phys(), &self.dst);
    if let Some(raw) = txn.get(&meta_logical).await? {
      let meta = decode_meta(&raw)?;
      self.seen_meta.set(true);
      self.seen_version.set(meta.version);
      let start = version_start(org(), phys(), meta.version);
      let end = version_end(org(), phys(), meta.version);
      let pair_li = txn.scan(&start, &end, 1_000).await?;
      let len = usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?;
      let mut value = vec![0_u8; len];
      let mut row_end = 0_usize;
      for (key, raw) in pair_li {
        let parsed = parse_version_key(&key).ok_or(Error::CorruptChunk)?;
        if parsed.version != meta.version || parsed.sub_tag != SubTag::Data {
          return Err(Error::CorruptChunk);
        }
        let raw_idx: [u8; 4] = parsed.payload.try_into().map_err(|_| Error::CorruptChunk)?;
        let idx = usize::try_from(u32::from_be_bytes(raw_idx)).map_err(|_| Error::TooLarge)?;
        let offset = idx.checked_mul(STRING_CHUNK_BYTES).ok_or(Error::TooLarge)?;
        let slot_end = offset.checked_add(raw.len()).ok_or(Error::TooLarge)?;
        let slot = value.get_mut(offset..slot_end).ok_or(Error::CorruptChunk)?;
        slot.copy_from_slice(&raw);
        row_end = row_end.max(slot_end);
      }
      self.seen_end.set(row_end);
      *self.seen_value.borrow_mut() = Some(value);
    }
    *self.precommit_value.borrow_mut() = Some(self.observer.get(&self.dst).await?);
    Ok(vec![Box::from("bitmap")])
  }

  async fn after_commit<'a>(&'a self, name_li: &'a [Box<str>]) -> Result<(), Error> {
    self.done_cnt.set(self.done_cnt.get() + name_li.len());
    Ok(())
  }
}

/// Custom hook error whose `Into<Error>` conversion loses its variant.
#[derive(Debug)]
enum HookFail {
  /// Store-level failure mapped through `From<Error>`.
  Store(Error),
  /// Hook-specific failure that must survive the commit path.
  Custom,
}

impl From<Error> for HookFail {
  fn from(err: Error) -> Self {
    Self::Store(err)
  }
}

impl From<HookFail> for Error {
  fn from(err: HookFail) -> Self {
    match err {
      HookFail::Store(err) => err,
      HookFail::Custom => Error::Index(Box::from("custom hook failure")),
    }
  }
}

/// Command error keeping the hook failure as a distinct variant.
#[derive(Debug)]
enum CallFail {
  /// Store-level failure.
  Store(Error),
  /// Hook failure returned by the command.
  Hook(HookFail),
}

impl From<Error> for CallFail {
  fn from(err: Error) -> Self {
    Self::Store(err)
  }
}

impl From<HookFail> for CallFail {
  fn from(err: HookFail) -> Self {
    Self::Hook(err)
  }
}

/// Hook that rejects every transaction with its own error variant.
struct CustomFailHook;

impl TxnHook<ProbeClient> for CustomFailHook {
  type Error = HookFail;

  async fn attach<'a>(
    &'a self,
    _txn: &'a mut TiKvTxn<ProbeClient>,
    _key_li: &'a [&'a [u8]],
  ) -> Result<Vec<Box<str>>, HookFail> {
    Err(HookFail::Custom)
  }

  async fn after_commit<'a>(&'a self, _name_li: &'a [Box<str>]) -> Result<(), HookFail> {
    Ok(())
  }
}

/// Builds a sparse bitmap whose selected chunks hold `fill`.
fn bitmap_value(total_len: usize, chunk_fill_li: &[(usize, u8)]) -> Vec<u8> {
  let mut value = vec![0_u8; total_len];
  for &(chunk_idx, fill) in chunk_fill_li {
    let start = chunk_idx * STRING_CHUNK_BYTES;
    if start >= total_len {
      continue;
    }
    let end = (start + STRING_CHUNK_BYTES).min(total_len);
    value[start..end].fill(fill);
  }
  value
}

#[test]
fn streamed_bitop_hook_sees_full_value_before_publication() {
  let f = probe_fixture();
  let old_len = 2 * STRING_CHUNK_BYTES + 3;
  let old = vec![0x33_u8; old_len];
  block_on(f.store.set(b"dst", &old, SetCfg::default())).unwrap();
  let old_version = decode_meta(&raw_meta(&f, b"dst").unwrap()).unwrap().version;
  let total_len = 5 * STRING_CHUNK_BYTES + 29;
  let source = bitmap_value(total_len, &[(0, 0x0F), (2, 0xF0), (4, 0x5A)]);
  block_on(f.store.set(b"a", &source, SetCfg::default())).unwrap();
  let hook = BitOpHook::new(b"dst", &f, false);
  let res: Result<u64, Error> =
    block_on(
      f.store
        .bit_op_with_hook(BitOp::Or, b"dst", &[b"a".to_vec()], &hook),
    );
  assert_eq!(res.unwrap() as usize, total_len);
  assert!(hook.seen_meta.get(), "hook did not observe staged metadata");
  assert_eq!(
    hook.seen_value.borrow().as_ref(),
    Some(&source),
    "hook did not reconstruct the complete new bitmap"
  );
  assert_eq!(
    hook.seen_end.get(),
    total_len,
    "staged rows did not cover exact_len"
  );
  assert_eq!(
    hook.precommit_value.borrow().as_ref(),
    Some(&Some(old.clone())),
    "an independent reader saw the unpublished version"
  );
  assert_eq!(hook.attach_cnt.get(), 1);
  assert_eq!(hook.done_cnt.get(), 1);
  let next = decode_meta(&raw_meta(&f, b"dst").unwrap()).unwrap();
  assert_ne!(next.version, old_version);
  assert_eq!(next.version, hook.seen_version.get());
  assert_eq!(block_on(f.store.get(b"dst")).unwrap(), Some(source));
}

#[test]
fn streamed_bitop_hook_failure_reclaims_unpublished_version() {
  let f = probe_fixture();
  let total_len = 4 * STRING_CHUNK_BYTES + 11;
  let source = bitmap_value(total_len, &[(0, 0x11), (1, 0x22), (4, 0x44)]);
  block_on(f.store.set(b"a", &source, SetCfg::default())).unwrap();
  let before_row_li = version_key_li(&f);
  let hook = BitOpHook::new(b"dst", &f, true);
  let res: Result<u64, Error> =
    block_on(
      f.store
        .bit_op_with_hook(BitOp::Or, b"dst", &[b"a".to_vec()], &hook),
    );
  assert!(matches!(res, Err(Error::BadOption)));
  assert_eq!(hook.attach_cnt.get(), 1);
  assert_eq!(hook.done_cnt.get(), 0);
  assert!(raw_meta(&f, b"dst").is_none());
  assert!(block_on(f.store.get(b"dst")).unwrap().is_none());
  assert!(drain_all(&f.store).task_cnt >= 1);
  assert_eq!(version_key_li(&f), before_row_li);
}

#[test]
fn streamed_bitop_commit_failure_reclaims_unpublished_version() {
  let f = probe_fixture();
  let old_len = STRING_CHUNK_BYTES + 7;
  let old = vec![0x7E_u8; old_len];
  block_on(f.store.set(b"dst", &old, SetCfg::default())).unwrap();
  let meta_before = raw_meta(&f, b"dst");
  let total_len = 4 * STRING_CHUNK_BYTES + 11;
  let source = bitmap_value(total_len, &[(0, 0x11), (2, 0x33), (4, 0x55)]);
  block_on(f.store.set(b"a", &source, SetCfg::default())).unwrap();
  let before_row_li = version_key_li(&f);
  let hook = BitOpHook::new(b"dst", &f, false);
  f.cluster.inject_prewrite_error(KvError::Conflict);
  let res: Result<u64, Error> =
    block_on(
      f.store
        .bit_op_with_hook(BitOp::Or, b"dst", &[b"a".to_vec()], &hook),
    );
  assert!(matches!(res, Err(Error::Kv(KvError::Conflict))));
  assert_eq!(hook.attach_cnt.get(), 1);
  assert_eq!(hook.done_cnt.get(), 0);
  assert!(hook.seen_meta.get());
  assert_eq!(raw_meta(&f, b"dst"), meta_before);
  assert_eq!(block_on(f.store.get(b"dst")).unwrap(), Some(old));
  assert!(drain_all(&f.store).task_cnt >= 1);
  assert_eq!(version_key_li(&f), before_row_li);
}

#[test]
fn streamed_bitop_hook_preserves_custom_error_variant() {
  let f = probe_fixture();
  let total_len = 2 * STRING_CHUNK_BYTES + 11;
  let source = bitmap_value(total_len, &[(0, 0x11), (2, 0x33)]);
  block_on(f.store.set(b"a", &source, SetCfg::default())).unwrap();
  let before_row_li = version_key_li(&f);
  let res: Result<u64, CallFail> =
    block_on(
      f.store
        .bit_op_with_hook(BitOp::Or, b"dst", &[b"a".to_vec()], &CustomFailHook),
    );
  match res {
    Err(CallFail::Hook(HookFail::Custom)) => {}
    Err(CallFail::Store(err)) => panic!("store error replaced custom hook error: {err:?}"),
    Err(CallFail::Hook(HookFail::Store(err))) => {
      panic!("store hook error replaced custom hook error: {err:?}")
    }
    Ok(_) => panic!("custom hook failure was not returned"),
  }
  assert!(raw_meta(&f, b"dst").is_none());
  assert!(block_on(f.store.get(b"dst")).unwrap().is_none());
  assert!(drain_all(&f.store).task_cnt >= 1);
  assert_eq!(version_key_li(&f), before_row_li);
}
