use anydb_base::JsonbDoc;
use anydb_kv::TiKvTxn;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  Error, GcTask, JSON_ENC_CHUNKED, JSON_ENC_INLINE, JSON_INLINE_MAX_BYTES, JSON_TYPE_NAME,
  JsonBlobStore, JsonEdit, KeyValue, SubTag, TxnHook, ValkeyKeyspace, ValkeyMeta, ValkeyStore,
  ValkeyType, encode_meta, gc_queue_end, gc_queue_prefix, meta_key,
};

use super::fixture::{
  Fixture, block_on, chunk_value, fixture, meta_of, now_ms, org, phys, set_now, store,
};

fn doc(text: &str) -> JsonbDoc {
  JsonbDoc::from_json_str(text).unwrap()
}

fn put(store: &ValkeyStore<MockTiKvClient>, key: &[u8], value: &JsonbDoc) {
  block_on(store.json_edit::<(), Error, _>(key, |_| {
    Ok(JsonEdit {
      doc: Some(value.clone()),
      value: (),
    })
  }))
  .unwrap();
}

fn remove(store: &ValkeyStore<MockTiKvClient>, key: &[u8]) {
  block_on(store.json_edit::<(), Error, _>(key, |_| {
    Ok(JsonEdit {
      doc: None,
      value: (),
    })
  }))
  .unwrap();
}

fn fixture_row_li(cluster: &MockCluster, keyspace: &ValkeyKeyspace, version: u64) -> Vec<KeyValue> {
  let begin = keyspace.pack(&anydb_valkey_store::sub_key(
    org(),
    phys(),
    version,
    SubTag::Index,
    b"",
  ));
  let end = keyspace.pack(&anydb_valkey_store::version_end(org(), phys(), version));
  cluster
    .scan_range(&begin, &end, cluster.tso_one(), 512)
    .into_iter()
    .map(|(key, value)| (keyspace.strip(&key).unwrap().to_vec(), value))
    .collect()
}

fn gc_queued(cluster: &MockCluster, keyspace: &ValkeyKeyspace, version: u64) -> bool {
  // The queue key is time-ordered, so the task is found by scanning the
  // org/database queue and matching the version the value carries.
  let physical_prefix = keyspace.pack(&gc_queue_prefix(org(), phys()));
  let physical_end = keyspace.pack(&gc_queue_end(org(), phys()));
  cluster
    .scan_range(&physical_prefix, &physical_end, cluster.tso_one(), 512)
    .iter()
    .any(|(_, value)| GcTask::decode(value).is_ok_and(|task| task.version.get() == version))
}

#[test]
fn inline_document_stays_in_metadata() {
  let Fixture {
    store,
    cluster,
    keyspace,
  } = fixture();
  let value = doc(r#"{"a":[1,2,3]}"#);
  put(&store, b"k", &value);
  let loaded = block_on(store.json_load(b"k")).unwrap().unwrap();
  assert_eq!(loaded.as_bytes(), value.as_bytes());
  let meta = meta_of(&cluster, &keyspace, b"k").unwrap();
  assert_eq!(meta.kind, ValkeyType::Json);
  assert_eq!(meta.encoding_tag(), JSON_ENC_INLINE);
  assert_eq!(meta.ext_header, value.as_bytes());
  assert!(chunk_value(&cluster, &keyspace, meta.version, 0).is_none());
  assert_eq!(meta.kind.type_name(), JSON_TYPE_NAME);
}

#[test]
fn large_document_promotes_to_chunks() {
  let Fixture {
    store,
    cluster,
    keyspace,
  } = fixture();
  let text = format!(r#"{{"s":"{}"}}"#, "a".repeat(JSON_INLINE_MAX_BYTES + 4096));
  let value = doc(&text);
  put(&store, b"big", &value);
  let loaded = block_on(store.json_load(b"big")).unwrap().unwrap();
  assert_eq!(loaded.as_bytes(), value.as_bytes());
  let meta = meta_of(&cluster, &keyspace, b"big").unwrap();
  assert_eq!(meta.encoding_tag(), JSON_ENC_CHUNKED);
  assert_eq!(meta.ext_header.len(), 5);
  let total = value.as_bytes().len();
  assert_eq!(meta.exact_len, i64::try_from(total).unwrap());
  assert!(chunk_value(&cluster, &keyspace, meta.version, 0).is_none());
  let row_li = fixture_row_li(&cluster, &keyspace, meta.version);
  assert_eq!(row_li.len(), 1);
  let expected = value
    .as_ref()
    .get_key("s")
    .expect("top-level member")
    .to_doc();
  assert_eq!(row_li[0].1, expected.as_bytes());
}

#[test]
fn binary_safe_key_round_trips() {
  let store = store();
  let key: &[u8] = b"json\x00\xff";
  let value = doc(r#"{"k":"v"}"#);
  put(&store, key, &value);
  assert_eq!(
    block_on(store.json_load(key)).unwrap().unwrap().as_bytes(),
    value.as_bytes()
  );
  remove(&store, key);
  assert!(block_on(store.json_load(key)).unwrap().is_none());
}

#[test]
fn replacing_a_chunked_document_queues_the_old_version() {
  let Fixture {
    store,
    cluster,
    keyspace,
  } = fixture();
  let big = doc(&format!(
    r#"{{"s":"{}"}}"#,
    "b".repeat(JSON_INLINE_MAX_BYTES + 1)
  ));
  put(&store, b"k", &big);
  let first = meta_of(&cluster, &keyspace, b"k").unwrap().version;
  assert!(!gc_queued(&cluster, &keyspace, first));
  put(&store, b"k", &doc(r#"{"small":true}"#));
  assert!(gc_queued(&cluster, &keyspace, first));
  let second = meta_of(&cluster, &keyspace, b"k").unwrap().version;
  assert!(second > first);
  remove(&store, b"k");
  assert!(meta_of(&cluster, &keyspace, b"k").is_none());
  assert!(!gc_queued(&cluster, &keyspace, second));
  put(&store, b"k", &big);
  let third = meta_of(&cluster, &keyspace, b"k").unwrap().version;
  remove(&store, b"k");
  assert!(meta_of(&cluster, &keyspace, b"k").is_none());
  assert!(gc_queued(&cluster, &keyspace, third));
}

#[test]
fn ttl_is_preserved_and_expired_documents_disappear() {
  let Fixture {
    store,
    cluster,
    keyspace,
  } = fixture();
  let value = doc(r#"{"a":1}"#);
  let meta = ValkeyMeta {
    kind: ValkeyType::Json,
    version: 7,
    expire_at_ms: now_ms() + 1_000,
    encoding: JSON_ENC_INLINE,
    len_mode: 0,
    exact_len: i64::try_from(value.as_bytes().len()).unwrap(),
    ext_header: value.as_bytes().to_vec(),
  };
  let physical = keyspace.pack(&meta_key(org(), phys(), b"ttl"));
  let start_ts = cluster.tso_one();
  let commit_ts = cluster.tso_one();
  cluster.commit_write(
    vec![(physical, Some(encode_meta(&meta).unwrap()))],
    start_ts,
    commit_ts,
    0,
  );
  assert!(block_on(store.json_load(b"ttl")).unwrap().is_some());
  put(&store, b"ttl", &doc(r#"{"a":2}"#));
  assert_eq!(
    meta_of(&cluster, &keyspace, b"ttl").unwrap().expire_at_ms,
    now_ms() + 1_000
  );
  set_now(now_ms() + 2_000);
  assert!(block_on(store.json_load(b"ttl")).unwrap().is_none());
  // The read defers cleanup; the next background drain revalidates and drops it.
  block_on(store.drain_gc(8)).unwrap();
  assert!(meta_of(&cluster, &keyspace, b"ttl").is_none());
}

#[test]
fn edit_many_writes_every_key() {
  let store = store();
  let key_li = vec![b"a".to_vec(), b"b".to_vec()];
  block_on(store.json_edit_many::<(), Error, _>(&key_li, |doc_li| {
    let next_li = doc_li
      .iter()
      .map(|slot| match slot {
        Some(old) => Some(old.clone()),
        None => Some(doc(r#"{"n":0}"#)),
      })
      .collect();
    Ok((next_li, ()))
  }))
  .unwrap();
  assert_eq!(
    block_on(store.json_load(b"a"))
      .unwrap()
      .unwrap()
      .to_json_string(),
    r#"{"n":0}"#
  );
  assert_eq!(
    block_on(store.json_load(b"b"))
      .unwrap()
      .unwrap()
      .to_json_string(),
    r#"{"n":0}"#
  );
}

#[test]
fn wrong_type_keys_are_rejected() {
  let Fixture {
    store,
    cluster,
    keyspace,
  } = fixture();
  let meta = ValkeyMeta::new(ValkeyType::String, 3);
  let physical = keyspace.pack(&meta_key(org(), phys(), b"s"));
  let start_ts = cluster.tso_one();
  let commit_ts = cluster.tso_one();
  cluster.commit_write(
    vec![(physical, Some(encode_meta(&meta).unwrap()))],
    start_ts,
    commit_ts,
    0,
  );
  let err = block_on(store.json_load(b"s")).unwrap_err();
  assert!(matches!(err, Error::WrongType));
  let err = block_on(store.json_edit::<(), Error, _>(b"s", |_| {
    Ok(JsonEdit {
      doc: Some(doc(r#"{"a":1}"#)),
      value: (),
    })
  }))
  .unwrap_err();
  assert!(matches!(err, Error::WrongType));
}

#[test]
fn json_edit_hook_receives_the_validated_written_document() {
  use core::cell::Cell;

  struct DocViewHook {
    seen_n: Cell<usize>,
    fallback: Cell<bool>,
  }

  impl TxnHook<MockTiKvClient> for DocViewHook {
    type Error = Error;

    async fn attach<'a>(
      &'a self,
      _txn: &'a mut TiKvTxn<MockTiKvClient>,
      _key_li: &'a [&'a [u8]],
    ) -> Result<Vec<Box<str>>, Error> {
      self.fallback.set(true);
      Ok(Vec::new())
    }

    async fn attach_json<'a>(
      &'a self,
      _txn: &'a mut TiKvTxn<MockTiKvClient>,
      key_li: &'a [&'a [u8]],
      doc_li: &'a [Option<&'a JsonbDoc>],
    ) -> Result<Vec<Box<str>>, Error> {
      assert_eq!(key_li.len(), doc_li.len());
      for (key, slot) in key_li.iter().zip(doc_li) {
        assert!(!key.is_empty());
        let value = slot.expect("written document is handed over");
        assert_eq!(value.as_bytes().first(), Some(&1));
        self.seen_n.set(self.seen_n.get().saturating_add(1));
      }
      Ok(Vec::new())
    }

    async fn after_commit<'a>(&'a self, _name_li: &'a [Box<str>]) -> Result<(), Error> {
      Ok(())
    }
  }

  let store = store();
  put(&store, b"k", &doc(r#"{"a":1}"#));
  let hook = DocViewHook {
    seen_n: Cell::new(0),
    fallback: Cell::new(false),
  };
  block_on(
    store.json_edit_with_hook::<DocViewHook, (), Error, _>(b"k", &hook, |_| {
      Ok(JsonEdit {
        doc: Some(doc(r#"{"a":2}"#)),
        value: (),
      })
    }),
  )
  .unwrap();
  assert_eq!(hook.seen_n.get(), 1);
  assert!(!hook.fallback.get());

  let hook = DocViewHook {
    seen_n: Cell::new(0),
    fallback: Cell::new(false),
  };
  let key_li = vec![b"k".to_vec(), b"other".to_vec()];
  block_on(
    store.json_edit_many_with_hook::<DocViewHook, (), Error, _>(&key_li, &hook, |_| {
      Ok((vec![Some(doc(r#"{"a":3}"#)), Some(doc(r#"{"b":1}"#))], ()))
    }),
  )
  .unwrap();
  assert!(!hook.fallback.get());
  assert_eq!(hook.seen_n.get(), 2);
}

#[test]
fn json_edit_many_marks_unchanged_slots_empty_and_keeps_document_pointer() {
  use core::cell::{Cell, RefCell};

  struct SlotHook {
    seen_li: RefCell<Vec<(bool, bool)>>,
    fresh_ptr: Cell<usize>,
    fallback: Cell<bool>,
  }

  impl TxnHook<MockTiKvClient> for SlotHook {
    type Error = Error;

    async fn attach<'a>(
      &'a self,
      _txn: &'a mut TiKvTxn<MockTiKvClient>,
      _key_li: &'a [&'a [u8]],
    ) -> Result<Vec<Box<str>>, Error> {
      self.fallback.set(true);
      Ok(Vec::new())
    }

    async fn attach_json<'a>(
      &'a self,
      _txn: &'a mut TiKvTxn<MockTiKvClient>,
      key_li: &'a [&'a [u8]],
      doc_li: &'a [Option<&'a JsonbDoc>],
    ) -> Result<Vec<Box<str>>, Error> {
      assert_eq!(key_li.len(), doc_li.len());
      for (key, slot) in key_li.iter().zip(doc_li) {
        self
          .seen_li
          .borrow_mut()
          .push((*key == b"k", slot.is_some()));
        if *key == b"other" {
          let value = slot.expect("changed document must be handed over");
          assert_eq!(
            value.as_bytes().as_ptr() as usize,
            self.fresh_ptr.get(),
            "the hook must borrow the written document instead of copying it"
          );
        }
      }
      Ok(Vec::new())
    }

    async fn after_commit<'a>(&'a self, _name_li: &'a [Box<str>]) -> Result<(), Error> {
      Ok(())
    }
  }

  let store = store();
  put(&store, b"k", &doc(r#"{"a":1}"#));
  let hook = SlotHook {
    seen_li: RefCell::new(Vec::new()),
    fresh_ptr: Cell::new(0),
    fallback: Cell::new(false),
  };
  let key_li = vec![b"k".to_vec(), b"other".to_vec()];
  block_on(
    store.json_edit_many_with_hook::<SlotHook, (), Error, _>(&key_li, &hook, |doc_li| {
      let old = doc_li
        .first()
        .and_then(Option::as_ref)
        .expect("seeded document");
      let fresh_text = format!(r#"{{"b":"{}"}}"#, "x".repeat(128));
      let fresh = doc(&fresh_text);
      hook.fresh_ptr.set(fresh.as_bytes().as_ptr() as usize);
      Ok((vec![Some(old.clone()), Some(fresh)], ()))
    }),
  )
  .unwrap();
  assert!(!hook.fallback.get());
  let seen_li = hook.seen_li.borrow();
  assert_eq!(seen_li.as_slice(), [(true, false), (false, true)]);
}
