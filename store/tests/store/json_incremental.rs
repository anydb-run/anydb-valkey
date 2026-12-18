//! Large JSON incremental member layout, partial reads, concurrent edits and GC.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::rc::Rc;

use anydb_base::JsonbDoc;
use anydb_kv::{
  GetReq, KvClient, KvError, KvResult, ScanReq,
  rpc::{KvTxnRpc, PrewriteReq, PrewriteResp},
};
use anydb_kv_mock::{MockCluster, MockTiKvClient, PairLi, ValueLi};
use anydb_valkey_store::{
  Error, GcTask, JsonBlobStore, JsonEdit, SubTag, ValkeyKeyspace, ValkeyStore, gc_queue_end,
  gc_queue_prefix, sub_key, version_end,
};
use hio::spawn_local;

use super::fixture::{
  Fixture, block_on, db, fixture, install_noop_expire_hook, meta_of, now_ms, org, phys, set_now,
};
use crate::support::{KvClientHook, ProxyKvClient};

#[derive(Default)]
struct Metrics {
  prewrite_value_byte: Cell<u64>,
  prewrite_entry_cnt: Cell<u64>,
  get_value_byte: Cell<u64>,
  scan_value_byte: Cell<u64>,
  get_call_cnt: Cell<u64>,
  scan_call_cnt: Cell<u64>,
  pause_next_prewrite: Cell<bool>,
  paused: Cell<bool>,
  released: Cell<bool>,
  waker: RefCell<Option<Waker>>,
}

impl Metrics {
  fn reset(&self) {
    self.prewrite_value_byte.set(0);
    self.prewrite_entry_cnt.set(0);
    self.get_value_byte.set(0);
    self.scan_value_byte.set(0);
    self.get_call_cnt.set(0);
    self.scan_call_cnt.set(0);
  }

  fn read_value_byte(&self) -> u64 {
    self
      .get_value_byte
      .get()
      .saturating_add(self.scan_value_byte.get())
  }

  fn written_value_byte(&self) -> u64 {
    self.prewrite_value_byte.get()
  }
}

#[derive(Clone, Default)]
struct CountingHook {
  metrics: Rc<Metrics>,
}

type CountingClient = ProxyKvClient<CountingHook>;

impl KvClientHook for CountingHook {
  async fn on_prewrite(&self, inner: &MockTiKvClient, req: PrewriteReq) -> KvResult<PrewriteResp> {
    if self.metrics.pause_next_prewrite.replace(false) {
      self.metrics.paused.set(true);
      if let Some(waker) = self.metrics.waker.borrow_mut().take() {
        waker.wake();
      }
      WaitFlag {
        metrics: Rc::clone(&self.metrics),
        check_paused: false,
      }
      .await;
    }
    let mut value_byte = 0_u64;
    for entry in req.mutation_li.iter() {
      self
        .metrics
        .prewrite_entry_cnt
        .set(self.metrics.prewrite_entry_cnt.get() + 1);
      value_byte = value_byte.saturating_add(entry.value.len() as u64);
    }
    self.metrics.prewrite_value_byte.set(
      self
        .metrics
        .prewrite_value_byte
        .get()
        .saturating_add(value_byte),
    );
    inner.prewrite(req).await
  }

  async fn on_get(&self, inner: &MockTiKvClient, req: GetReq) -> KvResult<ValueLi> {
    let value_li = inner.get(req).await?;
    let byte: usize = value_li
      .iter()
      .filter_map(Option::as_ref)
      .map(Vec::len)
      .sum();
    self.metrics.get_value_byte.set(
      self
        .metrics
        .get_value_byte
        .get()
        .saturating_add(byte as u64),
    );
    self
      .metrics
      .get_call_cnt
      .set(self.metrics.get_call_cnt.get() + 1);
    Ok(value_li)
  }

  async fn on_scan(&self, inner: &MockTiKvClient, req: ScanReq) -> KvResult<PairLi> {
    let pair_li = inner.scan(req).await?;
    let byte: usize = pair_li.iter().map(|(_, value)| value.len()).sum();
    self.metrics.scan_value_byte.set(
      self
        .metrics
        .scan_value_byte
        .get()
        .saturating_add(byte as u64),
    );
    self
      .metrics
      .scan_call_cnt
      .set(self.metrics.scan_call_cnt.get() + 1);
    Ok(pair_li)
  }
}

impl CountingClient {
  fn new_counting(inner: MockTiKvClient) -> Self {
    ProxyKvClient::new(inner, CountingHook::default())
  }

  fn pause_next_prewrite(&self) {
    self.metrics.pause_next_prewrite.set(true);
    self.metrics.paused.set(false);
    self.metrics.released.set(false);
  }

  async fn wait_until_paused(&self) {
    WaitFlag {
      metrics: Rc::clone(&self.metrics),
      check_paused: true,
    }
    .await;
  }

  fn release_prewrite(&self) {
    self.metrics.released.set(true);
    if let Some(waker) = self.metrics.waker.borrow_mut().take() {
      waker.wake();
    }
  }
}

struct WaitFlag {
  metrics: Rc<Metrics>,
  check_paused: bool,
}

impl Future for WaitFlag {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    let ready = if self.check_paused {
      self.metrics.paused.get()
    } else {
      self.metrics.released.get()
    };
    if ready {
      Poll::Ready(())
    } else {
      self.metrics.waker.borrow_mut().replace(cx.waker().clone());
      Poll::Pending
    }
  }
}

fn counting_fixture() -> (
  ValkeyStore<CountingClient>,
  CountingClient,
  MockCluster,
  ValkeyKeyspace,
) {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let inner = MockTiKvClient::new(cluster.clone(), codec);
  let client = CountingClient::new_counting(inner);
  let store = ValkeyStore::new(client.clone(), keyspace.clone(), org(), db())
    .unwrap()
    .with_clock(now_ms);
  install_noop_expire_hook(&store);
  (store, client, cluster, keyspace)
}

fn json_text(value: &str) -> String {
  let mut out = String::with_capacity(value.len() + 2);
  out.push('"');
  for ch in value.chars() {
    match ch {
      '"' => out.push_str("\\\""),
      '\\' => out.push_str("\\\\"),
      '\u{8}' => out.push_str("\\b"),
      '\u{c}' => out.push_str("\\f"),
      '\n' => out.push_str("\\n"),
      '\r' => out.push_str("\\r"),
      '\t' => out.push_str("\\t"),
      ch if u32::from(ch) < 0x20 => {
        out.push_str(&format!("\\u{:04x}", u32::from(ch)));
      }
      ch => out.push(ch),
    }
  }
  out.push('"');
  out
}

fn obj_doc(field_li: &[(String, String)]) -> JsonbDoc {
  let mut text = String::from("{");
  for (idx, (key, raw)) in field_li.iter().enumerate() {
    if idx != 0 {
      text.push(',');
    }
    text.push_str(&json_text(key));
    text.push(':');
    text.push_str(raw);
  }
  text.push('}');
  JsonbDoc::from_json_str(&text).unwrap()
}

fn hot_json(counter: i64, label: &str) -> String {
  format!(
    r#"{{"counter":{counter},"label":{},"list":[10,20,30]}}"#,
    json_text(label)
  )
}

fn large_fields(f3_body: &str, hot: &str, items: &str) -> Vec<(String, String)> {
  let body = "a".repeat(40_000);
  let mut field_li = Vec::with_capacity(10);
  for idx in 0..8 {
    let value = if idx == 3 { f3_body } else { body.as_str() };
    field_li.push((format!("f{idx}"), json_text(value)));
  }
  field_li.push(("hot".to_owned(), hot.to_owned()));
  field_li.push(("items".to_owned(), items.to_owned()));
  field_li
}

fn put(store: &ValkeyStore<CountingClient>, key: &[u8], doc: &JsonbDoc) {
  block_on(store.json_edit::<(), Error, _>(key, |_| {
    Ok(JsonEdit {
      doc: Some(doc.clone()),
      value: (),
    })
  }))
  .unwrap();
}

fn edit(store: &ValkeyStore<CountingClient>, key: &[u8], doc: &JsonbDoc) {
  block_on(store.json_edit::<(), Error, _>(key, |_| {
    Ok(JsonEdit {
      doc: Some(doc.clone()),
      value: (),
    })
  }))
  .unwrap();
}

fn row_cnt(cluster: &MockCluster, keyspace: &ValkeyKeyspace, version: u64) -> usize {
  let begin = keyspace.pack(&sub_key(org(), phys(), version, SubTag::Index, b""));
  let end = keyspace.pack(&version_end(org(), phys(), version));
  cluster
    .scan_range(&begin, &end, cluster.tso_one(), 10_000)
    .len()
}

fn gc_queued(cluster: &MockCluster, keyspace: &ValkeyKeyspace, version: u64) -> bool {
  let begin = keyspace.pack(&gc_queue_prefix(org(), phys()));
  let end = keyspace.pack(&gc_queue_end(org(), phys()));
  cluster
    .scan_range(&begin, &end, cluster.tso_one(), 512)
    .iter()
    .any(|(_, value)| GcTask::decode(value).is_ok_and(|task| task.version.get() == version))
}

#[test]
fn large_object_partial_read_and_update_scale_with_member_locality() {
  let (store, client, cluster, keyspace) = counting_fixture();
  let metrics = &client.metrics;
  let large = "a".repeat(40_000);
  let hot = hot_json(1, "中文\u{0}值");
  let old = obj_doc(&large_fields(&large, &hot, "[1,2,3,4,5]"));
  assert!(old.as_bytes().len() > 256 * 1024);
  put(&store, b"doc", &old);
  let version = meta_of(&cluster, &keyspace, b"doc").unwrap().version;
  let base_row_cnt = row_cnt(&cluster, &keyspace, version);
  assert!(base_row_cnt >= 10);

  metrics.reset();
  let full = block_on(store.json_load(b"doc")).unwrap().unwrap();
  assert_eq!(full.as_bytes(), old.as_bytes());
  let full_read = metrics.read_value_byte();
  assert!(
    full_read > 256 * 1024,
    "full read must load the complete document: {full_read}"
  );
  assert!(metrics.scan_call_cnt.get() > 0);

  metrics.reset();
  let top = block_on(store.json_load_top_li(b"doc", &["hot", "missing"]))
    .unwrap()
    .unwrap();
  let partial_read = metrics.read_value_byte();
  assert!(
    partial_read < 16 * 1024,
    "partial read must stay local to the requested member: {partial_read}"
  );
  assert_eq!(metrics.scan_call_cnt.get(), 0);
  let root = top.as_ref();
  assert_eq!(root.object_len(), Some(1));
  let hot_val = root.get_key("hot").unwrap().as_container().unwrap();
  assert_eq!(hot_val.get_key("counter").unwrap().as_i64(), Some(1));
  assert_eq!(
    hot_val.get_key("label").unwrap().as_str(),
    Some("中文\u{0}值")
  );
  let list = hot_val.get_key("list").unwrap().as_container().unwrap();
  assert_eq!(list.get_index_usize(1).unwrap().as_i64(), Some(20));

  metrics.reset();
  let items = block_on(store.json_load_top_li(b"doc", &["items"]))
    .unwrap()
    .unwrap();
  assert!(metrics.read_value_byte() < 4 * 1024);
  let array = items
    .as_ref()
    .get_key("items")
    .unwrap()
    .as_container()
    .unwrap();
  assert_eq!(array.get_index_usize(4).unwrap().as_i64(), Some(5));

  let next_hot = obj_doc(&large_fields(
    &large,
    &hot_json(2, "中文\u{0}值"),
    "[1,2,3,4,5]",
  ));
  metrics.reset();
  edit(&store, b"doc", &next_hot);
  let written = metrics.written_value_byte();
  assert!(
    written < 8 * 1024,
    "nested edit must rewrite only the dirty member row: {written}"
  );
  assert!(
    metrics.prewrite_entry_cnt.get() <= 3,
    "only meta and the dirty member row may be written: {}",
    metrics.prewrite_entry_cnt.get()
  );
  let meta = meta_of(&cluster, &keyspace, b"doc").unwrap();
  assert_eq!(meta.version, version);
  assert!(!gc_queued(&cluster, &keyspace, version));
  assert_eq!(row_cnt(&cluster, &keyspace, version), base_row_cnt);
  let loaded = block_on(store.json_load(b"doc")).unwrap().unwrap();
  assert_eq!(loaded.as_bytes(), next_hot.as_bytes());
  assert_eq!(
    loaded
      .as_ref()
      .get_key("hot")
      .unwrap()
      .as_container()
      .unwrap()
      .get_key("counter")
      .unwrap()
      .as_i64(),
    Some(2)
  );

  let next_items = obj_doc(&large_fields(
    &large,
    &hot_json(2, "中文\u{0}值"),
    "[1,2,99,4,5]",
  ));
  metrics.reset();
  edit(&store, b"doc", &next_items);
  let written = metrics.written_value_byte();
  assert!(
    written < 4 * 1024,
    "array index edit must rewrite only the dirty member row: {written}"
  );
  assert!(metrics.prewrite_entry_cnt.get() <= 3);
  let loaded = block_on(store.json_load(b"doc")).unwrap().unwrap();
  assert_eq!(loaded.as_bytes(), next_items.as_bytes());
  assert_eq!(
    loaded
      .as_ref()
      .get_key("items")
      .unwrap()
      .as_container()
      .unwrap()
      .get_index_usize(2)
      .unwrap()
      .as_i64(),
    Some(99)
  );

  let grown = "b".repeat(50_000);
  let next_large = obj_doc(&large_fields(
    &grown,
    &hot_json(2, "中文\u{0}值"),
    "[1,2,99,4,5]",
  ));
  metrics.reset();
  edit(&store, b"doc", &next_large);
  let written = metrics.written_value_byte();
  assert!(
    written < 60 * 1024,
    "growth must rewrite only the changed large member: {written}"
  );
  assert!(
    metrics.prewrite_entry_cnt.get() <= 6,
    "only meta, the dirty member row and bounded accounting shards may be written: {}",
    metrics.prewrite_entry_cnt.get()
  );
  assert_eq!(
    meta_of(&cluster, &keyspace, b"doc").unwrap().version,
    version
  );
  let loaded = block_on(store.json_load(b"doc")).unwrap().unwrap();
  assert_eq!(loaded.as_bytes(), next_large.as_bytes());
  assert_eq!(
    loaded
      .as_ref()
      .get_key("f3")
      .unwrap()
      .as_str()
      .map(str::len),
    Some(50_000)
  );
}

#[test]
fn partial_read_handles_binary_safe_keys_and_inline_documents() {
  let (store, client, cluster, keyspace) = counting_fixture();
  let metrics = &client.metrics;
  let large = "a".repeat(40_000);
  let mut field_li = large_fields(&large, &hot_json(7, "值"), "[1]");
  field_li.push(("键\u{0}\u{1f}".to_owned(), json_text(&"中".repeat(20_000))));
  let doc = obj_doc(&field_li);
  assert!(doc.as_bytes().len() > 256 * 1024);
  put(&store, b"json\x00\xff", &doc);

  metrics.reset();
  let top = block_on(store.json_load_top_li(b"json\x00\xff", &["键\u{0}\u{1f}"]))
    .unwrap()
    .unwrap();
  assert!(metrics.read_value_byte() < 64 * 1024);
  let value = top
    .as_ref()
    .get_key("键\u{0}\u{1f}")
    .unwrap()
    .as_str()
    .unwrap();
  assert_eq!(value.chars().count(), 20_000);
  assert!(value.chars().all(|ch| ch == '中'));

  let inline = obj_doc(&[("a".into(), "1".into()), ("b".into(), json_text("x"))]);
  put(&store, b"inline", &inline);
  let top = block_on(store.json_load_top_li(b"inline", &["missing"]))
    .unwrap()
    .unwrap();
  assert_eq!(top.as_bytes(), inline.as_bytes());

  let meta = meta_of(&cluster, &keyspace, b"inline").unwrap();
  assert_eq!(
    meta.exact_len,
    i64::try_from(inline.as_bytes().len()).unwrap()
  );
  assert!(
    block_on(store.json_load_top_li(b"absent", &["a"]))
      .unwrap()
      .is_none()
  );
}

#[test]
fn concurrent_edits_conflict_instead_of_losing_an_update() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client_a = CountingClient::new_counting(MockTiKvClient::new(cluster.clone(), codec.clone()));
  let store_a = ValkeyStore::new(client_a.clone(), keyspace.clone(), org(), db())
    .unwrap()
    .with_clock(now_ms);
  install_noop_expire_hook(&store_a);
  let store_b = ValkeyStore::new(
    MockTiKvClient::new(cluster.clone(), codec),
    keyspace,
    org(),
    db(),
  )
  .unwrap()
  .with_clock(now_ms);
  install_noop_expire_hook(&store_b);

  let large = "a".repeat(40_000);
  let old = obj_doc(&large_fields(&large, &hot_json(1, "x"), "[1,2,3]"));
  block_on(store_b.json_edit::<(), Error, _>(b"race", |_| {
    Ok(JsonEdit {
      doc: Some(old.clone()),
      value: (),
    })
  }))
  .unwrap();
  let next_a = obj_doc(&large_fields(&large, &hot_json(2, "x"), "[1,2,3]"));
  let next_b = obj_doc(&large_fields(&large, &hot_json(3, "x"), "[1,2,3]"));

  block_on(async {
    client_a.pause_next_prewrite();
    let fut_a = spawn_local(async move {
      store_a
        .json_edit::<(), Error, _>(b"race", move |_| {
          Ok(JsonEdit {
            doc: Some(next_a),
            value: (),
          })
        })
        .await
    });
    client_a.wait_until_paused().await;
    store_b
      .json_edit::<(), Error, _>(b"race", move |_| {
        Ok(JsonEdit {
          doc: Some(next_b),
          value: (),
        })
      })
      .await
      .unwrap();
    client_a.release_prewrite();
    let err = fut_a.await.unwrap().unwrap_err();
    assert!(matches!(err, Error::Kv(KvError::Conflict)));
  });

  let loaded = block_on(store_b.json_load(b"race")).unwrap().unwrap();
  assert_eq!(
    loaded
      .as_ref()
      .get_key("hot")
      .unwrap()
      .as_container()
      .unwrap()
      .get_key("counter")
      .unwrap()
      .as_i64(),
    Some(3)
  );
}

#[test]
fn delete_expiry_and_gc_reclaim_every_member_row() {
  let Fixture {
    store,
    cluster,
    keyspace,
  } = fixture();
  let large = "a".repeat(40_000);
  let old = obj_doc(&large_fields(&large, &hot_json(1, "x"), "[1,2,3]"));
  block_on(store.json_edit::<(), Error, _>(b"gc", |_| {
    Ok(JsonEdit {
      doc: Some(old.clone()),
      value: (),
    })
  }))
  .unwrap();
  let version = meta_of(&cluster, &keyspace, b"gc").unwrap().version;
  let base_rows = row_cnt(&cluster, &keyspace, version);
  assert!(base_rows >= 10);

  let next = obj_doc(&large_fields(&large, &hot_json(2, "x"), "[1,2,3]"));
  block_on(store.json_edit::<(), Error, _>(b"gc", |_| {
    Ok(JsonEdit {
      doc: Some(next.clone()),
      value: (),
    })
  }))
  .unwrap();
  assert_eq!(
    meta_of(&cluster, &keyspace, b"gc").unwrap().version,
    version
  );
  assert!(!gc_queued(&cluster, &keyspace, version));
  assert_eq!(row_cnt(&cluster, &keyspace, version), base_rows);

  block_on(store.json_edit::<(), Error, _>(b"gc", |_| {
    Ok(JsonEdit {
      doc: None,
      value: (),
    })
  }))
  .unwrap();
  assert!(meta_of(&cluster, &keyspace, b"gc").is_none());
  assert!(gc_queued(&cluster, &keyspace, version));
  block_on(store.drain_gc(16)).unwrap();
  assert_eq!(row_cnt(&cluster, &keyspace, version), 0);

  let base_now = now_ms();
  block_on(store.set_json_raw(b"exp", old.as_bytes(), base_now + 1_000)).unwrap();
  let expire_version = meta_of(&cluster, &keyspace, b"exp").unwrap().version;
  assert!(
    block_on(store.json_load_top_li(b"exp", &["hot"]))
      .unwrap()
      .is_some()
  );
  set_now(base_now + 2_000);
  assert!(block_on(store.json_load(b"exp")).unwrap().is_none());
  assert!(
    block_on(store.json_load_top_li(b"exp", &["hot"]))
      .unwrap()
      .is_none()
  );
  block_on(store.drain_gc(16)).unwrap();
  assert!(meta_of(&cluster, &keyspace, b"exp").is_none());
  assert_eq!(row_cnt(&cluster, &keyspace, expire_version), 0);
  set_now(base_now);
}

#[test]
fn large_array_falls_back_to_blob_layout_and_replaces_atomically() {
  let Fixture {
    store,
    cluster,
    keyspace,
  } = fixture();
  let item = "x".repeat(40_000);
  let old_text = format!("[\"{item}\",\"{item}\"]");
  let old = JsonbDoc::from_json_str(&old_text).unwrap();
  assert!(old.as_bytes().len() > 64 * 1024);
  block_on(store.json_edit::<(), Error, _>(b"arr", |_| {
    Ok(JsonEdit {
      doc: Some(old.clone()),
      value: (),
    })
  }))
  .unwrap();
  let first = meta_of(&cluster, &keyspace, b"arr").unwrap();
  assert_eq!(row_cnt(&cluster, &keyspace, first.version), 2);
  let loaded = block_on(store.json_load(b"arr")).unwrap().unwrap();
  assert_eq!(loaded.as_bytes(), old.as_bytes());
  let top = block_on(store.json_load_top_li(b"arr", &["items"]))
    .unwrap()
    .unwrap();
  assert_eq!(top.as_bytes(), old.as_bytes());

  let new_text = format!("[\"{item}\",\"{}\"]", "y".repeat(70_000));
  let new = JsonbDoc::from_json_str(&new_text).unwrap();
  block_on(store.json_edit::<(), Error, _>(b"arr", |_| {
    Ok(JsonEdit {
      doc: Some(new.clone()),
      value: (),
    })
  }))
  .unwrap();
  let second = meta_of(&cluster, &keyspace, b"arr").unwrap();
  assert!(second.version > first.version);
  assert!(gc_queued(&cluster, &keyspace, first.version));
  assert_eq!(
    block_on(store.json_load(b"arr"))
      .unwrap()
      .unwrap()
      .as_bytes(),
    new.as_bytes()
  );
  block_on(store.drain_gc(16)).unwrap();
  assert_eq!(row_cnt(&cluster, &keyspace, first.version), 0);
  assert!(row_cnt(&cluster, &keyspace, second.version) >= 2);
}

#[test]
fn large_object_with_many_members_paginates_scan_and_member_deletes() {
  let (store, _client, cluster, keyspace) = counting_fixture();
  let body = "x".repeat(96);
  let mut field_li = Vec::with_capacity(1_100);
  for idx in 0..1_100 {
    field_li.push((format!("k{idx:04}"), json_text(&format!("{body}-{idx:04}"))));
  }
  let doc = obj_doc(&field_li);
  assert!(doc.as_bytes().len() > 64 * 1024);
  put(&store, b"many", &doc);
  let version = meta_of(&cluster, &keyspace, b"many").unwrap().version;
  assert_eq!(row_cnt(&cluster, &keyspace, version), 1_100);
  let loaded = block_on(store.json_load(b"many")).unwrap().unwrap();
  assert_eq!(loaded.as_bytes(), doc.as_bytes());

  let mut next_li = field_li.clone();
  next_li.remove(7);
  next_li.push(("k_new".to_owned(), json_text(&format!("{body}-new"))));
  let next = obj_doc(&next_li);
  edit(&store, b"many", &next);
  assert_eq!(
    meta_of(&cluster, &keyspace, b"many").unwrap().version,
    version
  );
  assert_eq!(row_cnt(&cluster, &keyspace, version), 1_100);
  let loaded = block_on(store.json_load(b"many")).unwrap().unwrap();
  assert_eq!(loaded.as_bytes(), next.as_bytes());
  assert!(loaded.as_ref().get_key("k0007").is_none());
  assert!(loaded.as_ref().get_key("k_new").is_some());
}

#[test]
fn transaction_read_returns_the_complete_document_and_memory_usage_counts_rows() {
  let Fixture {
    store,
    cluster: _,
    keyspace: _,
  } = fixture();
  let large = "a".repeat(40_000);
  let doc = obj_doc(&large_fields(&large, &hot_json(5, "事务"), "[1,2,3]"));
  block_on(store.json_edit::<(), Error, _>(b"doc", |_| {
    Ok(JsonEdit {
      doc: Some(doc.clone()),
      value: (),
    })
  }))
  .unwrap();
  let txn = block_on(store.begin_standalone_txn()).unwrap();
  let raw = block_on(store.json_byte_txn(&txn, b"doc"))
    .unwrap()
    .expect("transaction sees the JSON document");
  assert_eq!(raw, doc.as_bytes());
  let usage = block_on(store.memory_usage(b"doc", 5))
    .unwrap()
    .expect("live document usage");
  assert!(usage >= doc.as_bytes().len());
}
