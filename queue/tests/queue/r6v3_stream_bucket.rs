//! Name bucket scan bounds, page ceilings and corrupt metadata rejection.

use anydb_base::xxh3_64;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::{AddId, Error, GroupStart, QueueCfg, StreamId, ValkeyQueue, XAddCfg};
use anydb_valkey_store::{SubTag, ValkeyKeyspace, ValkeyStore, sub_key};
use ihash::{HashMap, HashMapExt};

use super::support::{block_on, db, now_ms, org, phys};

/// Tag of one group metadata bucket row.
const GROUP_META_TAG: u8 = b'M';
/// Current bucket record version byte.
const BUCKET_RECORD_VERSION: u8 = 1;
/// Number of colliding names needed to cross one scan batch window.
const DEEP_COLLIDE_CNT: usize = 18;
/// Largest collision page allowed by the bucket layout.
const PAGE_MAX: u32 = 64;

type RawWrite = (Vec<u8>, Option<Vec<u8>>);
type RawWriteLi = Vec<RawWrite>;

struct Fixture {
  cluster: MockCluster,
  keyspace: ValkeyKeyspace,
  queue: ValkeyQueue<MockTiKvClient>,
}

impl Fixture {
  fn new() -> Self {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").expect("keyspace codec");
    let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
    let client = MockTiKvClient::new(cluster.clone(), codec);
    let queue = ValkeyQueue::new(client, keyspace.clone(), org(), db(), QueueCfg::default())
      .expect("queue")
      .with_clock(now_ms);
    Self {
      cluster,
      keyspace,
      queue,
    }
  }

  fn seed_stream(&self) {
    block_on(self.queue.xadd(
      b"s",
      AddId::Explicit(StreamId::new(1, 0)),
      &[b"f".to_vec(), b"v".to_vec()],
      &XAddCfg::default(),
    ))
    .expect("xadd");
  }

  fn stream_version(&self) -> u64 {
    let codec = self.cluster.codec("anydb").expect("keyspace codec");
    let store = ValkeyStore::new(
      MockTiKvClient::new(self.cluster.clone(), codec),
      self.keyspace.clone(),
      org(),
      db(),
    )
    .expect("store")
    .with_clock(now_ms);
    let view = block_on(store.snapshot_view()).expect("snapshot");
    block_on(store.fetch_meta_view(&view, &[b"s".to_vec()]))
      .expect("meta")
      .pop()
      .flatten()
      .expect("stream meta")
      .version
  }

  fn write_raw(&self, key: Vec<u8>, value: Option<Vec<u8>>) {
    self.write_raw_li(vec![(key, value)]);
  }

  fn write_raw_li(&self, write_li: RawWriteLi) {
    let start = self.cluster.tso_one();
    let commit = self.cluster.tso_one();
    self.cluster.commit_write(write_li, start, commit, 0);
  }
}

fn locator(name: &[u8]) -> u16 {
  let bytes = xxh3_64(name).to_be_bytes();
  u16::from_be_bytes([bytes[6], bytes[7]])
}

fn collide_li(want: usize) -> Vec<Vec<u8>> {
  let mut map: HashMap<u16, Vec<Vec<u8>>> = HashMap::new();
  let mut idx = 0_u64;
  loop {
    let name = format!("bucket-{idx}").into_bytes();
    let bucket = map.entry(locator(&name)).or_default();
    bucket.push(name);
    if bucket.len() == want {
      return bucket.clone();
    }
    idx = idx.saturating_add(1);
  }
}

fn create_group(fixture: &Fixture, group: &[u8]) -> Result<bool, Error> {
  block_on(
    fixture
      .queue
      .xgroup_create(b"s", group, GroupStart::Id(StreamId::ZERO), false, None),
  )
}

fn bucket_key(fixture: &Fixture, version: u64, tag: u8, name: &[u8], page: Option<u32>) -> Vec<u8> {
  let hash = xxh3_64(name).to_be_bytes();
  let mut payload = Vec::with_capacity(1 + 2 + 4);
  payload.push(tag);
  payload.extend_from_slice(&hash[6..8]);
  if let Some(page) = page {
    payload.extend_from_slice(&page.to_be_bytes());
  }
  fixture
    .keyspace
    .pack(&sub_key(org(), phys(), version, SubTag::Group, &payload))
}

fn bucket_record(name: &[u8], body: &[u8]) -> Vec<u8> {
  let len = u32::try_from(name.len()).expect("name length");
  let mut out = Vec::with_capacity(5 + name.len() + body.len());
  out.push(BUCKET_RECORD_VERSION);
  out.extend_from_slice(&len.to_be_bytes());
  out.extend_from_slice(name);
  out.extend_from_slice(body);
  out
}

fn legacy_record(extra: u32, name: &[u8], body: &[u8]) -> Vec<u8> {
  let len = u32::try_from(name.len()).expect("name length");
  let mut out = Vec::with_capacity(8 + name.len() + body.len());
  out.extend_from_slice(&extra.to_be_bytes());
  out.extend_from_slice(&len.to_be_bytes());
  out.extend_from_slice(name);
  out.extend_from_slice(body);
  out
}

fn filler_li(
  fixture: &Fixture,
  version: u64,
  head: &[u8],
  first_page: u32,
  last_page: u32,
) -> RawWriteLi {
  let mut write_li = Vec::new();
  for page in first_page..=last_page {
    let name = format!("filler-{page}").into_bytes();
    let key = bucket_key(fixture, version, GROUP_META_TAG, head, Some(page));
    write_li.push((key, Some(bucket_record(&name, b""))));
  }
  write_li
}

#[test]
fn collision_scan_saturates_batch_max_and_pages_deep() {
  let fixture = Fixture::new();
  fixture.seed_stream();
  let name_li = collide_li(DEEP_COLLIDE_CNT);
  let locator_value = locator(&name_li[0]);
  assert!(name_li.iter().all(|name| locator(name) == locator_value));
  for name in &name_li[..DEEP_COLLIDE_CNT - 1] {
    assert!(create_group(&fixture, name).expect("xgroup_create"));
  }

  // Allocating the 18th collision scans two saturation-sized windows: the
  // lookup scan and the allocation scan both request the 16-row batch cap.
  let before_create = fixture.cluster.scan_limit_li().len();
  assert!(create_group(&fixture, &name_li[DEEP_COLLIDE_CNT - 1]).expect("create deep page"));
  let create_limit_li = fixture.cluster.scan_limit_li()[before_create..].to_vec();
  assert!(
    create_limit_li.iter().filter(|limit| **limit == 16).count() >= 2,
    "creating a deep collision must request saturated scan batches, got {create_limit_li:?}"
  );

  // The deepest group lives on page 17, so its lookup crosses the first
  // 16-row window and requests a second window for the remaining row.
  let target = &name_li[DEEP_COLLIDE_CNT - 1];
  let before_lookup = fixture.cluster.scan_limit_li().len();
  assert!(
    block_on(
      fixture
        .queue
        .xgroup_setid(b"s", target, GroupStart::Id(StreamId::ZERO), None)
    )
    .expect("deep group lookup")
  );
  let lookup_limit_li = fixture.cluster.scan_limit_li()[before_lookup..].to_vec();
  assert_eq!(
    lookup_limit_li.len(),
    2,
    "deep lookup must cross two scan windows, got {lookup_limit_li:?}"
  );
  assert!(
    lookup_limit_li.iter().all(|limit| *limit == 16),
    "each deep lookup window must use the saturated batch, got {lookup_limit_li:?}"
  );
}

#[test]
fn bucket_page_cap_accepts_64_and_rejects_65() {
  // 63 recorded extra pages still leave page 64 available for allocation.
  let fixture = Fixture::new();
  fixture.seed_stream();
  let name_li = collide_li(2);
  let head = &name_li[0];
  let target = &name_li[1];
  assert_eq!(locator(head), locator(target));
  assert!(create_group(&fixture, head).expect("head group"));
  let version = fixture.stream_version();
  let extra_key = bucket_key(&fixture, version, GROUP_META_TAG, head, Some(0));
  let mut write_li = filler_li(&fixture, version, head, 1, PAGE_MAX - 1);
  write_li.push((
    extra_key.clone(),
    Some((PAGE_MAX - 1).to_be_bytes().to_vec()),
  ));
  fixture.write_raw_li(write_li);
  assert!(create_group(&fixture, target).expect("page 64 allocation"));
  let stored_extra = fixture
    .cluster
    .get_value(&extra_key, fixture.cluster.tso_one())
    .expect("extra row");
  assert_eq!(stored_extra, PAGE_MAX.to_be_bytes().to_vec());
  assert!(
    block_on(
      fixture
        .queue
        .xgroup_setid(b"s", target, GroupStart::Id(StreamId::ZERO), None)
    )
    .expect("page 64 lookup")
  );

  // A full 64-page bucket rejects the next colliding name with BadCount.
  let full = Fixture::new();
  full.seed_stream();
  let full_head = &name_li[0];
  let full_target = &name_li[1];
  assert!(create_group(&full, full_head).expect("full head"));
  let full_version = full.stream_version();
  let full_extra_key = bucket_key(&full, full_version, GROUP_META_TAG, full_head, Some(0));
  let mut full_write_li = filler_li(&full, full_version, full_head, 1, PAGE_MAX);
  full_write_li.push((full_extra_key, Some(PAGE_MAX.to_be_bytes().to_vec())));
  full.write_raw_li(full_write_li);
  assert!(matches!(
    create_group(&full, full_target),
    Err(Error::BadCount)
  ));
  assert!(matches!(
    block_on(full.queue.xpending(b"s", full_target)),
    Err(Error::NoGroup)
  ));
}

#[test]
fn corrupt_extra_and_legacy_records_rejected() {
  let fixture = Fixture::new();
  fixture.seed_stream();
  let name_li = collide_li(2);
  let head = &name_li[0];
  let other = &name_li[1];
  assert_eq!(locator(head), locator(other));
  assert!(create_group(&fixture, head).expect("head group"));
  let version = fixture.stream_version();
  let extra_key = bucket_key(&fixture, version, GROUP_META_TAG, head, Some(0));

  // A wrong-width extra value is corruption on both lookup and deletion.
  fixture.write_raw(extra_key.clone(), Some(vec![0_u8, 0, 1]));
  assert!(matches!(
    create_group(&fixture, other),
    Err(Error::CorruptStream)
  ));
  assert!(matches!(
    block_on(fixture.queue.xgroup_destroy(b"s", head)),
    Err(Error::CorruptStream)
  ));

  // An extra value above the page ceiling returns BadCount on every path.
  fixture.write_raw(
    extra_key.clone(),
    Some((PAGE_MAX + 1).to_be_bytes().to_vec()),
  );
  assert!(matches!(
    create_group(&fixture, other),
    Err(Error::BadCount)
  ));
  assert!(matches!(
    block_on(fixture.queue.xgroup_destroy(b"s", head)),
    Err(Error::BadCount)
  ));

  // The queue rejects a legacy unsplit bucket record instead of decoding the
  // old extra-prefixed head as a versioned record.
  let legacy = Fixture::new();
  legacy.seed_stream();
  let legacy_version = legacy.stream_version();
  let legacy_key = bucket_key(&legacy, legacy_version, GROUP_META_TAG, b"legacy", None);
  legacy.write_raw(legacy_key, Some(legacy_record(0, b"legacy", b"")));
  assert!(matches!(
    block_on(legacy.queue.xinfo_groups(b"s")),
    Err(Error::CorruptStream)
  ));
  assert!(matches!(
    block_on(legacy.queue.xpending(b"s", b"legacy")),
    Err(Error::CorruptStream)
  ));
}

#[test]
fn delete_rejects_promoted_page_outside_extra() {
  let fixture = Fixture::new();
  fixture.seed_stream();
  let name_li = collide_li(2);
  let head = &name_li[0];
  let page_group = &name_li[1];
  assert_eq!(locator(head), locator(page_group));
  assert!(create_group(&fixture, head).expect("head group"));
  assert!(create_group(&fixture, page_group).expect("page group"));
  let version = fixture.stream_version();
  let page1_key = bucket_key(&fixture, version, GROUP_META_TAG, head, Some(1));
  let page2_key = bucket_key(&fixture, version, GROUP_META_TAG, head, Some(2));
  // Keep extra at one while moving the only collision row to page two; the
  // promoted page lies outside the recorded bucket range.
  fixture.write_raw_li(vec![
    (page1_key, None),
    (page2_key, Some(bucket_record(b"filler", b""))),
  ]);
  assert!(matches!(
    block_on(fixture.queue.xgroup_destroy(b"s", head)),
    Err(Error::BadCount)
  ));
}
