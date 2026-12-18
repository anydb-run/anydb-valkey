//! Global orphan rewrite discovery scope regressions.

use core::future::Future;
use std::{cell::RefCell, collections::BTreeSet, rc::Rc};

use anydb_base::{OrgId, TimeoutKind, tso_physical_ms};
use anydb_kv::{KvClient, KvError, KvResult, ScanReq};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::{
  ORPHAN_SCAN_PAGE, ORPHAN_SCAN_PAGE_MAX, ORPHAN_SCOPE_MAX, orphan_rewrite_scan,
};
use anydb_valkey_store::{
  DbMapEntry, Error, PhysDb, SYS_VALKEY_DB_DIR, SYS_VALKEY_GC_QUARANTINE, SubTag, ValkeyKeyspace,
  db_dir_key, db_map_encode, db_map_key, decode_gc_quarantine_value,
};
use hio::MockRuntime;

use super::support::{KvClientHook, ProxyKvClient};

fn list_rewrite_global_key(org_id: OrgId, phys: PhysDb, version: u64, key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(SYS_VALKEY_DB_DIR.len() + 34 + key.len());
  out.extend_from_slice(SYS_VALKEY_DB_DIR);
  out.extend_from_slice(&org_id.get().to_be_bytes());
  out.extend_from_slice(&phys.org_gen().to_be_bytes());
  out.push(phys.space().tag());
  out.extend_from_slice(&phys.id().to_be_bytes());
  out.push(SubTag::LIST_REWRITE_INDEX_TAG);
  out.extend_from_slice(&version.to_be_bytes());
  out.extend_from_slice(key);
  out
}

fn block_on<F: Future>(fut: F) -> F::Output {
  MockRuntime::new().expect("mock runtime").block_on(async {
    let out = fut.await;
    hio::yield_now().await;
    out
  })
}

fn org(id: u64) -> OrgId {
  OrgId::new(id)
}

fn phys(id: u64) -> PhysDb {
  PhysDb::identity(id)
}

fn lease_value(lease_ms: u64) -> Vec<u8> {
  let mut raw = vec![0_u8; 32];
  raw[..8].copy_from_slice(&1_u64.to_be_bytes());
  raw[8..16].copy_from_slice(&1_u64.to_be_bytes());
  raw[16..24].copy_from_slice(&1_u64.to_be_bytes());
  raw[24..32].copy_from_slice(&lease_ms.to_be_bytes());
  raw
}

#[derive(Clone, Copy)]
enum ScanFault {
  Timeout,
  Region,
}

#[derive(Default)]
struct ScanFaultState {
  call_cnt: usize,
  fail_call: Option<usize>,
  fault: Option<ScanFault>,
}

#[derive(Clone)]
struct ScanFaultHook {
  state: Rc<RefCell<ScanFaultState>>,
}

type ScanFaultClient = ProxyKvClient<ScanFaultHook>;

impl KvClientHook for ScanFaultHook {
  async fn on_scan(
    &self,
    inner: &MockTiKvClient,
    req: ScanReq,
  ) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    let fault = {
      let mut state = self.state.borrow_mut();
      state.call_cnt = state.call_cnt.saturating_add(1);
      if state.fail_call == Some(state.call_cnt) {
        state.fault.take()
      } else {
        None
      }
    };
    match fault {
      Some(ScanFault::Timeout) => Err(KvError::Timeout(TimeoutKind::Statement)),
      Some(ScanFault::Region) => Err(KvError::RegionError("injected scan failure")),
      None => inner.scan(req).await,
    }
  }
}

fn fixture() -> (MockCluster, ValkeyKeyspace, MockTiKvClient) {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), keyspace.codec().clone());
  (cluster, keyspace, client)
}

type FaultFixture = (
  MockCluster,
  ValkeyKeyspace,
  ScanFaultClient,
  Rc<RefCell<ScanFaultState>>,
);

fn fault_fixture() -> FaultFixture {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let state = Rc::new(RefCell::new(ScanFaultState::default()));
  let client = ProxyKvClient::new(
    MockTiKvClient::new(cluster.clone(), keyspace.codec().clone()),
    ScanFaultHook {
      state: Rc::clone(&state),
    },
  );
  (cluster, keyspace, client, state)
}

type WriteRow = (Vec<u8>, Option<Vec<u8>>);

fn commit_li(cluster: &MockCluster, keyspace: &ValkeyKeyspace, mut logical_li: Vec<WriteRow>) {
  let write_li = logical_li
    .drain(..)
    .map(|(logical, value)| (keyspace.pack(&logical), value))
    .collect();
  let start_ts = cluster.tso_one();
  let commit_ts = cluster.tso_one();
  cluster.commit_write(write_li, start_ts, commit_ts, 0);
}

#[test]
fn global_orphan_scan_finds_only_expired_scope_in_one_round() {
  let (cluster, keyspace, client) = fixture();
  let mut write_li = Vec::new();
  for org_id in 1..=16_u64 {
    let dir_row = (db_dir_key(org(org_id)), Some(vec![0_u8; 8]));
    write_li.push(dir_row);
    for db_id in 0..8_u64 {
      let row = db_map_key(org(org_id), db_id);
      let value = db_map_encode(DbMapEntry::identity(db_id));
      write_li.push((row, Some(value.to_vec())));
    }
  }
  let expired_a = list_rewrite_global_key(org(2), phys(3), 10, b"a");
  let expired_b = list_rewrite_global_key(org(5), PhysDb::rotation(1).with_gen(7), 11, b"b");
  let fresh_key = list_rewrite_global_key(org(7), phys(4), 12, b"fresh");
  let now_ms = tso_physical_ms(cluster.tso_one());
  write_li.push((expired_a, Some(lease_value(0))));
  write_li.push((expired_b, Some(lease_value(0))));
  write_li.push((fresh_key, Some(lease_value(now_ms))));
  commit_li(&cluster, &keyspace, write_li);

  let before = cluster.scan_call_cnt();
  let scan = block_on(orphan_rewrite_scan(&client, None)).unwrap();
  let scan_cnt = cluster.scan_call_cnt().saturating_sub(before);
  assert_eq!(
    scan.scope_li,
    vec![(org(2), phys(3)), (org(5), PhysDb::rotation(1).with_gen(7))]
  );
  assert_eq!(scan.next_cursor, None);
  assert_eq!(scan_cnt, 1, "one bounded page must cover a small directory");
}

#[test]
fn global_orphan_scan_pages_and_dedupes_expired_scope() {
  let (cluster, keyspace, client) = fixture();
  let mut write_li = Vec::new();
  let scope_cnt = ORPHAN_SCOPE_MAX + 8;
  let dup_per_scope = 31_usize;
  for org_id in 1..=scope_cnt as u64 {
    write_li.push((db_dir_key(org(org_id)), Some(vec![0_u8; 8])));
    for idx in 0..dup_per_scope as u64 {
      let global_key = list_rewrite_global_key(org(org_id), phys(org_id % 4), 10 + idx, b"k");
      write_li.push((global_key, Some(lease_value(0))));
    }
  }
  assert!(write_li.len() > ORPHAN_SCAN_PAGE as usize);
  commit_li(&cluster, &keyspace, write_li);

  let before = cluster.scan_call_cnt();
  let first = block_on(orphan_rewrite_scan(&client, None)).unwrap();
  let first_page_cnt = cluster.scan_call_cnt().saturating_sub(before);
  assert_eq!(first.scope_li.len(), ORPHAN_SCOPE_MAX);
  assert!(first_page_cnt >= 2, "fixture must cross a scan page");
  assert!(first_page_cnt <= ORPHAN_SCAN_PAGE_MAX as u64);
  let cursor = first.next_cursor.expect("scope budget must yield a cursor");

  let before = cluster.scan_call_cnt();
  let second = block_on(orphan_rewrite_scan(&client, Some(cursor))).unwrap();
  let second_page_cnt = cluster.scan_call_cnt().saturating_sub(before);
  assert!(second_page_cnt >= 1 && second_page_cnt <= ORPHAN_SCAN_PAGE_MAX as u64);
  assert_eq!(second.scope_li.len(), 8);
  assert_eq!(second.next_cursor, None);

  let mut all_scope_li = first.scope_li;
  all_scope_li.extend(second.scope_li);
  let unique: BTreeSet<_> = all_scope_li.iter().copied().collect();
  assert_eq!(unique.len(), scope_cnt);
  assert_eq!(all_scope_li.len(), scope_cnt);
}

#[test]
fn global_orphan_scan_continues_after_unrelated_directory_page_budget() {
  let (cluster, keyspace, client) = fixture();
  let unrelated_cnt = (ORPHAN_SCAN_PAGE as usize)
    .saturating_mul(ORPHAN_SCAN_PAGE_MAX)
    .saturating_add(8);
  let mut write_li = Vec::with_capacity(unrelated_cnt + 1);
  for org_id in 1..=unrelated_cnt as u64 {
    write_li.push((db_dir_key(org(org_id)), Some(vec![0_u8; 8])));
  }
  let target_org = (unrelated_cnt as u64).saturating_add(500);
  let global_key = list_rewrite_global_key(org(target_org), phys(5), 19, b"k");
  write_li.push((global_key, Some(lease_value(0))));
  commit_li(&cluster, &keyspace, write_li);

  let before = cluster.scan_call_cnt();
  let first = block_on(orphan_rewrite_scan(&client, None)).unwrap();
  let first_page_cnt = cluster.scan_call_cnt().saturating_sub(before);
  assert_eq!(first_page_cnt, ORPHAN_SCAN_PAGE_MAX as u64);
  assert!(first.scope_li.is_empty());
  let cursor = first.next_cursor.expect("page budget must yield a cursor");

  let before = cluster.scan_call_cnt();
  let second = block_on(orphan_rewrite_scan(&client, Some(cursor))).unwrap();
  let second_page_cnt = cluster.scan_call_cnt().saturating_sub(before);
  assert!(second_page_cnt <= ORPHAN_SCAN_PAGE_MAX as u64);
  assert_eq!(second.scope_li, vec![(org(target_org), phys(5))]);
  assert_eq!(second.next_cursor, None);
}

#[test]
fn global_orphan_scan_quarantines_corrupt_marker_value() {
  let (cluster, keyspace, client) = fixture();
  let key = list_rewrite_global_key(org(2), phys(3), 10, b"bad");
  commit_li(
    &cluster,
    &keyspace,
    vec![(key.clone(), Some(vec![0_u8; 24]))],
  );
  let scan = block_on(orphan_rewrite_scan(&client, None)).unwrap();
  assert!(scan.scope_li.is_empty());
  assert_eq!(scan.next_cursor, None);
  let ts = cluster.tso_one();
  assert!(cluster.get_value(&keyspace.pack(&key), ts).is_none());
  let q_cnt = cluster
    .key_li()
    .into_iter()
    .filter(|physical| {
      keyspace
        .strip(physical)
        .is_ok_and(|logical| logical.starts_with(SYS_VALKEY_GC_QUARANTINE))
        && cluster
          .get_value(physical, ts)
          .is_some_and(|raw| decode_gc_quarantine_value(&raw).is_ok())
    })
    .count();
  assert_eq!(q_cnt, 1);
}

#[test]
fn global_orphan_scan_preserves_progress_when_next_page_times_out() {
  let (cluster, keyspace, client, state) = fault_fixture();
  let mut write_li = Vec::with_capacity(ORPHAN_SCAN_PAGE as usize + 1);
  for version in 1..=ORPHAN_SCAN_PAGE as u64 {
    let key = list_rewrite_global_key(org(1), phys(1), version, b"k");
    write_li.push((key, Some(lease_value(0))));
  }
  let trailing = list_rewrite_global_key(org(2), phys(2), 10, b"z");
  write_li.push((trailing, Some(lease_value(0))));
  commit_li(&cluster, &keyspace, write_li);
  {
    let mut state = state.borrow_mut();
    state.fail_call = Some(2);
    state.fault = Some(ScanFault::Timeout);
  }

  let first = block_on(orphan_rewrite_scan(&client, None)).unwrap();
  assert_eq!(first.scope_li, vec![(org(1), phys(1))]);
  let cursor = first
    .next_cursor
    .expect("timeout must yield a resume cursor");
  assert_eq!(state.borrow().call_cnt, 2);

  let second = block_on(orphan_rewrite_scan(&client, Some(cursor))).unwrap();
  assert_eq!(second.scope_li, vec![(org(2), phys(2))]);
  assert_eq!(second.next_cursor, None);
}

#[test]
fn global_orphan_scan_propagates_a_non_timeout_scan_error() {
  let (cluster, keyspace, client, state) = fault_fixture();
  let key = list_rewrite_global_key(org(2), phys(3), 10, b"bad");
  commit_li(&cluster, &keyspace, vec![(key, Some(lease_value(0)))]);
  {
    let mut state = state.borrow_mut();
    state.fail_call = Some(1);
    state.fault = Some(ScanFault::Region);
  }
  assert!(matches!(
    block_on(orphan_rewrite_scan(&client, None)),
    Err(Error::Kv(KvError::RegionError(_)))
  ));
}

#[test]
fn global_orphan_scan_quarantines_corrupt_duplicate_scope_and_keeps_valid_scope() {
  let (cluster, keyspace, client) = fixture();
  let valid = list_rewrite_global_key(org(2), phys(3), 10, b"a");
  let corrupt = list_rewrite_global_key(org(2), phys(3), 11, b"b");
  commit_li(
    &cluster,
    &keyspace,
    vec![
      (valid, Some(lease_value(0))),
      (corrupt.clone(), Some(vec![0_u8; 24])),
    ],
  );
  let scan = block_on(orphan_rewrite_scan(&client, None)).unwrap();
  assert_eq!(scan.scope_li, vec![(org(2), phys(3))]);
  assert!(
    cluster
      .get_value(&keyspace.pack(&corrupt), cluster.tso_one())
      .is_none()
  );
}
