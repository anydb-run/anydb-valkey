use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{SRandMember, ValkeyKeyspace, ValkeyStore};

use super::fixture::{block_on, db, now_ms, org};

struct Fixture {
  store: ValkeyStore<MockTiKvClient>,
  cluster: MockCluster,
}

fn fixture() -> Fixture {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let store = ValkeyStore::new(client, keyspace, org(), db())
    .unwrap()
    .with_clock(now_ms);
  Fixture { store, cluster }
}

impl Fixture {
  fn scan_call_cnt(&self) -> u64 {
    self.cluster.scan_call_cnt()
  }
}

fn member_li(prefix: &str, start: usize, end: usize) -> Vec<Vec<u8>> {
  (start..end)
    .map(|idx| format!("{prefix}{idx:05}").into_bytes())
    .collect()
}

#[test]
fn random_member_and_pop_use_bounded_index_cursors() {
  let f = fixture();
  let all_li = member_li("m", 0, 4_096);
  block_on(f.store.sadd(b"s", &all_li)).unwrap();
  let before = f.scan_call_cnt();
  let SRandMember::MemberList(sample_li) = block_on(f.store.srandmember(b"s", Some(5))).unwrap()
  else {
    panic!("expected a member list");
  };
  assert_eq!(sample_li.len(), 5);
  let mut sample_li = sample_li;
  sample_li.sort();
  assert!(sample_li.windows(2).all(|pair| pair[0] != pair[1]));
  assert!(sample_li.iter().all(|member| all_li.contains(member)));
  let delta = f.scan_call_cnt().saturating_sub(before);
  assert!(delta <= 6, "sampling issued {delta} scans");

  let before = f.scan_call_cnt();
  let SRandMember::MemberList(popped_li) = block_on(f.store.spop(b"s", Some(3))).unwrap() else {
    panic!("expected a member list");
  };
  assert_eq!(popped_li.len(), 3);
  let mut popped_li = popped_li;
  popped_li.sort();
  assert!(popped_li.windows(2).all(|pair| pair[0] != pair[1]));
  assert_eq!(block_on(f.store.scard(b"s")).unwrap(), 4_093);
  let delta = f.scan_call_cnt().saturating_sub(before);
  assert!(delta <= 12, "pop issued {delta} scans");
}

#[test]
fn sintercard_stops_at_the_requested_limit() {
  let f = fixture();
  let first_li = member_li("a", 0, 1_500);
  let second_li = member_li("a", 500, 2_000);
  block_on(f.store.sadd(b"a", &first_li)).unwrap();
  block_on(f.store.sadd(b"b", &second_li)).unwrap();
  let before = f.scan_call_cnt();
  assert_eq!(
    block_on(f.store.sintercard(&[b"a".to_vec(), b"b".to_vec()], 10)).unwrap(),
    10
  );
  let delta = f.scan_call_cnt().saturating_sub(before);
  assert!(delta <= 8, "limited intersection issued {delta} scans");
  assert_eq!(
    block_on(f.store.sintercard(&[b"a".to_vec(), b"b".to_vec()], 0)).unwrap(),
    1_000
  );
}

#[test]
fn sinter_pages_large_batches() {
  let f = fixture();
  let first_li = member_li("a", 0, 1_500);
  let second_li = member_li("a", 200, 1_700);
  block_on(f.store.sadd(b"a", &first_li)).unwrap();
  block_on(f.store.sadd(b"b", &second_li)).unwrap();
  let mut item_li = block_on(f.store.sinter(&[b"a".to_vec(), b"b".to_vec()])).unwrap();
  item_li.sort();
  assert_eq!(item_li, member_li("a", 200, 1_500));
  let mut diff_li = block_on(f.store.sdiff(&[b"a".to_vec(), b"b".to_vec()])).unwrap();
  diff_li.sort();
  assert_eq!(diff_li, member_li("a", 0, 200));
  let mut union_li = block_on(f.store.sunion(&[b"a".to_vec(), b"b".to_vec()])).unwrap();
  union_li.sort();
  assert_eq!(union_li, member_li("a", 0, 1_700));
}
