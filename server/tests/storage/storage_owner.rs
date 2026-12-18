//! Exact per-object storage ownership across Valkey sessions.

use core::cell::Cell;
use std::rc::Rc;

use anydb_base::{DatabaseId, EngineKind, OrgId, TimeoutBudget, UserId};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_org::{DbGrant, OrgSnapshot, UserRecord};
use anydb_usage::{
  StoragePeriod, StorageTransition, StorageUsage, TiKvUsageStore, UsageOwner, channel_with_id,
};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{
  StorageTransitionRx, StorageTransitionTx, ValkeyAuth, ValkeySession, drain_storage_transition_rx,
  storage_transition_channel,
};
use hio::time::try_set_wall_clock_us;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use hipstr::LocalHipStr;

use crate::support::{
  block_on, cluster,
  snapshot::{MockServer, PASSWORD, snapshot},
};

const HOUR_MS: u64 = 3_600_000;
const MINUTE_MS: u64 = 60_000;
const START_MS: u64 = 10 * HOUR_MS;
const MOCK_INITIAL_MS: u64 = 1_000_000;

fn clock_ms(ms: u64) {
  try_set_wall_clock_us(ms * 1_000).expect("wall clock");
}

fn owner(org: u64, db: u64, user: u64) -> UsageOwner {
  UsageOwner {
    org_id: OrgId::new(org),
    engine: EngineKind::Valkey,
    db_id: DatabaseId::new(db),
    user_id: Some(UserId::new(user)),
  }
}

fn two_user_snapshot() -> OrgSnapshot {
  let mut snap = snapshot(&["+@all", "~*", "alldbs"]);
  let mut alice = snap.role_li[0].clone();
  alice.user_id = Some(UserId::new(101));
  let mut bob = alice.clone();
  bob.name = LocalHipStr::from("bob");
  bob.role_id = anydb_base::RoleId::new(21);
  bob.user_id = Some(UserId::new(102));
  let alice_acl_li = snap.acl_li.clone();
  for record in &mut snap.acl_li {
    if record.role_id == alice.role_id {
      record.role_id = alice.role_id;
    }
  }
  for mut record in alice_acl_li {
    record.role_id = bob.role_id;
    snap.acl_li.push(record);
  }
  snap.role_li[0] = alice;
  snap.role_li.push(bob);
  snap.grant_li = vec![
    DbGrant {
      org_id: OrgId::new(7),
      db_id: DatabaseId::new(1),
      user_id: UserId::new(101),
    },
    DbGrant {
      org_id: OrgId::new(7),
      db_id: DatabaseId::new(1),
      user_id: UserId::new(102),
    },
  ];
  snap.user_li = vec![
    UserRecord {
      org_id: OrgId::new(7),
      user_id: UserId::new(101),
      name: LocalHipStr::from("alice"),
      disabled: false,
      dedicated_db_id: None,
    },
    UserRecord {
      org_id: OrgId::new(7),
      user_id: UserId::new(102),
      name: LocalHipStr::from("bob"),
      disabled: false,
      dedicated_db_id: None,
    },
  ];
  snap
}

fn usage_store(cluster: &MockCluster) -> TiKvUsageStore<MockTiKvClient> {
  cluster.add_keyspace("usage_sys");
  cluster.add_keyspace("usage_valkey");
  let sys = MockTiKvClient::new(
    cluster.clone(),
    cluster.codec("usage_sys").expect("usage sys codec"),
  );
  let valkey = MockTiKvClient::new(
    cluster.clone(),
    cluster.codec("usage_valkey").expect("usage valkey codec"),
  );
  TiKvUsageStore::new(sys).with_engine(EngineKind::Valkey, valkey)
}

struct Fixture {
  cluster: MockCluster,
  server: MockServer,
  usage: TiKvUsageStore<MockTiKvClient>,
  now_ms: Cell<u64>,
}

impl Fixture {
  fn new(start_ms: u64) -> Self {
    Self::build(start_ms, None)
  }

  fn with_ring(start_ms: u64) -> (Self, StorageTransitionRx) {
    let (tx, rx) = storage_transition_channel(64);
    (Self::build(start_ms, Some(tx)), rx)
  }

  fn build(start_ms: u64, storage_tx: Option<StorageTransitionTx>) -> Self {
    let cluster = cluster::new_cluster();
    let auth = ValkeyAuth::with_tikv_node(16, cluster::org_store(&cluster, "valkey"), 1, 0)
      .expect("auth plane")
      .with_default_org("acme");
    auth
      .install_snapshot(two_user_snapshot())
      .expect("snapshot");
    let server = cluster::attach(&cluster, Rc::new(auth), "valkey");
    let server = match storage_tx {
      Some(tx) => server.with_storage_transition_tx(tx),
      None => server,
    };
    let usage = usage_store(&cluster);
    let delta = start_ms.saturating_sub(MOCK_INITIAL_MS);
    if delta != 0 {
      cluster.advance_physical_ms(delta);
    }
    clock_ms(start_ms);
    Self {
      cluster,
      server,
      usage,
      now_ms: Cell::new(start_ms),
    }
  }

  fn advance(&self, delta_ms: u64) {
    let next = self.now_ms.get().saturating_add(delta_ms);
    self.cluster.advance_physical_ms(delta_ms);
    self.now_ms.set(next);
    clock_ms(next);
  }
}

fn session() -> ValkeySession {
  ValkeySession::new(RespVersion::Resp2, 1, [1; 16], 0)
}

fn run(server: &MockServer, session: &mut ValkeySession, arg_li: &[&[u8]]) -> String {
  let source = AbortSource::new();
  let mut out = LocalBufMut::new();
  let owned = arg_li.iter().map(|arg| arg.to_vec()).collect::<Vec<_>>();
  block_on(server.execute(session, &owned, &mut out, &source.token())).expect("execute");
  String::from_utf8_lossy(out.as_slice()).into_owned()
}

fn login(server: &MockServer, session: &mut ValkeySession, user: &str) {
  assert_eq!(
    run(
      server,
      session,
      &[
        b"AUTH",
        format!("{user}@acme").as_bytes(),
        PASSWORD.as_bytes()
      ]
    ),
    "+OK\r\n"
  );
}

fn collect(
  collector: &mut anydb_usage::UsageCollector,
  session: &mut ValkeySession,
) -> Vec<StorageTransition> {
  let transition_li = session.take_storage_transition_li();
  for transition in &transition_li {
    collector
      .storage
      .record(*transition)
      .expect("record storage");
  }
  transition_li
}

fn period(begin_hour: u64, end_hour: u64, opening_byte: u64) -> StoragePeriod {
  StoragePeriod {
    begin_hour,
    end_hour,
    opening_byte,
    confirmed_until_hour: end_hour,
  }
}

fn flush(fixture: &Fixture, collector: &mut anydb_usage::UsageCollector) -> usize {
  let source = AbortSource::new();
  let budget = TimeoutBudget::empty();
  let abort = source.token();
  block_on(async {
    collector
      .storage
      .advance(fixture.now_ms.get())
      .expect("advance storage");
    collector
      .flush(&fixture.usage, budget, &abort)
      .await
      .expect("flush usage")
  })
}

#[test]
fn a_writes_and_b_deletes_charge_the_original_holder() {
  block_on(async {
    let fixture = Fixture::new(START_MS);
    let server = &fixture.server;
    let mut a = session();
    let mut b = session();
    login(server, &mut a, "alice");
    login(server, &mut b, "bob");
    assert_eq!(run(server, &mut a, &[b"SET", b"k", b"hello"]), "+OK\r\n");
    let created = a.take_storage_transition_li();
    assert_eq!(created.len(), 1, "{created:?}");
    let first = created[0];
    let before_byte = first.after.expect("created object").byte;
    assert_eq!(first.before, None);
    assert_eq!(first.after.unwrap().owner.user_id, Some(UserId::new(101)));

    assert_eq!(
      run(server, &mut b, &[b"SET", b"k", b"a longer value"]),
      "+OK\r\n"
    );
    let grown = b.take_storage_transition_li();
    assert_eq!(grown.len(), 1, "{grown:?}");
    assert_eq!(
      grown[0].before.unwrap().owner.user_id,
      Some(UserId::new(101))
    );
    assert_eq!(
      grown[0].after.unwrap().owner.user_id,
      Some(UserId::new(101))
    );
    let grown_byte = grown[0].after.unwrap().byte;
    assert!(grown_byte > before_byte);

    assert_eq!(run(server, &mut b, &[b"DEL", b"k"]), ":1\r\n");
    let deleted = b.take_storage_transition_li();
    assert_eq!(deleted.len(), 1, "{deleted:?}");
    assert_eq!(
      deleted[0].before.unwrap().owner.user_id,
      Some(UserId::new(101))
    );
    assert_eq!(deleted[0].before.unwrap().byte, grown_byte);
    assert_eq!(deleted[0].after, None);
  });
}

#[test]
fn container_members_and_search_rows_keep_the_creator_holder() {
  block_on(async {
    let fixture = Fixture::new(START_MS);
    let server = &fixture.server;
    let mut a = session();
    let mut b = session();
    login(server, &mut a, "alice");
    login(server, &mut b, "bob");

    assert_eq!(
      run(
        server,
        &mut a,
        &[
          b"FT.CREATE",
          b"idx",
          b"PREFIX",
          b"1",
          b"doc:",
          b"SCHEMA",
          b"title",
          b"TEXT"
        ]
      ),
      "+OK\r\n"
    );
    let _ = a.take_storage_transition_li();

    assert_eq!(
      run(
        server,
        &mut a,
        &[b"HSET", b"doc:1", b"title", b"hello", b"extra", b"value"]
      ),
      ":2\r\n"
    );
    let created = a.take_storage_transition_li();
    assert!(
      created.len() >= 2,
      "container plus member rows: {created:?}"
    );
    for transition in &created {
      assert_eq!(
        transition.after.expect("live container row").owner.user_id,
        Some(UserId::new(101))
      );
    }

    assert_eq!(
      run(
        server,
        &mut b,
        &[b"HSET", b"doc:1", b"title", b"world", b"other", b"bytes"]
      ),
      ":1\r\n"
    );
    let updated = b.take_storage_transition_li();
    assert!(!updated.is_empty(), "search/index rows must report updates");
    for transition in &updated {
      if let Some(after) = transition.after {
        assert_eq!(after.owner.user_id, Some(UserId::new(101)));
      }
      if let Some(before) = transition.before {
        assert_eq!(before.owner.user_id, Some(UserId::new(101)));
      }
    }

    assert_eq!(run(server, &mut b, &[b"DEL", b"doc:1"]), ":1\r\n");
    let deleted = b.take_storage_transition_li();
    assert!(
      deleted.len() >= 2,
      "container and member deletes: {deleted:?}"
    );
    for transition in &deleted {
      assert_eq!(
        transition.before.expect("deleted row").owner.user_id,
        Some(UserId::new(101))
      );
      assert_eq!(transition.after, None);
    }
  });
}

#[test]
fn expiry_stops_charging_at_the_logical_deadline() {
  block_on(async {
    let fixture = Fixture::new(START_MS);
    let server = &fixture.server;
    let mut a = session();
    login(server, &mut a, "alice");
    assert_eq!(
      run(
        server,
        &mut a,
        &[
          b"SET",
          b"exp",
          b"payload",
          b"PX",
          (MINUTE_MS).to_string().as_bytes()
        ]
      ),
      "+OK\r\n"
    );
    let created = a.take_storage_transition_li();
    let byte = created[0].after.expect("created").byte;
    let created_at = created[0].at_ms;

    fixture.advance(MINUTE_MS + 1);
    assert_eq!(run(server, &mut a, &[b"GET", b"exp"]), "$-1\r\n");
    // Reading an expired key queues deferred cleanup; a write to the same key
    // also observes the old expiry and reports its logical deadline.
    assert_eq!(run(server, &mut a, &[b"SET", b"exp", b"new"]), "+OK\r\n");
    let transition_li = a.take_storage_transition_li();
    let expired = transition_li
      .iter()
      .find(|transition| transition.before.is_some() && transition.after.is_none())
      .expect("expiry delete transition");
    assert_eq!(
      expired.before.expect("old holder").owner.user_id,
      Some(UserId::new(101))
    );
    assert_eq!(expired.before.expect("old bytes").byte, byte);
    assert_eq!(expired.at_ms, created_at + MINUTE_MS);
  });
}

#[test]
fn lua_merges_successful_effects_and_failed_calls_report_nothing() {
  block_on(async {
    let fixture = Fixture::new(START_MS);
    let server = &fixture.server;
    let mut a = session();
    login(server, &mut a, "alice");

    assert!(
      run(
        server,
        &mut a,
        &[b"EVAL", b"redis.call('SET', KEYS[1])", b"1", b"bad"]
      )
      .starts_with("-ERR")
    );
    let failed = a.take_storage_transition_li();
    assert!(failed.is_empty(), "failed script call: {failed:?}");

    assert_eq!(
      run(
        server,
        &mut a,
        &[
          b"EVAL",
          b"redis.call('SET', KEYS[1], 'a'); redis.call('SET', KEYS[2], 'x'); redis.call('SET', KEYS[1], 'b'); return 1",
          b"2",
          b"lua:a",
          b"lua:b"
        ]
      ),
      ":1\r\n"
    );
    let transition_li = a.take_storage_transition_li();
    let key_a: Vec<_> = transition_li
      .iter()
      .filter(|transition| {
        transition.before.is_none()
          && transition
            .after
            .is_some_and(|after| after.owner.user_id == Some(UserId::new(101)))
      })
      .collect();
    assert_eq!(transition_li.len(), 2, "{transition_li:?}");
    assert_eq!(key_a.len(), 2);
  });
}

#[test]
fn whole_database_delete_reports_every_owner_once() {
  block_on(async {
    let fixture = Fixture::new(START_MS);
    let server = &fixture.server;
    let mut a = session();
    let mut b = session();
    login(server, &mut a, "alice");
    login(server, &mut b, "bob");
    assert_eq!(run(server, &mut a, &[b"SET", b"k0", b"v0"]), "+OK\r\n");
    assert_eq!(run(server, &mut a, &[b"HSET", b"h0", b"f", b"v"]), ":1\r\n");
    assert_eq!(run(server, &mut a, &[b"SELECT", b"1"]), "+OK\r\n");
    assert_eq!(run(server, &mut a, &[b"SET", b"k1", b"v1"]), "+OK\r\n");
    let _ = a.take_storage_transition_li();
    let _ = b.take_storage_transition_li();

    assert_eq!(run(server, &mut b, &[b"FLUSHALL"]), "+OK\r\n");
    let flushed = b.take_storage_transition_li();
    assert!(flushed.len() >= 3, "all rows across databases: {flushed:?}");
    let db0 = flushed
      .iter()
      .filter(|transition| transition.before.is_some() && transition.after.is_none())
      .filter(|transition| transition.before.expect("row").owner.db_id == DatabaseId::new(0))
      .count();
    let db1 = flushed
      .iter()
      .filter(|transition| transition.before.is_some() && transition.after.is_none())
      .filter(|transition| transition.before.expect("row").owner.db_id == DatabaseId::new(1))
      .count();
    assert!(db0 >= 2, "database 0 rows: {flushed:?}");
    assert_eq!(db1, 1, "database 1 rows: {flushed:?}");
    for transition in &flushed {
      assert_eq!(
        transition.before.expect("row").owner.user_id,
        Some(UserId::new(101))
      );
      assert_eq!(transition.after, None);
    }
  });
}

#[test]
fn original_holder_is_billed_until_delete_and_zero_at_eleven() {
  block_on(async {
    let fixture = Fixture::new(START_MS);
    let server = &fixture.server;
    let mut a = session();
    let mut b = session();
    login(server, &mut a, "alice");
    login(server, &mut b, "bob");
    let (_sink, mut collector) = channel_with_id(8, 9, 7);

    assert_eq!(run(server, &mut a, &[b"SET", b"k", b"payload"]), "+OK\r\n");
    let created = collect(&mut collector, &mut a);
    let byte = created[0].after.expect("created").byte;
    fixture.advance(30 * MINUTE_MS);
    assert_eq!(run(server, &mut b, &[b"DEL", b"k"]), ":1\r\n");
    let deleted = collect(&mut collector, &mut b);
    assert_eq!(
      deleted[0].before.expect("row").owner.user_id,
      Some(UserId::new(101))
    );
    fixture.advance(30 * MINUTE_MS);
    assert_eq!(flush(&fixture, &mut collector), 1);

    let source = AbortSource::new();
    let budget = TimeoutBudget::empty();
    let abort = source.token();
    let alice = owner(7, 0, 101);
    let usage = fixture
      .usage
      .storage_usage(alice, period(10, 11, 0), budget, &abort)
      .await
      .expect("storage usage");
    assert_eq!(
      usage,
      StorageUsage {
        closing_byte: 0,
        byte_ms: u128::from(byte) * u128::from(HOUR_MS / 2),
      }
    );
    assert_eq!(
      fixture
        .usage
        .storage_usage(owner(7, 0, 102), period(10, 11, 0), budget, &abort)
        .await
        .expect("bob usage"),
      StorageUsage::default()
    );
  });
}

#[test]
fn month_boundary_carries_the_exact_balance() {
  block_on(async {
    let start = 743 * HOUR_MS;
    let fixture = Fixture::new(start);
    let server = &fixture.server;
    let mut a = session();
    login(server, &mut a, "alice");
    let (_sink, mut collector) = channel_with_id(8, 9, 7);
    let source = AbortSource::new();
    let budget = TimeoutBudget::empty();
    let abort = source.token();
    let alice = owner(7, 0, 101);

    assert_eq!(run(server, &mut a, &[b"SET", b"k", b"payload"]), "+OK\r\n");
    let created = collect(&mut collector, &mut a);
    let byte = created[0].after.expect("created").byte;
    fixture.advance(HOUR_MS);
    assert_eq!(flush(&fixture, &mut collector), 1);
    assert_eq!(
      fixture
        .usage
        .storage_usage(alice, period(743, 744, 0), budget, &abort)
        .await
        .expect("jan usage"),
      StorageUsage {
        closing_byte: byte,
        byte_ms: u128::from(byte) * u128::from(HOUR_MS),
      }
    );

    fixture.advance(HOUR_MS);
    assert_eq!(flush(&fixture, &mut collector), 0);
    let feb_open = fixture
      .usage
      .storage_usage(alice, period(744, 745, byte), budget, &abort)
      .await
      .expect("feb open usage");
    assert_eq!(feb_open.closing_byte, byte);
    assert_eq!(feb_open.byte_ms, u128::from(byte) * u128::from(HOUR_MS));

    fixture.advance(11 * HOUR_MS);
    assert_eq!(run(server, &mut a, &[b"DEL", b"k"]), ":1\r\n");
    collect(&mut collector, &mut a);
    fixture.advance(HOUR_MS);
    assert_eq!(flush(&fixture, &mut collector), 1);
    assert_eq!(
      fixture
        .usage
        .storage_usage(alice, period(744, 757, byte), budget, &abort)
        .await
        .expect("feb usage"),
      StorageUsage {
        closing_byte: 0,
        byte_ms: u128::from(byte) * u128::from(12 * HOUR_MS),
      }
    );
  });
}

#[test]
fn background_expiry_reports_the_logical_deadline() {
  block_on(async {
    let fixture = Fixture::new(START_MS);
    let server = &fixture.server;
    let mut a = session();
    login(server, &mut a, "alice");
    assert_eq!(
      run(
        server,
        &mut a,
        &[
          b"SET",
          b"exp",
          b"payload",
          b"PX",
          (MINUTE_MS).to_string().as_bytes()
        ]
      ),
      "+OK\r\n"
    );
    let created = a.take_storage_transition_li();
    let byte = created[0].after.expect("created").byte;
    fixture.advance(MINUTE_MS + 1);
    assert_eq!(run(server, &mut a, &[b"GET", b"exp"]), "$-1\r\n");
    let _ = fixture.server.drain_all_gc_report(16).await;
    let pending = fixture.server.take_storage_transition_pending();
    let expired = pending
      .iter()
      .find(|transition| transition.before.is_some() && transition.after.is_none())
      .expect("background expiry transition");
    assert_eq!(
      expired.before.expect("old holder").owner.user_id,
      Some(UserId::new(101))
    );
    assert_eq!(expired.before.expect("old bytes").byte, byte);
    assert_eq!(expired.at_ms, START_MS + MINUTE_MS);
  });
}

#[test]
fn exact_ring_receives_command_and_expiry_transitions() {
  block_on(async {
    let (fixture, rx) = Fixture::with_ring(START_MS);
    let server = &fixture.server;
    let mut a = session();
    login(server, &mut a, "alice");
    assert_eq!(run(server, &mut a, &[b"SET", b"k", b"v"]), "+OK\r\n");
    let batch = rx.try_recv().expect("command transition batch");
    assert_eq!(batch.len(), 1, "{batch:?}");
    assert_eq!(
      batch[0].after.expect("created").owner.user_id,
      Some(UserId::new(101))
    );
    assert_eq!(
      run(
        server,
        &mut a,
        &[
          b"SET",
          b"exp",
          b"payload",
          b"PX",
          (MINUTE_MS).to_string().as_bytes()
        ]
      ),
      "+OK\r\n"
    );
    let _ = rx.try_recv().expect("expiry create batch");
    fixture.advance(MINUTE_MS + 1);
    assert_eq!(run(server, &mut a, &[b"GET", b"exp"]), "$-1\r\n");
    let _ = fixture.server.drain_all_gc_report(16).await;
    let batch = rx.try_recv().expect("expiry delete batch");
    let expired = batch
      .iter()
      .find(|transition| transition.before.is_some() && transition.after.is_none())
      .expect("expiry delete transition");
    assert_eq!(expired.at_ms, START_MS + MINUTE_MS);
    assert_eq!(
      expired.before.expect("old holder").owner.user_id,
      Some(UserId::new(101))
    );
  });
}

#[test]
fn indexed_container_expiry_uses_the_logical_deadline_for_every_row() {
  block_on(async {
    let fixture = Fixture::new(START_MS);
    let server = &fixture.server;
    let mut a = session();
    login(server, &mut a, "alice");
    assert_eq!(
      run(
        server,
        &mut a,
        &[
          b"FT.CREATE",
          b"idx",
          b"PREFIX",
          b"1",
          b"doc:",
          b"SCHEMA",
          b"title",
          b"TEXT"
        ]
      ),
      "+OK\r\n"
    );
    assert_eq!(
      run(
        server,
        &mut a,
        &[b"HSET", b"doc:exp", b"title", b"hello", b"extra", b"value"]
      ),
      ":2\r\n"
    );
    assert_eq!(
      run(
        server,
        &mut a,
        &[b"PEXPIRE", b"doc:exp", MINUTE_MS.to_string().as_bytes()]
      ),
      ":1\r\n"
    );
    let _ = a.take_storage_transition_li();
    fixture.advance(MINUTE_MS + 1);
    assert_eq!(run(server, &mut a, &[b"GET", b"doc:exp"]), "$-1\r\n");
    let _ = fixture.server.drain_all_gc_report(16).await;
    let pending = fixture.server.take_storage_transition_pending();
    let deleted: Vec<_> = pending
      .into_iter()
      .filter(|transition| transition.before.is_some() && transition.after.is_none())
      .collect();
    assert!(
      deleted.len() >= 2,
      "metadata, members and index rows: {deleted:?}"
    );
    for transition in &deleted {
      assert_eq!(transition.at_ms, START_MS + MINUTE_MS, "{transition:?}");
      assert_eq!(
        transition.before.expect("row").owner.user_id,
        Some(UserId::new(101))
      );
    }
  });
}

mod lifecycle;
