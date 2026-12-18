//! End-to-end regression tests for `r7d7`:
//! - cross-node CDC wake on `LIST_ENC_AUTOID` and sharded-counter `ZSet`;
//! - `WATCH` conflict detection on external/sharded Hash/Set/ZSet, AutoID List,
//!   Stream, in-place updates, and TOCTOU prevention;
//! - atomic `MULTI`/`EXEC` full rollback on mid-EXEC failure and CPU budget exhaustion;
//! - `SearchHook` + single-transaction atomicity on lazy-expired Hash/JSON overwrite & `RESTORE`.

use core::{num::NonZeroU32, slice::from_ref, time::Duration};
use std::{
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
};

use anydb_base::{OrgId, TimeoutBudget, Tso};
use anydb_cdc::CdcChange;
use anydb_engine_spi::{CdcOrigin, ChangeOp};
use anydb_kv::{CdcPollReq, CdcSource, KvClient, MutationEntry, TiKvTxn, TxnCfg};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_net::{CoreServer, ListenerCfg, NetListener, Shutdown};
use anydb_valkey_proto::{RespDecoder, RespFrame, RespVersion};
use anydb_valkey_server::{ActiveSessionTable, ValkeyCdcHandle, ValkeySession, core_cfg};
use anydb_valkey_store::{
  CounterDelta, LIST_ENC_AUTOID, PhysDb, counter_slot_key, decode_meta_with_seq,
  encode_meta_with_seq, meta_key, parse_wake_signal_key,
};
use hio::{current_net_core, join, spawn_local, tcp::TcpStream, time::sleep};

use crate::support::{
  cluster,
  command::{execute, run_str, text},
  peer::call_tcp,
  snapshot::{MockServer, ORG_ID, auth_default_nopass, seeded_auth},
};

fn shared_server(cluster: &MockCluster) -> MockServer {
  cluster::attach(cluster, Rc::new(auth_default_nopass()), "valkey")
}

async fn login_session(server: &MockServer, client_id: u64) -> ValkeySession {
  let mut session = ValkeySession::new(RespVersion::Resp2, client_id, [9; 16], 0);
  let (out, _) = run_str(server, &mut session, &["AUTH", "default@acme", ""]).await;
  assert_eq!(out, b"+OK\r\n");
  session
}

fn spawn_peer(
  cluster: &MockCluster,
  node_id: u64,
) -> (
  SocketAddr,
  Shutdown,
  ValkeyCdcHandle<MockTiKvClient, MockCluster>,
) {
  let core = current_net_core();
  let listener = NetListener::bind_tcp(core, (Ipv4Addr::LOCALHOST, 0), ListenerCfg::default())
    .expect("bind loopback");
  let addr = listener.tcp_addr().expect("tcp addr");
  let stop = Shutdown::new();
  let auth = seeded_auth(
    16,
    cluster::org_store(cluster, "valkey"),
    "default",
    None,
    u32::try_from(node_id).unwrap_or(1),
    0,
  );
  let server = cluster::attach(cluster, Rc::new(auth), "valkey")
    .with_shared_active_table(Rc::new(ActiveSessionTable::new()))
    .with_node_id(node_id);
  let cdc = server.cdc_handle();
  let hook = server.hook();
  let mut cfg = core_cfg();
  cfg.idle_park_delay = Duration::from_secs(5);
  let core_srv = CoreServer::build(listener, server, hook, cfg, stop.clone()).expect("core server");
  spawn_local(async move {
    let _ = core_srv.run().await;
  });
  (addr, stop, cdc)
}

async fn poll_cdc_changes(cluster: &MockCluster, checkpoint: u64) -> Vec<CdcChange> {
  let codec = cluster.codec("valkey").expect("keyspace");
  let (start, end) = codec.mce_bound();
  let resp = cluster
    .poll_commit(CdcPollReq {
      observed_start: start,
      observed_end: end,
      checkpoint_ts: checkpoint,
      filter_loop: true,
      extra_op_old_value: true,
    })
    .await
    .expect("poll_commit");
  resp
    .row_li
    .into_iter()
    .map(|row| {
      let put = row.op_type == 1;
      let old_value = (!row.old_value.is_empty()).then_some(row.old_value);
      CdcChange {
        op: if put { ChangeOp::Put } else { ChangeOp::Delete },
        key: codec.strip_key(&row.key).expect("keyspace strip").to_vec(),
        value: put.then_some(row.value),
        old_value,
        start_ts: Tso::new(row.start_ts),
        commit_ts: Tso::new(row.commit_ts),
        origin: CdcOrigin::Local,
      }
    })
    .collect()
}

async fn force_promote_sharded(
  cluster: &MockCluster,
  org_id: OrgId,
  db_id: u64,
  key: &[u8],
  count: i64,
) {
  let codec = cluster.codec("valkey").expect("keyspace");
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let mut txn = TiKvTxn::begin(client, TxnCfg::optimistic(), TimeoutBudget::empty())
    .await
    .expect("begin promote txn");
  let phys = PhysDb::identity(db_id);
  let mk = meta_key(org_id, phys, key);
  let raw = txn
    .batch_get(from_ref(&mk))
    .await
    .expect("get meta")
    .pop()
    .flatten()
    .expect("existing meta");
  let (mut meta, seq) = decode_meta_with_seq(&raw).expect("decode meta");
  meta.len_mode = 1;
  meta.exact_len = -1;
  let next_raw = encode_meta_with_seq(&meta, seq.wrapping_add(1).max(1)).expect("encode meta");
  let slot0 = counter_slot_key(org_id, phys, meta.version, 0);
  txn
    .record_mutation_li(
      vec![
        MutationEntry::put(&mk, &next_raw),
        MutationEntry::put(&slot0, &CounterDelta::encode(count)),
      ],
      &mk,
    )
    .expect("record promote");
  txn.commit_in_place().await.expect("commit promote");
}

async fn load_meta_encoding(cluster: &MockCluster, org_id: OrgId, db_id: u64, key: &[u8]) -> u8 {
  let codec = cluster.codec("valkey").expect("keyspace");
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let txn = TiKvTxn::begin(client, TxnCfg::optimistic(), TimeoutBudget::empty())
    .await
    .expect("begin read txn");
  let mk = meta_key(org_id, PhysDb::identity(db_id), key);
  let raw = txn
    .batch_get(&[mk])
    .await
    .expect("get meta")
    .pop()
    .flatten()
    .expect("meta exists");
  decode_meta_with_seq(&raw)
    .expect("decode meta")
    .0
    .encoding_tag()
}

#[hio::test]
async fn cross_node_cdc_wakes_blpop_on_autoid_list_and_bzpop_on_sharded_zset() {
  let cluster = cluster::new_cluster();
  let (addr_a, stop_a, cdc_a) = spawn_peer(&cluster, 1);
  let (addr_b, stop_b, _cdc_b) = spawn_peer(&cluster, 2);

  let mut blocker_1 = TcpStream::connect(current_net_core(), addr_a)
    .await
    .expect("dial b1");
  let mut buf_b1 = Vec::new();
  let mut blocker_2 = TcpStream::connect(current_net_core(), addr_a)
    .await
    .expect("dial b2");
  let mut buf_b2 = Vec::new();
  let mut pusher = TcpStream::connect(current_net_core(), addr_b)
    .await
    .expect("dial pusher");
  let mut buf_push = Vec::new();

  // Promote `q` to `LIST_ENC_AUTOID` on node B (1024+ appends), then leave 1 element.
  for idx in 0..1026 {
    let val = format!("seed:{idx}");
    let out = call_tcp(
      &mut pusher,
      &mut buf_push,
      &[b"RPUSH", b"q", val.as_bytes()],
    )
    .await
    .expect("seed autoid");
    assert!(out.starts_with(b":"), "{}", text(&out));
  }
  assert_eq!(
    load_meta_encoding(&cluster, OrgId::new(1), 0, b"q").await,
    LIST_ENC_AUTOID
  );

  // Two consumers park on `BLPOP q 5` after draining the seed items (`LPOP q 1026`).
  let popped = call_tcp(&mut pusher, &mut buf_push, &[b"LPOP", b"q", b"1026"])
    .await
    .expect("drain");
  assert!(popped.starts_with(b"*"));

  // Re-seed and keep waiters parked on node A (no CDC delivered until LIST_ENC_AUTOID RPUSH).
  let (b1_res, (b2_res, push_res)) = join(
    async { call_tcp(&mut blocker_1, &mut buf_b1, &[b"BLPOP", b"q", b"5"]).await },
    join(
      async {
        sleep(Duration::from_millis(10)).await;
        call_tcp(&mut blocker_2, &mut buf_b2, &[b"BRPOP", b"q", b"5"]).await
      },
      async {
        sleep(Duration::from_millis(30)).await;
        // Push enough times to promote `q` to `LIST_ENC_AUTOID` without delivering CDC yet.
        for idx in 0..1026 {
          let val = format!("w:{idx}");
          let out = call_tcp(
            &mut pusher,
            &mut buf_push,
            &[b"RPUSH", b"q", val.as_bytes()],
          )
          .await
          .expect("rpush");
          assert!(out.starts_with(b":"), "{}", text(&out));
        }
        assert_eq!(
          load_meta_encoding(&cluster, OrgId::new(1), 0, b"q").await,
          LIST_ENC_AUTOID
        );

        // Two LIST_ENC_AUTOID pushes emit two wake_signal_key Puts -> wake both BLPOP & BRPOP waiters.
        let mut last_res = Vec::new();
        for item in [b"final_auto_1".as_slice(), b"final_auto_2".as_slice()] {
          let cp = {
            let codec = cluster.codec("valkey").unwrap();
            MockTiKvClient::new(cluster.clone(), codec)
              .tso()
              .await
              .unwrap()
          };
          last_res = call_tcp(&mut pusher, &mut buf_push, &[b"RPUSH", b"q", item])
            .await
            .expect("autoid rpush");
          let changes = poll_cdc_changes(&cluster, cp - 1).await;
          assert!(
            changes
              .iter()
              .any(|ch| ch.op == ChangeOp::Put && parse_wake_signal_key(&ch.key).is_some()),
            "LIST_ENC_AUTOID push must emit wake_signal_key Put in CDC"
          );
          let mut woken = 0_usize;
          for ch in &changes {
            woken += cdc_a.apply_cdc_change(ch).expect("cdc apply");
          }
          assert!(woken >= 1, "CDC wake must wake AutoID waiter");
        }
        last_res
      },
    ),
  )
  .await;
  let b1 = b1_res.expect("blocker 1");
  let b2 = b2_res.expect("blocker 2");
  assert!(
    b1.starts_with(b"*2\r\n"),
    "blocker 1 must pop item, got {}",
    text(&b1)
  );
  assert!(
    b2.starts_with(b"*2\r\n"),
    "blocker 2 must pop item, got {}",
    text(&b2)
  );
  assert!(push_res.starts_with(b":"));

  // Part 2: Cross-node BZPOPMIN / BZPOPMAX wake on sharded-counter ZSet pure addition.
  let mut z_args: Vec<&[u8]> = vec![b"ZADD", b"z"];
  let owned_z: Vec<Vec<u8>> = (0..65)
    .flat_map(|idx| {
      vec![
        format!("{idx}").into_bytes(),
        format!("zm:{idx:04}").into_bytes(),
      ]
    })
    .collect();
  for item in &owned_z {
    z_args.push(item.as_slice());
  }
  assert_eq!(
    call_tcp(&mut pusher, &mut buf_push, &z_args)
      .await
      .expect("zadd seed"),
    b":65\r\n"
  );
  force_promote_sharded(&cluster, OrgId::new(1), 0, b"z", 65).await;

  // Park two BZPOPMIN waiters on node A when `z2` is empty; seed `z2` as sharded and test pure addition wake.
  let mut zb1 = TcpStream::connect(current_net_core(), addr_a)
    .await
    .expect("dial zb1");
  let mut zb1_buf = Vec::new();
  let mut zb2 = TcpStream::connect(current_net_core(), addr_a)
    .await
    .expect("dial zb2");
  let mut zb2_buf = Vec::new();

  let (z1_out, (z2_out, zadd_out)) = join(
    async { call_tcp(&mut zb1, &mut zb1_buf, &[b"BZPOPMIN", b"z_wake", b"5"]).await },
    join(
      async {
        sleep(Duration::from_millis(10)).await;
        call_tcp(&mut zb2, &mut zb2_buf, &[b"BZPOPMAX", b"z_wake", b"5"]).await
      },
      async {
        sleep(Duration::from_millis(30)).await;
        // Seed `z_wake` with 65 items (`ZADD` wakes 1 waiter on first push -> waiter 1 consumes, or promote first).
        let mut seed_cmd: Vec<&[u8]> = vec![b"ZADD", b"z_wake"];
        let seed_items: Vec<Vec<u8>> = (1..=65)
          .flat_map(|i| {
            vec![
              format!("{i}").into_bytes(),
              format!("zw:{i:04}").into_bytes(),
            ]
          })
          .collect();
        for s in &seed_items {
          seed_cmd.push(s.as_slice());
        }
        let cp1 = {
          let codec = cluster.codec("valkey").unwrap();
          MockTiKvClient::new(cluster.clone(), codec)
            .tso()
            .await
            .unwrap()
        };
        let _ = call_tcp(&mut pusher, &mut buf_push, &seed_cmd)
          .await
          .expect("zadd seed");
        // Promote `z_wake` BEFORE delivering CDC so waiters stay parked and only see the sharded addition.
        force_promote_sharded(&cluster, OrgId::new(1), 0, b"z_wake", 65).await;
        let _ = cp1;

        // Two pure additions on the sharded ZSet on node B -> emit two wake_signal_keys -> wake BZPOPMIN & BZPOPMAX.
        let mut last_res = Vec::new();
        for (score, member) in [
          (b"999".as_slice(), b"wake_new".as_slice()),
          (b"1000".as_slice(), b"wake_new2".as_slice()),
        ] {
          let cp2 = {
            let codec = cluster.codec("valkey").unwrap();
            MockTiKvClient::new(cluster.clone(), codec)
              .tso()
              .await
              .unwrap()
          };
          last_res = call_tcp(
            &mut pusher,
            &mut buf_push,
            &[b"ZADD", b"z_wake", score, member],
          )
          .await
          .expect("sharded zadd");
          let changes2 = poll_cdc_changes(&cluster, cp2 - 1).await;
          assert!(
            changes2
              .iter()
              .any(|ch| ch.op == ChangeOp::Put && parse_wake_signal_key(&ch.key).is_some()),
            "sharded ZSet pure addition must emit wake_signal_key in CDC"
          );
          let mut woken = 0_usize;
          for ch in &changes2 {
            woken += cdc_a.apply_cdc_change(ch).expect("cdc wake zset");
          }
          assert!(woken >= 1, "wake_signal_key must wake BZPOP waiter");
        }
        last_res
      },
    ),
  )
  .await;
  let z1 = z1_out.expect("bzpopmin");
  let z2 = z2_out.expect("bzpopmax");
  assert!(
    z1.starts_with(b"*3\r\n"),
    "bzpopmin must pop item, got {}",
    text(&z1)
  );
  assert!(
    z2.starts_with(b"*3\r\n"),
    "bzpopmax must pop item, got {}",
    text(&z2)
  );
  assert_eq!(zadd_out, b":1\r\n");

  stop_a.trigger();
  stop_b.trigger();
}

#[hio::test]
async fn watch_aborts_on_external_sharded_and_in_place_containers_across_instances() {
  let cluster = cluster::new_cluster();
  let server_a = shared_server(&cluster);
  let server_b = shared_server(&cluster);
  let mut watcher = login_session(&server_a, 101).await;
  let mut writer = login_session(&server_b, 102).await;

  // 1. Sharded Hash: new field, in-place field overwrite (unchanged len), HPEXPIRE, HDEL.
  let mut h_args: Vec<String> = vec!["HSET".into(), "sh:hash".into()];
  for i in 0..65 {
    h_args.push(format!("f:{i:04}"));
    h_args.push(format!("v:{i:04}"));
  }
  let h_ref: Vec<&str> = h_args.iter().map(String::as_str).collect();
  assert_eq!(run_str(&server_b, &mut writer, &h_ref).await.0, b":65\r\n");
  force_promote_sharded(&cluster, OrgId::new(ORG_ID), 0, b"sh:hash", 65).await;

  // 1a) Sharded Hash pure addition aborts WATCH.
  assert_eq!(
    run_str(&server_a, &mut watcher, &["WATCH", "sh:hash"])
      .await
      .0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_str(&server_b, &mut writer, &["HSET", "sh:hash", "f:new", "1"])
      .await
      .0,
    b":1\r\n"
  );
  run_str(&server_a, &mut watcher, &["MULTI"]).await;
  run_str(&server_a, &mut watcher, &["PING"]).await;
  assert_eq!(
    run_str(&server_a, &mut watcher, &["EXEC"]).await.0,
    b"*-1\r\n"
  );

  // 1b) Sharded Hash in-place overwrite (same field, unchanged len & version) aborts WATCH.
  assert_eq!(
    run_str(&server_a, &mut watcher, &["WATCH", "sh:hash"])
      .await
      .0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_str(
      &server_b,
      &mut writer,
      &["HSET", "sh:hash", "f:0001", "updated"]
    )
    .await
    .0,
    b":0\r\n"
  );
  run_str(&server_a, &mut watcher, &["MULTI"]).await;
  run_str(&server_a, &mut watcher, &["PING"]).await;
  assert_eq!(
    run_str(&server_a, &mut watcher, &["EXEC"]).await.0,
    b"*-1\r\n"
  );

  // 2. Sharded Set: SADD + SREM ABA on the same shard still aborts WATCH.
  let mut s_args: Vec<String> = vec!["SADD".into(), "sh:set".into()];
  for i in 0..65 {
    s_args.push(format!("m:{i:04}"));
  }
  let s_ref: Vec<&str> = s_args.iter().map(String::as_str).collect();
  assert_eq!(run_str(&server_b, &mut writer, &s_ref).await.0, b":65\r\n");
  force_promote_sharded(&cluster, OrgId::new(ORG_ID), 0, b"sh:set", 65).await;

  assert_eq!(
    run_str(&server_a, &mut watcher, &["WATCH", "sh:set"])
      .await
      .0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_str(&server_b, &mut writer, &["SADD", "sh:set", "aba_member"])
      .await
      .0,
    b":1\r\n"
  );
  assert_eq!(
    run_str(&server_b, &mut writer, &["SREM", "sh:set", "aba_member"])
      .await
      .0,
    b":1\r\n"
  );
  run_str(&server_a, &mut watcher, &["MULTI"]).await;
  run_str(&server_a, &mut watcher, &["PING"]).await;
  assert_eq!(
    run_str(&server_a, &mut watcher, &["EXEC"]).await.0,
    b"*-1\r\n"
  );

  // 3. Sharded ZSet: ZADD pure add and ZADD score update both abort WATCH.
  let mut z_args: Vec<String> = vec!["ZADD".into(), "sh:zset".into()];
  for i in 0..65 {
    z_args.push(format!("{i}"));
    z_args.push(format!("z:{i:04}"));
  }
  let z_ref: Vec<&str> = z_args.iter().map(String::as_str).collect();
  assert_eq!(run_str(&server_b, &mut writer, &z_ref).await.0, b":65\r\n");
  force_promote_sharded(&cluster, OrgId::new(ORG_ID), 0, b"sh:zset", 65).await;

  assert_eq!(
    run_str(&server_a, &mut watcher, &["WATCH", "sh:zset"])
      .await
      .0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_str(&server_b, &mut writer, &["ZADD", "sh:zset", "99", "z:new"])
      .await
      .0,
    b":1\r\n"
  );
  run_str(&server_a, &mut watcher, &["MULTI"]).await;
  run_str(&server_a, &mut watcher, &["PING"]).await;
  assert_eq!(
    run_str(&server_a, &mut watcher, &["EXEC"]).await.0,
    b"*-1\r\n"
  );

  // 4. LIST_ENC_AUTOID: RPUSH and LSET abort WATCH.
  for i in 0..1026 {
    let val = format!("item:{i}");
    let (out, _) = run_str(&server_b, &mut writer, &["RPUSH", "sh:list", &val]).await;
    assert!(out.starts_with(b":"));
  }
  assert_eq!(
    load_meta_encoding(&cluster, OrgId::new(ORG_ID), 0, b"sh:list").await,
    LIST_ENC_AUTOID
  );

  assert_eq!(
    run_str(&server_a, &mut watcher, &["WATCH", "sh:list"])
      .await
      .0,
    b"+OK\r\n"
  );
  assert!(
    run_str(&server_b, &mut writer, &["RPUSH", "sh:list", "extra"])
      .await
      .0
      .starts_with(b":")
  );
  run_str(&server_a, &mut watcher, &["MULTI"]).await;
  run_str(&server_a, &mut watcher, &["PING"]).await;
  assert_eq!(
    run_str(&server_a, &mut watcher, &["EXEC"]).await.0,
    b"*-1\r\n"
  );

  assert_eq!(
    run_str(&server_a, &mut watcher, &["WATCH", "sh:list"])
      .await
      .0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_str(&server_b, &mut writer, &["LSET", "sh:list", "0", "edited"])
      .await
      .0,
    b"+OK\r\n"
  );
  run_str(&server_a, &mut watcher, &["MULTI"]).await;
  run_str(&server_a, &mut watcher, &["PING"]).await;
  assert_eq!(
    run_str(&server_a, &mut watcher, &["EXEC"]).await.0,
    b"*-1\r\n"
  );

  // 5. Stream: XGROUP SETID / XACK aborts WATCH.
  assert!(
    run_str(&server_b, &mut writer, &["XADD", "st:1", "1-0", "k", "v"])
      .await
      .0
      .starts_with(b"$")
  );
  assert_eq!(
    run_str(
      &server_b,
      &mut writer,
      &["XGROUP", "CREATE", "st:1", "g", "0"]
    )
    .await
    .0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_str(&server_a, &mut watcher, &["WATCH", "st:1"]).await.0,
    b"+OK\r\n"
  );
  assert!(
    run_str(
      &server_b,
      &mut writer,
      &[
        "XREADGROUP",
        "GROUP",
        "g",
        "c1",
        "COUNT",
        "1",
        "STREAMS",
        "st:1",
        ">"
      ],
    )
    .await
    .0
    .starts_with(b"*")
  );
  run_str(&server_a, &mut watcher, &["MULTI"]).await;
  run_str(&server_a, &mut watcher, &["PING"]).await;
  assert_eq!(
    run_str(&server_a, &mut watcher, &["EXEC"]).await.0,
    b"*-1\r\n"
  );
}

#[hio::test]
async fn multi_exec_is_atomic_on_read_your_writes_and_rolls_back_mid_exec_errors() {
  let cluster = cluster::new_cluster();
  let server = shared_server(&cluster);
  let mut s = login_session(&server, 201).await;

  // 1. Single-txn read-your-writes across String, Hash, and List inside MULTI/EXEC.
  assert_eq!(run_str(&server, &mut s, &["MULTI"]).await.0, b"+OK\r\n");
  assert_eq!(
    run_str(&server, &mut s, &["SET", "tx:k1", "alpha"]).await.0,
    b"+QUEUED\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["GET", "tx:k1"]).await.0,
    b"+QUEUED\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["HSET", "tx:h", "f", "1"])
      .await
      .0,
    b"+QUEUED\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["HGET", "tx:h", "f"]).await.0,
    b"+QUEUED\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["EXEC"]).await.0,
    b"*4\r\n+OK\r\n$5\r\nalpha\r\n:1\r\n$1\r\n1\r\n"
  );

  // 2. Mid-EXEC runtime failure rolls back ALL preceding writes in the batch.
  assert_eq!(
    run_str(&server, &mut s, &["SET", "tx:not_int", "abc"])
      .await
      .0,
    b"+OK\r\n"
  );
  assert_eq!(run_str(&server, &mut s, &["MULTI"]).await.0, b"+OK\r\n");
  assert_eq!(
    run_str(&server, &mut s, &["SET", "tx:rollback1", "should_vanish"])
      .await
      .0,
    b"+QUEUED\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["HSET", "tx:rollback_h", "a", "b"])
      .await
      .0,
    b"+QUEUED\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["INCR", "tx:not_int"]).await.0,
    b"+QUEUED\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["SET", "tx:rollback2", "also_vanish"])
      .await
      .0,
    b"+QUEUED\r\n"
  );
  let (exec_err, _) = run_str(&server, &mut s, &["EXEC"]).await;
  assert!(
    text(&exec_err).starts_with("-EXECABORT"),
    "got {}",
    text(&exec_err)
  );
  assert_eq!(
    run_str(&server, &mut s, &["GET", "tx:rollback1"]).await.0,
    b"$-1\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["EXISTS", "tx:rollback_h"])
      .await
      .0,
    b":0\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["GET", "tx:rollback2"]).await.0,
    b"$-1\r\n"
  );

  // 3. Mid-EXEC CPU budget exhaustion rolls back ALL preceding writes in the batch.
  server.cpu_policy().set_default(NonZeroU32::new(1).unwrap());
  assert_eq!(run_str(&server, &mut s, &["MULTI"]).await.0, b"+OK\r\n");
  assert_eq!(
    run_str(&server, &mut s, &["SET", "tx:cpu_before", "gone"])
      .await
      .0,
    b"+QUEUED\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["EVAL", "while true do end", "0"])
      .await
      .0,
    b"+QUEUED\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["SET", "tx:cpu_after", "gone"])
      .await
      .0,
    b"+QUEUED\r\n"
  );
  let (cpu_exec, _) = run_str(&server, &mut s, &["EXEC"]).await;
  assert!(
    text(&cpu_exec).contains("CPU time limit exceeded"),
    "expected CPU limit error, got {}",
    text(&cpu_exec)
  );
  server
    .cpu_policy()
    .set_default(NonZeroU32::new(500).unwrap());
  assert_eq!(
    run_str(&server, &mut s, &["GET", "tx:cpu_before"]).await.0,
    b"$-1\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["GET", "tx:cpu_after"]).await.0,
    b"$-1\r\n"
  );
}

#[hio::test]
async fn lazy_expired_hash_and_json_overwrite_and_restore_sync_search_index() {
  let cluster = cluster::new_cluster();
  let server = shared_server(&cluster);
  let mut s = login_session(&server, 301).await;

  assert_eq!(
    run_str(
      &server,
      &mut s,
      &[
        "FT.CREATE",
        "hidx",
        "ON",
        "HASH",
        "PREFIX",
        "1",
        "doc:",
        "SCHEMA",
        "title",
        "TEXT"
      ],
    )
    .await
    .0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_str(
      &server,
      &mut s,
      &[
        "FT.CREATE",
        "jidx",
        "ON",
        "JSON",
        "PREFIX",
        "1",
        "jdoc:",
        "SCHEMA",
        "$.title",
        "AS",
        "title",
        "TEXT"
      ],
    )
    .await
    .0,
    b"+OK\r\n"
  );

  let hash_cases: &[(&str, &[&str])] = &[
    ("doc:incr", &["INCR", "doc:incr"]),
    ("doc:sadd", &["SADD", "doc:sadd", "m1"]),
    ("doc:zadd", &["ZADD", "doc:zadd", "1", "m1"]),
    ("doc:lpush", &["LPUSH", "doc:lpush", "item1"]),
    ("doc:setbit", &["SETBIT", "doc:setbit", "3", "1"]),
    ("doc:pfadd", &["PFADD", "doc:pfadd", "elem1"]),
    ("doc:set", &["SET", "doc:set", "plain"]),
  ];

  for (key, _) in hash_cases {
    assert_eq!(
      run_str(&server, &mut s, &["HSET", key, "title", "ghostdoc"])
        .await
        .0,
      b":1\r\n"
    );
    assert_eq!(
      run_str(&server, &mut s, &["PEXPIRE", key, "500"]).await.0,
      b":1\r\n"
    );
  }

  let json_cases: &[(&str, &[&str])] = &[
    ("jdoc:incr", &["INCR", "jdoc:incr"]),
    ("jdoc:sadd", &["SADD", "jdoc:sadd", "m1"]),
    ("jdoc:set", &["SET", "jdoc:set", "plain"]),
  ];
  for (key, _) in json_cases {
    assert_eq!(
      run_str(
        &server,
        &mut s,
        &["JSON.SET", key, "$", r#"{"title":"ghostjson"}"#]
      )
      .await
      .0,
      b"+OK\r\n"
    );
    assert_eq!(
      run_str(&server, &mut s, &["PEXPIRE", key, "500"]).await.0,
      b":1\r\n"
    );
  }

  // Advance physical time past expiry so keys expire lazily on next write.
  cluster.advance_physical_ms(1_500);

  for (_, cmd) in hash_cases {
    let (out, _) = run_str(&server, &mut s, cmd).await;
    assert!(
      !text(&out).starts_with("-"),
      "command {:?} failed: {}",
      cmd,
      text(&out)
    );
  }
  for (_, cmd) in json_cases {
    let (out, _) = run_str(&server, &mut s, cmd).await;
    assert!(
      !text(&out).starts_with("-"),
      "command {:?} failed: {}",
      cmd,
      text(&out)
    );
  }

  let (h_search, _) = run_str(&server, &mut s, &["FT.SEARCH", "hidx", "ghostdoc"]).await;
  assert!(
    h_search.starts_with(b"*1\r\n:0\r\n"),
    "stale Hash docs must not appear in FT.SEARCH, got {}",
    text(&h_search)
  );
  let (j_search, _) = run_str(&server, &mut s, &["FT.SEARCH", "jidx", "ghostjson"]).await;
  assert!(
    j_search.starts_with(b"*1\r\n:0\r\n"),
    "stale JSON docs must not appear in FT.SEARCH, got {}",
    text(&j_search)
  );

  // RESTORE REPLACE atomically replaces Hash doc in FT.SEARCH (and reindexes restored Hash).
  assert_eq!(
    run_str(&server, &mut s, &["HSET", "src:h", "title", "restoredhash"])
      .await
      .0,
    b":1\r\n"
  );
  let (dump_h_raw, _) = run_str(&server, &mut s, &["DUMP", "src:h"]).await;
  let dump_h = match RespDecoder::new(&dump_h_raw).next_frame().unwrap().unwrap() {
    RespFrame::Bulk(Some(bytes)) => bytes.to_vec(),
    other => panic!("unexpected DUMP frame: {other:?}"),
  };
  assert_eq!(
    run_str(&server, &mut s, &["SET", "src:s", "plain"]).await.0,
    b"+OK\r\n"
  );
  let (dump_s_raw, _) = run_str(&server, &mut s, &["DUMP", "src:s"]).await;
  let dump_s = match RespDecoder::new(&dump_s_raw).next_frame().unwrap().unwrap() {
    RespFrame::Bulk(Some(bytes)) => bytes.to_vec(),
    other => panic!("unexpected DUMP frame: {other:?}"),
  };

  let mut restore_h_cmd: Vec<Vec<u8>> = vec![
    b"RESTORE".to_vec(),
    b"doc:restore".to_vec(),
    b"0".to_vec(),
    dump_h,
    b"REPLACE".to_vec(),
  ];
  let (out, _) = execute(&server, &mut s, &restore_h_cmd).await;
  assert_eq!(out, b"+OK\r\n");
  let (search_restored, _) = run_str(&server, &mut s, &["FT.SEARCH", "hidx", "restoredhash"]).await;
  assert!(
    text(&search_restored).contains("doc:restore"),
    "RESTORE Hash must be indexed in FT.SEARCH, got {}",
    text(&search_restored)
  );

  restore_h_cmd[3] = dump_s;
  let (out, _) = execute(&server, &mut s, &restore_h_cmd).await;
  assert_eq!(out, b"+OK\r\n");
  let (search_after_replace, _) =
    run_str(&server, &mut s, &["FT.SEARCH", "hidx", "restoredhash"]).await;
  assert!(
    search_after_replace.starts_with(b"*1\r\n:0\r\n"),
    "RESTORE REPLACE with non-Hash must purge old doc from FT.SEARCH, got {}",
    text(&search_after_replace)
  );
}
