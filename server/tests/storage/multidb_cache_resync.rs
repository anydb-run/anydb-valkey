//! Cache invalidation on feed reconnect and concurrent map resolution.
//!
//! A reconnect drops every cached binding and engine in place, so a rotation
//! row the feed skipped is never trusted again and a parked consumer is woken.
//! A concurrent invalidation must also survive an in-flight `ensure_db`, which
//! clears the map cache instead of swapping a snapshot back over it.

use core::time::Duration;
use std::rc::Rc;

use anydb_base::OrgId;
use anydb_kv_mock::MockCluster;
use anydb_valkey_proto::{RespDecoder, RespFrame, RespVersion};
use anydb_valkey_server::ValkeySession;
use anydb_valkey_store::{DB_MAP_VALUE_LEN, db_map_key};
use hio::{join, time::sleep};

use crate::support::{
  block_on,
  change::put_change,
  cluster,
  command::run_cmd,
  snapshot::{MockServer, ORG, seeded_auth},
};

fn attach(cluster: &MockCluster, node_id: u64) -> MockServer {
  let auth = seeded_auth(
    16,
    cluster::org_store(cluster, "valkey"),
    ORG,
    None,
    u32::try_from(node_id).unwrap_or(1),
    0,
  );
  cluster::attach(cluster, Rc::new(auth), "valkey")
}

async fn login(server: &MockServer, client_id: u64) -> ValkeySession {
  let mut session = ValkeySession::new(RespVersion::Resp2, client_id, [7; 16], 0);
  let (out, _) = run_cmd(server, &mut session, &[b"AUTH", b"default@acme", b""]).await;
  assert_eq!(out, b"+OK\r\n");
  session
}

fn bulk(raw: &[u8]) -> RespFrame<'_> {
  let mut decoder = RespDecoder::new(raw);
  decoder
    .next_frame()
    .expect("valid resp frame")
    .expect("complete resp frame")
}

async fn select(server: &MockServer, session: &mut ValkeySession, db: &[u8]) {
  let (out, _) = run_cmd(server, session, &[b"SELECT", db]).await;
  assert_eq!(out, b"+OK\r\n");
}

#[hio::test]
async fn mark_resync_drops_every_cached_engine() {
  let cluster = cluster::new_cluster();
  let peer_a = attach(&cluster, 1);
  let peer_b = attach(&cluster, 2);
  let mut a = login(&peer_a, 1).await;
  let mut b = login(&peer_b, 2).await;

  select(&peer_a, &mut a, b"2").await;
  assert_eq!(
    run_cmd(&peer_a, &mut a, &[b"SET", b"k", b"v"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(
      &peer_a,
      &mut a,
      &[b"JSON.SET", b"jd:1", b"$", br#"{"f":"x"}"#]
    )
    .await
    .0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(
      &peer_a,
      &mut a,
      &[
        b"FT.CREATE",
        b"jidx",
        b"ON",
        b"JSON",
        b"PREFIX",
        b"1",
        b"jd:",
        b"SCHEMA",
        b"$.f",
        b"AS",
        b"f",
        b"TEXT",
      ],
    )
    .await
    .0,
    b"+OK\r\n"
  );
  select(&peer_b, &mut b, b"2").await;
  assert_eq!(run_cmd(&peer_b, &mut b, &[b"FLUSHDB"]).await.0, b"+OK\r\n");

  // The skipped CDC row leaves peer A reading the retired physical range.
  let (out, _) = run_cmd(&peer_a, &mut a, &[b"GET", b"k"]).await;
  assert_eq!(bulk(&out), RespFrame::Bulk(Some(b"v")));
  peer_a.cdc_handle().mark_resync();

  let (out, _) = run_cmd(&peer_a, &mut a, &[b"GET", b"k"]).await;
  assert_eq!(bulk(&out), RespFrame::Bulk(None));
  let (out, _) = run_cmd(&peer_a, &mut a, &[b"JSON.GET", b"jd:1", b"$"]).await;
  assert_eq!(bulk(&out), RespFrame::Bulk(None));
  let (out, _) = run_cmd(&peer_a, &mut a, &[b"FT._LIST"]).await;
  assert_eq!(out, b"*0\r\n");
}

#[hio::test]
async fn mark_resync_wakes_a_blocked_consumer() {
  let cluster = cluster::new_cluster();
  let peer_a = attach(&cluster, 1);
  let peer_b = attach(&cluster, 2);
  let mut blocked = login(&peer_a, 1).await;
  let mut producer = login(&peer_b, 2).await;
  let cdc = peer_a.cdc_handle();

  let (block_out, push_out) = block_on(join(
    run_cmd(&peer_a, &mut blocked, &[b"BLPOP", b"q", b"0"]),
    async {
      sleep(Duration::from_millis(10)).await;
      let push = run_cmd(&peer_b, &mut producer, &[b"RPUSH", b"q", b"item"]).await;
      // The append committed but no feed row woke the parked consumer, so the
      // reconnect wake is what lets it observe the new list element.
      cdc.mark_resync();
      push
    },
  ));
  assert_eq!(push_out.0, b":1\r\n");
  assert_eq!(block_out.0, b"*2\r\n$1\r\nq\r\n$4\r\nitem\r\n");
}

#[hio::test]
async fn concurrent_invalidate_is_not_resurrected_by_ensure_db() {
  let cluster = cluster::new_cluster();
  let peer_a = attach(&cluster, 1);
  let peer_b = attach(&cluster, 2);
  let mut a = login(&peer_a, 1).await;
  let mut b = login(&peer_b, 2).await;

  // Peer A records and uses the database binding that the peer rotates next.
  select(&peer_a, &mut a, b"2").await;
  assert_eq!(
    run_cmd(&peer_a, &mut a, &[b"SET", b"k2", b"v2"]).await.0,
    b"+OK\r\n"
  );
  select(&peer_b, &mut b, b"2").await;
  assert_eq!(run_cmd(&peer_b, &mut b, &[b"FLUSHDB"]).await.0, b"+OK\r\n");

  // Peer A caches a binding for a fresh database whose identity row is not
  // durable yet, so the command below must commit that row.
  select(&peer_a, &mut a, b"3").await;
  cluster.inject_prewrite_conflict();
  let cdc = peer_a.cdc_handle();
  let change = put_change(db_map_key(OrgId::new(1), 2), vec![0_u8; DB_MAP_VALUE_LEN]);
  let (set_out, applied) = block_on(join(
    run_cmd(&peer_a, &mut a, &[b"SET", b"k3", b"v3"]),
    async { cdc.apply_cdc_change(&change).expect("map invalidation") },
  ));
  assert_eq!(applied, 1);
  assert_eq!(set_out.0, b"+OK\r\n");

  // The invalidation landed while the registration slept on its CAS retry; a
  // whole-cache write-back would resurrect the stale database, so the flush
  // must stay visible.
  select(&peer_a, &mut a, b"2").await;
  let (out, _) = run_cmd(&peer_a, &mut a, &[b"GET", b"k2"]).await;
  assert_eq!(bulk(&out), RespFrame::Bulk(None));
}
