//! Retry of a cross-node rotation that never reached the local CDC feed.
//!
//! Two peers share one storage cluster but receive no CDC rows. A write that
//! resolved a stale `SYS_VALKEY_DB_MAP` row must be rejected by its fence and
//! replayed against the refreshed binding instead of failing the client.

use std::rc::Rc;

use anydb_kv_mock::MockCluster;
use anydb_valkey_proto::{RespDecoder, RespFrame, RespVersion};
use anydb_valkey_server::ValkeySession;

use crate::support::{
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
async fn set_and_ft_create_retry_after_an_unseen_rotation() {
  let cluster = cluster::new_cluster();
  let peer_a = attach(&cluster, 1);
  let peer_b = attach(&cluster, 2);
  let mut a = login(&peer_a, 1).await;
  let mut b = login(&peer_b, 2).await;

  select(&peer_a, &mut a, b"1").await;
  assert_eq!(
    run_cmd(&peer_a, &mut a, &[b"SET", b"k", b"v"]).await.0,
    b"+OK\r\n"
  );
  select(&peer_b, &mut b, b"1").await;
  // The rotation crosses the cluster but the feed never reaches peer A.
  assert_eq!(run_cmd(&peer_b, &mut b, &[b"FLUSHDB"]).await.0, b"+OK\r\n");

  // The stale store binding is rejected by its fence and retried.
  assert_eq!(
    run_cmd(&peer_a, &mut a, &[b"SET", b"k", b"v2"]).await.0,
    b"+OK\r\n"
  );
  let (out, _) = run_cmd(&peer_a, &mut a, &[b"GET", b"k"]).await;
  assert_eq!(bulk(&out), RespFrame::Bulk(Some(b"v2")));

  // A second rotation races the search engine binding as well.
  assert_eq!(run_cmd(&peer_b, &mut b, &[b"FLUSHDB"]).await.0, b"+OK\r\n");
  let (out, _) = run_cmd(
    &peer_a,
    &mut a,
    &[
      b"FT.CREATE",
      b"idx",
      b"PREFIX",
      b"1",
      b"doc:",
      b"SCHEMA",
      b"title",
      b"TEXT",
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&peer_a, &mut a, &[b"FT._LIST"]).await;
  assert_eq!(out, b"*1\r\n$3\r\nidx\r\n");
}

#[hio::test]
async fn move_retry_refreshes_the_rotated_destination_database() {
  let cluster = cluster::new_cluster();
  let peer_a = attach(&cluster, 1);
  let peer_b = attach(&cluster, 2);
  let mut a = login(&peer_a, 1).await;
  let mut b = login(&peer_b, 2).await;

  // Peer A records both the source and the destination binding.
  select(&peer_a, &mut a, b"1").await;
  assert_eq!(
    run_cmd(&peer_a, &mut a, &[b"SET", b"src", b"v"]).await.0,
    b"+OK\r\n"
  );
  select(&peer_a, &mut a, b"2").await;
  assert_eq!(
    run_cmd(&peer_a, &mut a, &[b"SET", b"primed", b"x"]).await.0,
    b"+OK\r\n"
  );
  // Both databases rotate behind peer A's back.
  select(&peer_b, &mut b, b"1").await;
  assert_eq!(run_cmd(&peer_b, &mut b, &[b"FLUSHDB"]).await.0, b"+OK\r\n");
  select(&peer_b, &mut b, b"2").await;
  assert_eq!(run_cmd(&peer_b, &mut b, &[b"FLUSHDB"]).await.0, b"+OK\r\n");

  // The stale source binding is rejected by its fence; the retry has to refresh
  // the explicit destination as well, not only the source. The rotated source
  // range no longer holds the key, so the retried move reports zero.
  select(&peer_a, &mut a, b"1").await;
  assert_eq!(
    run_cmd(&peer_a, &mut a, &[b"MOVE", b"src", b"2"]).await.0,
    b":0\r\n"
  );

  // A stale destination cache would still read the retired range and return
  // the value written before the rotation.
  select(&peer_a, &mut a, b"2").await;
  let (out, _) = run_cmd(&peer_a, &mut a, &[b"GET", b"primed"]).await;
  assert_eq!(bulk(&out), RespFrame::Bulk(None));
}

#[hio::test]
async fn watch_of_an_absent_key_aborts_without_a_cdc_row() {
  let cluster = cluster::new_cluster();
  let peer_a = attach(&cluster, 1);
  let peer_b = attach(&cluster, 2);
  let mut watcher = login(&peer_a, 1).await;
  let mut admin = login(&peer_b, 2).await;

  assert_eq!(
    run_cmd(&peer_a, &mut watcher, &[b"WATCH", b"absent"])
      .await
      .0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(&peer_b, &mut admin, &[b"SWAPDB", b"0", b"1"])
      .await
      .0,
    b"+OK\r\n"
  );
  // No map change is delivered, so the live `load_db_entry` point read inside
  // `EXEC` is what observes the rotation of an absent watched key.
  assert_eq!(
    run_cmd(&peer_a, &mut watcher, &[b"MULTI"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(&peer_a, &mut watcher, &[b"GET", b"absent"]).await.0,
    b"+QUEUED\r\n"
  );
  assert_eq!(
    run_cmd(&peer_a, &mut watcher, &[b"EXEC"]).await.0,
    b"*-1\r\n"
  );
}
