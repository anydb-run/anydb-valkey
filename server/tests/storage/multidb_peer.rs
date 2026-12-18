//! Two compute peers sharing one storage cluster, driven over real TCP.
//!
//! A rotation committed by one peer reaches the other as an ordered
//! `SYS_VALKEY_DB_MAP` change. The suite applies exactly those rows, so the
//! peer must drop its cached physical range and abort a concurrent `WATCH`.

use anydb_valkey_proto::RespFrame;
use hio::{current_net_core, tcp::TcpStream};

use crate::support::{
  change::{put_change, scan_db_map},
  cluster,
  peer::{call_tcp, decode_one, spawn_peer_node},
};

#[hio::test]
async fn swapdb_aborts_a_peer_watch_and_flushall_rotates_every_database() {
  let cluster = cluster::new_cluster();
  let (addr_a, stop_a, cdc_a) = spawn_peer_node(&cluster, 1);
  let (addr_b, stop_b, _cdc_b) = spawn_peer_node(&cluster, 2);

  let mut a = TcpStream::connect(current_net_core(), addr_a)
    .await
    .expect("dial a");
  let mut buf_a = Vec::new();
  let mut b = TcpStream::connect(current_net_core(), addr_b)
    .await
    .expect("dial b");
  let mut buf_b = Vec::new();

  assert_eq!(
    call_tcp(&mut a, &mut buf_a, &[b"SET", b"k", b"zero"])
      .await
      .expect("set zero"),
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut a, &mut buf_a, &[b"SELECT", b"1"])
      .await
      .expect("select 1"),
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut a, &mut buf_a, &[b"SET", b"k", b"one"])
      .await
      .expect("set one"),
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut a, &mut buf_a, &[b"SELECT", b"0"])
      .await
      .expect("select 0"),
    b"+OK\r\n"
  );

  assert_eq!(
    call_tcp(&mut a, &mut buf_a, &[b"WATCH", b"k"])
      .await
      .expect("watch"),
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut b, &mut buf_b, &[b"SWAPDB", b"0", b"1"])
      .await
      .expect("swapdb"),
    b"+OK\r\n"
  );
  let map_row_li = scan_db_map(&cluster).await;
  assert_eq!(map_row_li.len(), 2, "one row per swapped database");
  for (key, value) in map_row_li {
    assert_eq!(
      cdc_a
        .apply_cdc_change(&put_change(key, value))
        .expect("map row apply"),
      1
    );
  }

  assert_eq!(
    call_tcp(&mut a, &mut buf_a, &[b"MULTI"])
      .await
      .expect("multi"),
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut a, &mut buf_a, &[b"GET", b"k"])
      .await
      .expect("queued get"),
    b"+QUEUED\r\n"
  );
  assert_eq!(
    call_tcp(&mut a, &mut buf_a, &[b"EXEC"])
      .await
      .expect("exec"),
    b"*-1\r\n"
  );
  assert_eq!(
    decode_one(
      &call_tcp(&mut a, &mut buf_a, &[b"GET", b"k"])
        .await
        .expect("get after swap")
    ),
    RespFrame::Bulk(Some(b"one"))
  );

  assert_eq!(
    call_tcp(&mut b, &mut buf_b, &[b"FLUSHALL"])
      .await
      .expect("flushall"),
    b"+OK\r\n"
  );
  for (key, value) in scan_db_map(&cluster).await {
    cdc_a
      .apply_cdc_change(&put_change(key, value))
      .expect("flush map row apply");
  }
  for db in [b"0".as_slice(), b"1".as_slice()] {
    assert_eq!(
      call_tcp(&mut a, &mut buf_a, &[b"SELECT", db])
        .await
        .expect("select after flush"),
      b"+OK\r\n"
    );
    assert_eq!(
      decode_one(
        &call_tcp(&mut a, &mut buf_a, &[b"GET", b"k"])
          .await
          .expect("get after flush")
      ),
      RespFrame::Bulk(None)
    );
  }
  let info_raw = call_tcp(&mut a, &mut buf_a, &[b"INFO", b"keyspace"])
    .await
    .expect("info keyspace");
  let info = String::from_utf8_lossy(&info_raw);
  assert!(!info.contains("db0:keys="), "INFO keyspace {info}");

  stop_a.trigger();
  stop_b.trigger();
}

#[hio::test]
async fn swapdb_invalidates_a_peer_cached_binding() {
  let cluster = cluster::new_cluster();
  let (addr_a, stop_a, _cdc_a) = spawn_peer_node(&cluster, 1);
  let (addr_b, stop_b, cdc_b) = spawn_peer_node(&cluster, 2);

  let mut a = TcpStream::connect(current_net_core(), addr_a)
    .await
    .expect("dial a");
  let mut buf_a = Vec::new();
  let mut b = TcpStream::connect(current_net_core(), addr_b)
    .await
    .expect("dial b");
  let mut buf_b = Vec::new();

  // A writes one value into each sparse database.
  assert_eq!(
    call_tcp(&mut a, &mut buf_a, &[b"SELECT", b"1000001"])
      .await
      .expect("select first db"),
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut a, &mut buf_a, &[b"SET", b"k", b"one"])
      .await
      .expect("set first db"),
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut a, &mut buf_a, &[b"SELECT", b"1000002"])
      .await
      .expect("select second db"),
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut a, &mut buf_a, &[b"SET", b"k", b"two"])
      .await
      .expect("set second db"),
    b"+OK\r\n"
  );

  // B reads both databases, priming its cached physical bindings, and stays
  // selected on the second database.
  for (db, value) in [
    (b"1000001".as_slice(), b"one".as_slice()),
    (b"1000002".as_slice(), b"two".as_slice()),
  ] {
    assert_eq!(
      call_tcp(&mut b, &mut buf_b, &[b"SELECT", db])
        .await
        .expect("select peer db"),
      b"+OK\r\n"
    );
    assert_eq!(
      decode_one(
        &call_tcp(&mut b, &mut buf_b, &[b"GET", b"k"])
          .await
          .expect("read peer db")
      ),
      RespFrame::Bulk(Some(value))
    );
  }

  assert_eq!(
    call_tcp(&mut a, &mut buf_a, &[b"SWAPDB", b"1000001", b"1000002"])
      .await
      .expect("swapdb on a"),
    b"+OK\r\n"
  );
  // Until the peer applies the map rows, its cached binding still reads the
  // old physical range of the selected database.
  assert_eq!(
    decode_one(
      &call_tcp(&mut b, &mut buf_b, &[b"GET", b"k"])
        .await
        .expect("read before peer invalidation")
    ),
    RespFrame::Bulk(Some(b"two"))
  );

  let map_row_li = scan_db_map(&cluster).await;
  assert_eq!(map_row_li.len(), 2, "one row per swapped database");
  for (key, value) in map_row_li {
    assert_eq!(
      cdc_b
        .apply_cdc_change(&put_change(key, value))
        .expect("map row apply"),
      1
    );
  }
  // Both swapped map rows invalidate B's cached engines, so its selected
  // database resolves the exchanged physical range.
  assert_eq!(
    decode_one(
      &call_tcp(&mut b, &mut buf_b, &[b"GET", b"k"])
        .await
        .expect("read after peer invalidation")
    ),
    RespFrame::Bulk(Some(b"one"))
  );
  assert_eq!(
    call_tcp(&mut b, &mut buf_b, &[b"SELECT", b"1000001"])
      .await
      .expect("select first peer db"),
    b"+OK\r\n"
  );
  assert_eq!(
    decode_one(
      &call_tcp(&mut b, &mut buf_b, &[b"GET", b"k"])
        .await
        .expect("read first peer db after invalidation")
    ),
    RespFrame::Bulk(Some(b"two"))
  );

  stop_a.trigger();
  stop_b.trigger();
}
