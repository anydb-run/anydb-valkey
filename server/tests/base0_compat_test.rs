//! End-to-end compatibility suite for the base0 Valkey 9 client workloads.

pub mod support;
use core::time::Duration;
use std::{
  fs::read as read_file,
  net::{Ipv4Addr, SocketAddr},
  path::Path,
};

use anydb_base::DatabaseId;
use anydb_net::{CoreCfg, CoreServer, ListenerCfg, NetListener, Shutdown};
use anydb_valkey_proto::{RespFrame, RespVersion};
use anydb_valkey_server::ValkeySession;
use hio::{
  buf::AsyncReadRent,
  current_net_core, spawn_local,
  tcp::TcpStream,
  time::{sleep, timeout},
};
use support::{
  block_on,
  command::{run_cmd, session_with_version},
  snapshot::mock_server,
};

use crate::support::peer::{call_tcp, decode_one};

fn spawn_mock_tcp_server() -> (SocketAddr, Shutdown) {
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .expect("bind tcp");
  let addr = listener.tcp_addr().expect("tcp addr");
  let stop = Shutdown::new();
  let server = mock_server();
  let hook = server.hook();
  let cfg = CoreCfg {
    idle_park_delay: Duration::from_secs(5),
    ..CoreCfg::default()
  };
  let core = CoreServer::build(listener, server, hook, cfg, stop.clone()).expect("core");
  spawn_local(async move {
    let _ = core.run().await;
  });
  (addr, stop)
}

#[hio::test]
async fn hello3_config_databases_and_sparse_db_isolation() {
  let server = mock_server();
  let mut s = ValkeySession::new(RespVersion::Resp2, 1, [1; 16], 0);
  block_on(async {});
  let (out, _) = run_cmd(&server, &mut s, &[b"AUTH", b"default@acme", b""]).await;
  assert_eq!(out, b"+OK\r\n");

  let (out, _) = run_cmd(&server, &mut s, &[b"HELLO", b"3"]).await;
  assert!(out.starts_with(b"%"));
  assert_eq!(s.version, RespVersion::Resp3);

  let (out, _) = run_cmd(&server, &mut s, &[b"CONFIG", b"GET", b"databases"]).await;
  assert!(String::from_utf8_lossy(&out).contains("4294967295"));

  // A stateless cluster has no mutable process configuration, so `CONFIG SET`
  // reports its dedicated rejection before any arity check.
  let (out, _) = run_cmd(&server, &mut s, &[b"CONFIG", b"SET", b"maxmemory", b"1024"]).await;
  assert_eq!(
    out,
    b"-ERR CONFIG SET is disabled in stateless cluster mode\r\n"
  );

  for (db, val) in [
    (b"0".as_slice(), b"v0".as_slice()),
    (b"1", b"v1"),
    (b"1000000", b"v1m"),
  ] {
    let (out, _) = run_cmd(&server, &mut s, &[b"SELECT", db]).await;
    assert_eq!(out, b"+OK\r\n");
    let (out, _) = run_cmd(&server, &mut s, &[b"SET", b"k", val]).await;
    assert_eq!(out, b"+OK\r\n");
    let (out, _) = run_cmd(&server, &mut s, &[b"HSET", b"h", b"f", val]).await;
    assert_eq!(decode_one(&out), RespFrame::Integer(1));
  }

  let (out, _) = run_cmd(&server, &mut s, &[b"SELECT", b"1"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut s, &[b"FLUSHDB"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut s, &[b"GET", b"k"]).await;
  assert_eq!(decode_one(&out), RespFrame::Null);

  for (db, expected) in [(b"0".as_slice(), b"v0".as_slice()), (b"1000000", b"v1m")] {
    let (out, _) = run_cmd(&server, &mut s, &[b"SELECT", db]).await;
    assert_eq!(out, b"+OK\r\n");
    let (out, _) = run_cmd(&server, &mut s, &[b"GET", b"k"]).await;
    assert_eq!(decode_one(&out), RespFrame::Bulk(Some(expected)));
    let (out, _) = run_cmd(&server, &mut s, &[b"HGET", b"h", b"f"]).await;
    assert_eq!(decode_one(&out), RespFrame::Bulk(Some(expected)));
  }
}

#[hio::test]
async fn acl_db_scope_getuser_resetpass_and_deluser() {
  let server = mock_server();
  let mut admin = session_with_version(&server, RespVersion::Resp3, 1).await;

  let (out, _) = run_cmd(&server, &mut admin, &[b"ACL", b"GETUSER", b"site$1"]).await;
  assert_eq!(decode_one(&out), RespFrame::Null);

  let (out, _) = run_cmd(
    &server,
    &mut admin,
    &[
      b"ACL",
      b"SETUSER",
      b"site$1",
      b"reset",
      b"on",
      b">secret1",
      b"allkeys",
      b"db=1",
      b"+@all",
      b"-@dangerous",
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");

  let (out, _) = run_cmd(&server, &mut admin, &[b"ACL", b"GETUSER", b"site$1"]).await;
  assert!(matches!(decode_one(&out), RespFrame::Map(Some(_))));

  let mut client = ValkeySession::new(RespVersion::Resp3, 2, [2; 16], 0);
  let (out, _) = run_cmd(&server, &mut client, &[b"AUTH", b"site$1@acme", b"secret1"]).await;
  assert_eq!(out, b"+OK\r\n");
  assert!(client.policy.allows_db(1));
  assert!(!client.policy.allows_db(0));

  let (out, _) = run_cmd(&server, &mut client, &[b"SELECT", b"0"]).await;
  assert!(String::from_utf8_lossy(&out).starts_with("-NOPERM"));
  let (out, _) = run_cmd(&server, &mut client, &[b"SELECT", b"2"]).await;
  assert!(String::from_utf8_lossy(&out).starts_with("-NOPERM"));
  let (out, _) = run_cmd(&server, &mut client, &[b"SELECT", b"1"]).await;
  assert_eq!(out, b"+OK\r\n");
  assert_eq!(client.db_id, DatabaseId::new(1));

  let (out, _) = run_cmd(&server, &mut client, &[b"SET", b"k1", b"ok"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut client, &[b"GET", b"k1"]).await;
  assert_eq!(decode_one(&out), RespFrame::Bulk(Some(b"ok")));

  let (out, _) = run_cmd(
    &server,
    &mut admin,
    &[b"ACL", b"SETUSER", b"site$1", b"resetpass", b">secret2"],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");

  let (out, _) = run_cmd(&server, &mut client, &[b"AUTH", b"site$1@acme", b"secret1"]).await;
  assert!(String::from_utf8_lossy(&out).starts_with("-WRONGPASS"));
  let (out, _) = run_cmd(&server, &mut client, &[b"AUTH", b"site$1@acme", b"secret2"]).await;
  assert_eq!(out, b"+OK\r\n");

  let (out, _) = run_cmd(&server, &mut admin, &[b"ACL", b"DELUSER", b"site$1"]).await;
  assert_eq!(decode_one(&out), RespFrame::Integer(1));
  let (out, _) = run_cmd(&server, &mut admin, &[b"ACL", b"GETUSER", b"site$1"]).await;
  assert_eq!(decode_one(&out), RespFrame::Null);
}

#[hio::test]
async fn acl_ro_user_fcall_ro_vs_fcall() {
  let server = mock_server();
  let mut admin = session_with_version(&server, RespVersion::Resp3, 1).await;

  let lib = br#"#!lua name=ro_demo
redis.register_function{ function_name = 'ro_get', callback = function(keys, args)
  redis.call('HSET', keys[1], args[1], 'v')
  return redis.call('HGET', keys[1], args[1])
end, flags = { 'no-writes' } }
redis.register_function{ function_name = 'ro_ok', callback = function(keys, args)
  return redis.call('HGET', keys[1], args[1])
end, flags = { 'no-writes' } }
redis.register_function('rw_set', function(keys, args)
  return redis.call('HSET', keys[1], args[1], args[2])
end)
"#;
  let (out, _) = run_cmd(&server, &mut admin, &[b"FUNCTION", b"LOAD", lib]).await;
  assert_eq!(decode_one(&out), RespFrame::Bulk(Some(b"ro_demo")));
  let (out, _) = run_cmd(&server, &mut admin, &[b"SELECT", b"1"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut admin,
    &[b"FCALL", b"rw_set", b"1", b"t:k", b"f1", b"v1"],
  )
  .await;
  assert_eq!(decode_one(&out), RespFrame::Integer(1));

  let (out, _) = run_cmd(
    &server,
    &mut admin,
    &[
      b"ACL",
      b"SETUSER",
      b"site$1$ro",
      b"reset",
      b"on",
      b">ropw",
      b"allkeys",
      b"db=1",
      b"-@all",
      b"+@read",
      b"+select",
      b"+ping",
      b"+fcall_ro",
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");

  let mut ro = ValkeySession::new(RespVersion::Resp3, 3, [3; 16], 0);
  let (out, _) = run_cmd(&server, &mut ro, &[b"AUTH", b"site$1$ro@acme", b"ropw"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut ro, &[b"SELECT", b"1"]).await;
  assert_eq!(out, b"+OK\r\n");

  let (out, _) = run_cmd(
    &server,
    &mut ro,
    &[b"FCALL_RO", b"ro_ok", b"1", b"t:k", b"f1"],
  )
  .await;
  assert_eq!(decode_one(&out), RespFrame::Bulk(Some(b"v1")));

  let (out, _) = run_cmd(
    &server,
    &mut ro,
    &[b"FCALL", b"rw_set", b"1", b"t:k", b"f1", b"v2"],
  )
  .await;
  assert!(String::from_utf8_lossy(&out).starts_with("-NOPERM"));

  let (out, _) = run_cmd(
    &server,
    &mut ro,
    &[b"FCALL_RO", b"ro_get", b"1", b"t:k", b"f2"],
  )
  .await;
  assert!(String::from_utf8_lossy(&out).starts_with("-ERR"));
}

#[hio::test]
async fn function_load_replace_and_base0_lua_ops() {
  let server = mock_server();
  let mut s = session_with_version(&server, RespVersion::Resp3, 1).await;

  let lib1 = br#"#!lua name=base0_fx
local function tunpack(t, i, j) return (table.unpack or unpack)(t, i, j) end
local spack = struct.pack
local sunpack = struct.unpack
local function reg_ro(name, fn)
  redis.register_function{ function_name = name, callback = fn, flags = { 'no-writes' } }
end
local function reg_rw(name, fn)
  redis.register_function(name, fn)
end
local function lex_next(s)
  for i = #s, 1, -1 do
    local c = string.byte(s, i)
    if c < 255 then return string.sub(s, 1, i - 1) .. string.char(c + 1) end
  end
  return nil
end
reg_rw('fx_put', function(keys, args)
  local id = redis.call('INCR', 'seq:item')
  local ver = sunpack('>I4', spack('>I4', tonumber(args[1])), 1)
  local row = spack('>I8I4', id, ver) .. args[2]
  redis.call('HSET', keys[1], spack('>I8', id), row)
  redis.call('ZADD', keys[2], 0, args[2] .. '\0' .. spack('>I8', id))
  local t = redis.call('TIME')
  assert(tonumber(t[1]) > 0)
  return id
end)
reg_ro('fx_scan', function(keys, args)
  local pfx = args[1]
  local zmin = '[' .. pfx
  local zmax = '(' .. lex_next(pfx)
  local zm = redis.call('ZRANGE', keys[1], zmin, zmax, 'BYLEX', 'LIMIT', 0, 10)
  if #zm == 0 then return {} end
  local ids = {}
  for i = 1, #zm do ids[i] = string.sub(zm[i], -8) end
  return redis.call('HMGET', keys[2], tunpack(ids, 1, #ids))
end)
"#;

  let (out, _) = run_cmd(&server, &mut s, &[b"FUNCTION", b"LOAD", lib1]).await;
  assert_eq!(decode_one(&out), RespFrame::Bulk(Some(b"base0_fx")));

  // Duplicate load fails without REPLACE.
  let (out, _) = run_cmd(&server, &mut s, &[b"FUNCTION", b"LOAD", lib1]).await;
  assert!(String::from_utf8_lossy(&out).starts_with("-ERR"));

  // REPLACE reloads atomically.
  let (out, _) = run_cmd(&server, &mut s, &[b"FUNCTION", b"LOAD", b"REPLACE", lib1]).await;
  assert_eq!(decode_one(&out), RespFrame::Bulk(Some(b"base0_fx")));

  let (out, _) = run_cmd(
    &server,
    &mut s,
    &[
      b"FCALL", b"fx_put", b"2", b"t:item", b"i:item", b"7", b"alpha",
    ],
  )
  .await;
  assert_eq!(decode_one(&out), RespFrame::Integer(1));

  let (out, _) = run_cmd(
    &server,
    &mut s,
    &[
      b"FCALL",
      b"fx_put",
      b"2",
      b"t:item",
      b"i:item",
      b"9",
      b"alphabet",
    ],
  )
  .await;
  assert_eq!(decode_one(&out), RespFrame::Integer(2));

  let (out, _) = run_cmd(
    &server,
    &mut s,
    &[b"FCALL_RO", b"fx_scan", b"2", b"i:item", b"t:item", b"alp"],
  )
  .await;
  let frame = decode_one(&out);
  let RespFrame::Array(Some(items)) = frame else {
    panic!("expected array reply, got {frame:?}");
  };
  assert_eq!(items.len(), 2);
}

#[hio::test]
async fn real_base0_lua_workload_smoke() {
  let fixture_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
  let base0_src = read_file(fixture_dir.join("base0.lua")).expect("read tests/fixtures/base0.lua");
  let site_src =
    read_file(fixture_dir.join("site_db.lua")).expect("read tests/fixtures/site_db.lua");

  let server = mock_server();
  let mut s = session_with_version(&server, RespVersion::Resp3, 1).await;

  let (out, _) = run_cmd(
    &server,
    &mut s,
    &[b"FUNCTION", b"LOAD", b"REPLACE", &base0_src],
  )
  .await;
  assert_eq!(
    decode_one(&out),
    RespFrame::Bulk(Some(b"base0")),
    "base0 lua load failed: {}",
    String::from_utf8_lossy(&out)
  );

  let (out, _) = run_cmd(
    &server,
    &mut s,
    &[b"FUNCTION", b"LOAD", b"REPLACE", &site_src],
  )
  .await;
  assert_eq!(
    decode_one(&out),
    RespFrame::Bulk(Some(b"site_db")),
    "site_db lua load failed: {}",
    String::from_utf8_lossy(&out)
  );

  // Test real `site_insert` -> `site_get` -> `site_li` -> `site_rename` -> `site_rm`.
  let ver1 = 1_u32.to_be_bytes();
  let (out, _) = run_cmd(
    &server,
    &mut s,
    &[b"FCALL", b"site_insert", b"0", &ver1, b"site_a"],
  )
  .await;
  let id_bytes = match decode_one(&out) {
    RespFrame::Bulk(Some(raw)) => raw.to_vec(),
    other => panic!("unexpected site_insert reply: {other:?}"),
  };
  assert_eq!(id_bytes.len(), 8);

  let (out, _) = run_cmd(
    &server,
    &mut s,
    &[b"FCALL_RO", b"site_get", b"0", &id_bytes],
  )
  .await;
  assert!(
    matches!(decode_one(&out), RespFrame::Array(Some(ref rows)) if rows.len() == 1),
    "site_get failed: {}",
    String::from_utf8_lossy(&out)
  );

  let (out, _) = run_cmd(
    &server,
    &mut s,
    &[b"FCALL", b"site_rename", b"0", &id_bytes, b"site_b"],
  )
  .await;
  assert_eq!(decode_one(&out), RespFrame::Integer(1));

  let (out, _) = run_cmd(&server, &mut s, &[b"FCALL_RO", b"site_li", b"0"]).await;
  assert!(String::from_utf8_lossy(&out).contains("site_b"));

  let (out, _) = run_cmd(&server, &mut s, &[b"FCALL", b"site_rm", b"0", &id_bytes]).await;
  assert_eq!(decode_one(&out), RespFrame::Integer(1));

  // Switch to logical DB 1 and test `site_db` (`uid_add` / `uid_get`).
  let (out, _) = run_cmd(&server, &mut s, &[b"SELECT", b"1"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut s, &[b"FCALL", b"uid_add", b"0", b"alice"]).await;
  let uid = match decode_one(&out) {
    RespFrame::Bulk(Some(raw)) => raw.to_vec(),
    other => panic!("unexpected uid_add reply: {other:?}"),
  };
  let (out, _) = run_cmd(&server, &mut s, &[b"FCALL_RO", b"uid_get", b"0", &uid]).await;
  assert!(String::from_utf8_lossy(&out).contains("alice"));
}

#[hio::test]
async fn client_kill_user_disconnects_live_peer() {
  let (addr, stop) = spawn_mock_tcp_server();

  let mut admin = TcpStream::connect(current_net_core(), addr)
    .await
    .expect("admin dial");
  let mut admin_buf = Vec::new();
  assert_eq!(
    call_tcp(&mut admin, &mut admin_buf, &[b"PING"])
      .await
      .expect("ping"),
    b"+PONG\r\n"
  );
  assert_eq!(
    call_tcp(
      &mut admin,
      &mut admin_buf,
      &[
        b"ACL",
        b"SETUSER",
        b"site$9",
        b"reset",
        b"on",
        b">pw9",
        b"allkeys",
        b"db=9",
        b"+@all",
        b"-@dangerous",
        b"+client|kill",
      ],
    )
    .await
    .expect("setuser"),
    b"+OK\r\n"
  );

  let mut peer = TcpStream::connect(current_net_core(), addr)
    .await
    .expect("peer dial");
  let mut peer_buf = Vec::new();
  assert_eq!(
    call_tcp(&mut peer, &mut peer_buf, &[b"AUTH", b"site$9", b"pw9"])
      .await
      .expect("peer auth"),
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut peer, &mut peer_buf, &[b"SELECT", b"9"])
      .await
      .expect("peer select"),
    b"+OK\r\n"
  );

  let killed = call_tcp(
    &mut admin,
    &mut admin_buf,
    &[b"CLIENT", b"KILL", b"USER", b"site$9"],
  )
  .await
  .expect("client kill");
  assert_eq!(decode_one(&killed), RespFrame::Integer(1));

  // Give the event loop a moment to abort and close the peer socket.
  let mut closed = false;
  for _ in 0..40 {
    if call_tcp(&mut peer, &mut peer_buf, &[b"PING"])
      .await
      .is_err()
    {
      closed = true;
      break;
    }
    sleep(Duration::from_millis(5)).await;
  }
  assert!(closed, "peer connection was not closed by CLIENT KILL USER");

  stop.trigger();
}

#[hio::test]
async fn client_kill_user_self_skipme_no_reports_one() {
  let (addr, stop) = spawn_mock_tcp_server();

  let mut admin = TcpStream::connect(current_net_core(), addr)
    .await
    .expect("admin dial");
  let mut admin_buf = Vec::new();
  assert_eq!(
    call_tcp(
      &mut admin,
      &mut admin_buf,
      &[
        b"ACL",
        b"SETUSER",
        b"site$10",
        b"reset",
        b"on",
        b">pw10",
        b"allkeys",
        b"db=10",
        b"+@all",
        b"-@dangerous",
        b"+client|kill",
      ],
    )
    .await
    .expect("setuser"),
    b"+OK\r\n"
  );

  let mut peer = TcpStream::connect(current_net_core(), addr)
    .await
    .expect("peer dial");
  let mut peer_buf = Vec::new();
  assert_eq!(
    call_tcp(&mut peer, &mut peer_buf, &[b"AUTH", b"site$10", b"pw10"])
      .await
      .expect("peer auth"),
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut peer, &mut peer_buf, &[b"SELECT", b"10"])
      .await
      .expect("peer select"),
    b"+OK\r\n"
  );

  // The active table already holds this session and counts it once, so the
  // reply must be 1 rather than 2.
  let killed = call_tcp(
    &mut peer,
    &mut peer_buf,
    &[b"CLIENT", b"KILL", b"USER", b"site$10", b"SKIPME", b"NO"],
  )
  .await
  .expect("self kill");
  assert_eq!(decode_one(&killed), RespFrame::Integer(1));

  let mut closed = false;
  for _ in 0..40 {
    match timeout(Duration::from_millis(5), peer.read(vec![0_u8; 16])).await {
      Ok((Ok(0), _)) | Ok((Err(_), _)) => {
        closed = true;
        break;
      }
      Ok((Ok(_), _)) => {}
      Err(_) => {}
    }
  }
  assert!(closed, "self-killed connection was not closed");

  stop.trigger();
}

#[hio::test]
async fn client_kill_user_wakes_a_parked_peer_without_a_new_command() {
  let (addr, stop) = spawn_mock_tcp_server();

  let mut admin = TcpStream::connect(current_net_core(), addr)
    .await
    .expect("admin dial");
  let mut admin_buf = Vec::new();
  assert_eq!(
    call_tcp(
      &mut admin,
      &mut admin_buf,
      &[
        b"ACL",
        b"SETUSER",
        b"site$11",
        b"reset",
        b"on",
        b">pw11",
        b"allkeys",
        b"db=11",
        b"+@all",
        b"-@dangerous",
        b"+client|kill",
      ],
    )
    .await
    .expect("setuser"),
    b"+OK\r\n"
  );

  let mut peer = TcpStream::connect(current_net_core(), addr)
    .await
    .expect("peer dial");
  let mut peer_buf = Vec::new();
  assert_eq!(
    call_tcp(&mut peer, &mut peer_buf, &[b"AUTH", b"site$11", b"pw11"])
      .await
      .expect("peer auth"),
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut peer, &mut peer_buf, &[b"SELECT", b"11"])
      .await
      .expect("peer select"),
    b"+OK\r\n"
  );
  // Let the idle loop reach its parked read (idle_park_delay is 5 seconds).
  sleep(Duration::from_millis(20)).await;

  let killed = call_tcp(
    &mut admin,
    &mut admin_buf,
    &[b"CLIENT", b"KILL", b"USER", b"site$11"],
  )
  .await
  .expect("client kill");
  assert_eq!(decode_one(&killed), RespFrame::Integer(1));

  // Do not send a command: the abort select alone must close the socket well
  // before the 5 second idle delay expires.
  let mut closed = false;
  for _ in 0..40 {
    match timeout(Duration::from_millis(5), peer.read(vec![0_u8; 16])).await {
      Ok((Ok(0), _)) | Ok((Err(_), _)) => {
        closed = true;
        break;
      }
      Ok((Ok(_), _)) => {}
      Err(_) => {}
    }
  }
  assert!(
    closed,
    "parked peer was not woken by CLIENT KILL USER without a command"
  );

  stop.trigger();
}
