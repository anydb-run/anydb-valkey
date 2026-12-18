//! SaaS usage accumulation and billing-ring emission of one Valkey session.

use std::{cell::Cell, num::NonZeroU32, rc::Rc};

use anydb_base::{DatabaseId, EngineKind, OrgId, RoleId, TimeoutBudget};
use anydb_usage::channel;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::ValkeySession;
use hio::time::try_set_wall_clock_us;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

use crate::support::{
  block_on,
  snapshot::{MockServer, auth, auth_two_org, server_from, server_with_store},
};

fn session() -> ValkeySession {
  ValkeySession::new(RespVersion::Resp2, 3, [1; 16], 0)
}

#[test]
fn usage_slice_carries_engine_org_database_and_user() {
  let mut session = session();
  session.add_usage(12, 2, 1, 5);
  let slice = session.take_usage_slice(99).expect("usage slice");
  assert_eq!(slice.engine(), Some(EngineKind::Valkey));
  assert_eq!(slice.node_id, 0);
  assert_eq!(slice.net_byte_cnt, 12);
  assert_eq!(slice.read_op_cnt, 2);
  assert_eq!(slice.write_op_cnt, 1);
  assert_eq!(slice.sql_cpu_us, 5);
  assert_eq!(slice.window_start_ms, 99);
  assert!(session.take_usage_slice(100).is_none());
}

#[test]
fn authenticated_usage_slice_carries_identity_scope() {
  let server = server_from(auth(&[]));
  let mut session = session();
  let source = AbortSource::new();
  let arg_li = vec![b"AUTH".to_vec(), b"alice@acme".to_vec(), b"secret".to_vec()];
  let mut out = LocalBufMut::new();
  block_on(server.execute(&mut session, &arg_li, &mut out, &source.token())).expect("auth");
  session.add_usage(7, 1, 0, 2);
  let slice = session.take_usage_slice(0).expect("usage slice");
  assert_eq!(slice.engine(), Some(EngineKind::Valkey));
  assert_eq!(slice.org_id, OrgId::new(7).get());
  assert_eq!(slice.db_id, DatabaseId::new(0).get());
  assert_eq!(slice.role_id, RoleId::new(11).get());
}

#[test]
fn usage_ring_receives_flushed_slice() {
  let (sink, mut collector) = channel(8);
  let mut session = session();
  session.usage.org_id = 7;
  session.usage.role_id = 11;
  session.usage_sink = Some(sink);
  session.add_usage(20, 3, 4, 6);
  session.flush_usage();
  assert_eq!(collector.drain(), 1);
  assert!(session.take_usage_slice(0).is_none());
}

#[test]
fn active_session_retains_usage_until_the_ring_accepts_it() {
  let (sink, mut collector) = channel(1);
  let mut session = session();
  session.usage.org_id = 7;
  session.usage.role_id = 11;
  session.usage_sink = Some(sink);
  session.last_cmd_ms = session.usage.window_start_ms + 999;
  session.add_usage(0, 1, 0, 3);
  assert_eq!(collector.drain(), 0);
  session.last_cmd_ms += 1;
  session.add_usage(0, 1, 0, 4);
  session.last_cmd_ms = session.usage.window_start_ms + 1_000;
  session.add_usage(0, 1, 0, 5);
  assert_eq!(session.usage.sql_cpu_us, 5);
  assert_eq!(collector.drain(), 1);
  assert_eq!(collector.rollup().org_total(7).unwrap().sql_cpu_us, 7);
  session.add_usage(0, 1, 0, 6);
  assert!(session.usage.is_zero());
  assert_eq!(collector.drain(), 1);
  assert_eq!(collector.rollup().org_total(7).unwrap().sql_cpu_us, 18);
}

#[test]
fn execute_counts_the_served_command() {
  let server = server_with_store();
  let mut session = session();
  let source = AbortSource::new();
  let arg_li = vec![b"GET".to_vec(), b"key".to_vec()];
  let mut out = LocalBufMut::new();
  block_on(server.execute(&mut session, &arg_li, &mut out, &source.token())).expect("execute");
  let slice = session.take_usage_slice(0).expect("usage slice");
  assert_eq!(slice.read_op_cnt, 1);
  assert_eq!(slice.engine(), Some(EngineKind::Valkey));
}

fn command(server: &MockServer, session: &mut ValkeySession, raw: &[&[u8]]) -> String {
  let source = AbortSource::new();
  let mut out = LocalBufMut::new();
  let arg_li = raw.iter().map(|arg| arg.to_vec()).collect::<Vec<_>>();
  block_on(server.execute(session, &arg_li, &mut out, &source.token())).unwrap();
  String::from_utf8_lossy(out.as_slice()).into_owned()
}

#[test]
fn script_cpu_timeout_returns_resp_and_allows_the_next_command() {
  let server = server_from(auth(&["+@all", "~*"]));
  server.cpu_policy().set_default(NonZeroU32::new(1).unwrap());
  let mut session = session();
  let run = |session: &mut ValkeySession, raw: &[&[u8]]| command(&server, session, raw);
  assert_eq!(
    run(&mut session, &[b"AUTH", b"alice@acme", b"secret"]),
    "+OK\r\n"
  );
  let reply = run(
    &mut session,
    &[
      b"EVAL",
      b"return pcall(function() while true do end end)",
      b"0",
    ],
  );
  assert!(reply.contains("CPU time limit exceeded"), "{reply}");
  assert!(session.usage.sql_cpu_us >= 1000);
  assert_eq!(run(&mut session, &[b"PING"]), "+PONG\r\n");
}

#[test]
fn exec_stops_after_script_timeout_and_select_keeps_old_cpu_owner() {
  let server = server_from(auth(&["+@all", "~*"]));
  let mut session = session();
  let mut run = |raw: &[&[u8]]| command(&server, &mut session, raw);
  assert_eq!(run(&[b"AUTH", b"alice@acme", b"secret"]), "+OK\r\n");
  let group = Rc::new(Cell::new(NonZeroU32::new(100).unwrap()));
  server
    .cpu_policy()
    .bind(OrgId::new(7), RoleId::new(11), Some(Rc::clone(&group)));
  assert_eq!(run(&[b"MULTI"]), "+OK\r\n");
  assert_eq!(run(&[b"EVAL", b"while true do end", b"0"]), "+QUEUED\r\n");
  assert_eq!(run(&[b"SET", b"later", b"no"]), "+QUEUED\r\n");
  group.set(NonZeroU32::new(1).unwrap());
  let reply = run(&[b"EXEC"]);
  assert!(reply.starts_with("*2\r\n"), "{reply}");
  assert_eq!(
    reply.matches("CPU time limit exceeded").count(),
    2,
    "{reply}"
  );
  group.set(NonZeroU32::new(100).unwrap());
  assert_eq!(run(&[b"GET", b"later"]), "$-1\r\n");

  let (sink, mut collector) = channel(8);
  session.usage_sink = Some(sink);
  let before = session.usage.sql_cpu_us;
  assert!(before >= 1000);
  assert_eq!(
    command(&server, &mut session, &[b"SELECT", b"1"]),
    "+OK\r\n"
  );
  assert_eq!(session.usage.db_id, 1);
  assert_eq!(session.usage.sql_cpu_us, 0);
  let mut old_us = 0;
  collector.drain_limit_with(8, |slice| {
    assert_eq!((slice.org_id, slice.role_id, slice.db_id), (7, 11, 0));
    old_us += slice.sql_cpu_us;
  });
  assert!(old_us >= before);
}

fn large_script_source() -> String {
  let mut src = String::from("local a = 0\n");
  for _ in 0..40_000 {
    src.push_str("a = a + 1\n");
  }
  src.push_str("return a\n");
  src
}

#[test]
fn script_compile_and_function_load_honor_the_cpu_budget() {
  let server = server_from(auth(&["+@all", "~*"]));
  server.cpu_policy().set_default(NonZeroU32::new(1).unwrap());
  let mut session = session();
  let run = |session: &mut ValkeySession, raw: &[&[u8]]| command(&server, session, raw);
  assert_eq!(
    run(&mut session, &[b"AUTH", b"alice@acme", b"secret"]),
    "+OK\r\n"
  );
  let src = large_script_source();
  for raw in [
    vec![b"EVAL".as_slice(), src.as_bytes(), b"0".as_slice()],
    vec![b"SCRIPT".as_slice(), b"LOAD".as_slice(), src.as_bytes()],
  ] {
    let reply = run(&mut session, &raw);
    assert!(reply.contains("CPU time limit exceeded"), "{reply}");
    assert!(session.usage.sql_cpu_us >= 1000);
    assert_eq!(run(&mut session, &[b"PING"]), "+PONG\r\n");
  }
  let lib = format!("#!lua name=lib\n{src}");
  let reply = run(&mut session, &[b"FUNCTION", b"LOAD", lib.as_bytes()]);
  assert!(reply.contains("CPU time limit exceeded"), "{reply}");
  assert!(session.usage.sql_cpu_us >= 1000);
  assert_eq!(run(&mut session, &[b"PING"]), "+PONG\r\n");
  // The failed load must not leave a partial library behind.
  let reply = run(&mut session, &[b"FUNCTION", b"LIST"]);
  assert!(reply.starts_with("*0\r\n"), "{reply}");
}

#[test]
fn exec_replays_queued_script_compiles_under_one_budget() {
  let server = server_from(auth(&["+@all", "~*"]));
  server.cpu_policy().set_default(NonZeroU32::new(1).unwrap());
  let mut session = session();
  let run = |session: &mut ValkeySession, raw: &[&[u8]]| command(&server, session, raw);
  assert_eq!(
    run(&mut session, &[b"AUTH", b"alice@acme", b"secret"]),
    "+OK\r\n"
  );
  let src = large_script_source();
  assert_eq!(run(&mut session, &[b"MULTI"]), "+OK\r\n");
  assert_eq!(
    run(&mut session, &[b"EVAL", src.as_bytes(), b"0"]),
    "+QUEUED\r\n"
  );
  assert_eq!(run(&mut session, &[b"PING"]), "+QUEUED\r\n");
  let reply = run(&mut session, &[b"EXEC"]);
  assert!(reply.starts_with("*2\r\n"), "{reply}");
  assert!(
    reply.matches("CPU time limit exceeded").count() >= 1,
    "{reply}"
  );
  // The connection remains usable with a fresh per-command budget.
  assert_eq!(run(&mut session, &[b"PING"]), "+PONG\r\n");
}

#[test]
fn cpu_group_policy_is_scoped_to_one_org() {
  let server = server_from(auth_two_org());
  let group = Rc::new(Cell::new(NonZeroU32::new(1).unwrap()));
  server
    .cpu_policy()
    .bind(OrgId::new(7), RoleId::new(11), Some(group));
  let mut alice = session();
  let mut bob = session();
  let run = |session: &mut ValkeySession, raw: &[&[u8]]| command(&server, session, raw);
  assert_eq!(
    run(&mut alice, &[b"AUTH", b"alice@acme", b"secret"]),
    "+OK\r\n"
  );
  assert_eq!(
    run(&mut bob, &[b"AUTH", b"bob@globex", b"secret"]),
    "+OK\r\n"
  );
  let src = large_script_source();
  let limited = run(&mut alice, &[b"EVAL", src.as_bytes(), b"0"]);
  assert!(limited.contains("CPU time limit exceeded"), "{limited}");
  let ok_src = "local a = 0 for i = 1, 100 do a = a + i end return a";
  assert_eq!(
    run(&mut bob, &[b"EVAL", ok_src.as_bytes(), b"0"]),
    ":5050\r\n"
  );
  assert_eq!(run(&mut alice, &[b"PING"]), "+PONG\r\n");
  assert_eq!(run(&mut bob, &[b"PING"]), "+PONG\r\n");
}

#[test]
fn overwrite_counts_only_committed_growth_across_connections_and_lua() {
  let server = server_from(auth(&["+@all", "~*"]));
  let (mut a, mut b) = (session(), session());
  b.client_id = 4;
  for s in [&mut a, &mut b] {
    assert_eq!(
      command(&server, s, &[b"AUTH", b"alice@acme", b"secret"]),
      "+OK\r\n"
    );
  }
  let check = |session: &mut ValkeySession, arg: &[&[u8]]| -> i128 {
    let _ = session.take_storage_transition_li();
    let reply = command(&server, session, arg);
    assert!(!reply.starts_with('-'), "{reply}");
    session
      .take_storage_transition_li()
      .iter()
      .map(|transition| {
        let before = transition
          .before
          .map_or(0, |object| i128::from(object.byte));
        let after = transition.after.map_or(0, |object| i128::from(object.byte));
        after - before
      })
      .sum()
  };
  let mut total = 0_i128;
  total += check(&mut a, &[b"SET", b"k", b"abcd"]);
  assert!(total > 0, "creating an inline key must add storage bytes");
  let same_len = check(&mut b, &[b"SET", b"k", b"wxyz"]);
  assert_eq!(same_len, 0, "same-size overwrite must keep object bytes");
  total += same_len;
  let nx_rejected = check(&mut b, &[b"SET", b"k", b"a", b"NX"]);
  assert_eq!(nx_rejected, 0, "rejected NX must not report a transition");
  total += nx_rejected;
  let shrunk = check(&mut b, &[b"SETEX", b"k", b"30", b"ab"]);
  assert!(shrunk < 0, "shorter inline overwrite must shrink storage");
  total += shrunk;
  let same_range = check(&mut a, &[b"SETRANGE", b"k", b"1", b"c"]);
  assert_eq!(same_range, 0, "same-size SETRANGE must keep object bytes");
  total += same_range;
  let extended = check(&mut b, &[b"SETRANGE", b"k", b"5", b"d"]);
  assert!(extended > 0, "extending SETRANGE must add storage bytes");
  total += extended;
  let mset = check(
    &mut a,
    &[b"MSET", b"k", b"uncommitted", b"k", b"a", b"b", b"123"],
  );
  assert_ne!(mset, 0, "MSET must report the committed final effect");
  total += mset;
  let msetnx_rejected = check(&mut b, &[b"MSETNX", b"b", b"abc", b"c", b"1"]);
  assert_eq!(
    msetnx_rejected, 0,
    "rejected MSETNX must not report a transition"
  );
  total += msetnx_rejected;
  let msetnx_applied = check(&mut b, &[b"MSETNX", b"c", b"abc", b"c", b"1"]);
  assert!(
    msetnx_applied > 0,
    "MSETNX must report only the final stored object"
  );
  total += msetnx_applied;
  let lua = check(
    &mut a,
    &[
      b"EVAL",
      b"return redis.call('set',KEYS[1],'xy')",
      b"1",
      b"b",
    ],
  );
  assert!(lua < 0, "Lua overwrite must shrink storage");
  total += lua;
  let expired = check(&mut b, &[b"SET", b"b", b"discard", b"PXAT", b"1"]);
  assert!(expired < 0, "expiring a key must remove its storage");
  total += expired;
  let deleted = check(&mut a, &[b"DEL", b"c", b"k"]);
  assert!(deleted < 0, "DEL must remove remaining storage");
  total += deleted;
  assert_eq!(
    total, 0,
    "committed growth and removal must balance once every key is deleted"
  );
}

#[test]
fn full_ring_keeps_the_old_database_when_select_settles() {
  block_on(async {
    let srv = server_from(auth(&["+@all", "~*"]));
    let mut session = session();
    let token = AbortSource::new().token();
    let mut out = LocalBufMut::new();
    let auth = [b"AUTH".to_vec(), b"alice@acme".to_vec(), b"secret".to_vec()];
    srv
      .execute(&mut session, &auth, &mut out, &token)
      .await
      .unwrap();
    let (sink, mut collector) = channel(1);
    session.usage_sink = Some(sink);
    session.usage.cpu_ns = 101;
    session.flush_usage();
    session.usage.cpu_ns = 203;
    let select = [b"SELECT".to_vec(), b"1".to_vec()];
    let (result, ns) = hio::join(
      srv.execute(&mut session, &select, &mut out, &token),
      async {
        let mut ns = 0;
        for _ in 0..3 {
          let slice = collector
            .recv(TimeoutBudget::empty(), &token)
            .await
            .unwrap()
            .unwrap();
          assert_eq!((slice.org_id, slice.db_id), (7, 0));
          ns += slice.cpu_ns;
        }
        ns
      },
    )
    .await;
    result.unwrap();
    assert!(ns >= 304);
    assert_eq!(session.usage.db_id, 1);
    assert_eq!(session.usage.cpu_ns, 0);
    assert_eq!(session.usage_drop_cnt(), 0);
  });
}

#[test]
fn idle_gap_separates_the_previous_hour_from_the_next_command() {
  block_on(async {
    let srv = server_from(auth(&["+@all", "~*"]));
    let mut session = session();
    let token = AbortSource::new().token();
    let mut out = LocalBufMut::new();
    let auth = [b"AUTH".to_vec(), b"alice@acme".to_vec(), b"secret".to_vec()];
    srv
      .execute(&mut session, &auth, &mut out, &token)
      .await
      .unwrap();
    let (sink, mut collector) = channel(4);
    session.usage_sink = Some(sink);
    session.usage.window_start_ms = 111;
    session.usage.cpu_ns = 99;
    try_set_wall_clock_us(3_600_100_000).expect("clock");
    srv
      .execute(&mut session, &[b"PING".to_vec()], &mut out, &token)
      .await
      .unwrap();
    session.flush_usage();
    let mut slice_li = Vec::new();
    collector.drain_limit_with(4, |slice| slice_li.push(slice));
    assert_eq!(slice_li.len(), 2);
    assert_eq!(slice_li[0].window_start_ms, 111);
    assert_eq!(slice_li[0].cpu_ns, 99);
    assert_eq!(slice_li[1].window_start_ms, 3_600_100);
    assert!(slice_li[1].cpu_ns > 0);
  });
}

#[test]
fn stopped_usage_writer_rejects_the_next_command() {
  block_on(async {
    let srv = server_from(auth(&["+@all", "~*"]));
    let mut session = session();
    let token = AbortSource::new().token();
    let mut out = LocalBufMut::new();
    let auth = [b"AUTH".to_vec(), b"alice@acme".to_vec(), b"secret".to_vec()];
    srv
      .execute(&mut session, &auth, &mut out, &token)
      .await
      .unwrap();
    let (sink, collector) = channel(4);
    session.usage_sink = Some(sink);
    drop(collector);
    let before = session.usage;
    let result = srv
      .execute(&mut session, &[b"PING".to_vec()], &mut out, &token)
      .await;
    assert!(result.is_err());
    assert_eq!(session.usage, before);
  });
}

fn padded_lib(lib_name: &str, fn_name: &str, tag: usize) -> String {
  let mut src = format!("#!lua name={lib_name}\nlocal acc = 0\n");
  for idx in 0..250 {
    src.push_str(&format!("acc = acc + {}\n", idx % 7));
  }
  src.push_str(&format!(
    "redis.register_function('{fn_name}', function() return {tag} end)\n"
  ));
  src
}

#[test]
fn concurrent_function_load_replace_keeps_cpu_per_command_and_preserves_valid_version() {
  block_on(async {
    let srv = Rc::new(server_from(auth(&["+@all", "~*"])));
    srv.cpu_policy().set_default(NonZeroU32::new(100).unwrap());

    let mut admin = session();
    let token = AbortSource::new().token();
    let mut out = LocalBufMut::new();
    let auth_cmd = [b"AUTH".to_vec(), b"alice@acme".to_vec(), b"secret".to_vec()];
    srv
      .execute(&mut admin, &auth_cmd, &mut out, &token)
      .await
      .unwrap();
    assert_eq!(out.as_slice(), b"+OK\r\n");

    // Pre-populate several existing libraries so any O(N^2) full-registry
    // recompilation inside CAS retries would trip the 100 ms debug CPU budget.
    for idx in 0..4 {
      let lib = padded_lib(&format!("bg{idx}"), &format!("bgfn{idx}"), idx);
      out.clear();
      srv
        .execute(
          &mut admin,
          &[b"FUNCTION".to_vec(), b"LOAD".to_vec(), lib.into_bytes()],
          &mut out,
          &token,
        )
        .await
        .unwrap();
      assert!(
        !out.as_slice().starts_with(b"-"),
        "{}",
        String::from_utf8_lossy(out.as_slice())
      );
    }

    // Launch 10 concurrent `FUNCTION LOAD REPLACE` requests on the same library.
    let task_cnt = 10_usize;
    let mut handle_li = Vec::with_capacity(task_cnt);
    for idx in 0..task_cnt {
      let srv = Rc::clone(&srv);
      handle_li.push(hio::spawn_local(async move {
        let mut s = session();
        s.client_id = 100 + idx as u64;
        let tok = AbortSource::new().token();
        let mut buf = LocalBufMut::new();
        let auth_cmd = [b"AUTH".to_vec(), b"alice@acme".to_vec(), b"secret".to_vec()];
        srv
          .execute(&mut s, &auth_cmd, &mut buf, &tok)
          .await
          .unwrap();
        buf.clear();
        // Mix identical-version and distinct-version concurrent replacements.
        let version_tag = if idx < 4 { 42 } else { 100 + idx };
        let lib = padded_lib("target", "target_fn", version_tag);
        let before_cpu = s.usage.sql_cpu_us;
        srv
          .execute(
            &mut s,
            &[
              b"FUNCTION".to_vec(),
              b"LOAD".to_vec(),
              b"REPLACE".to_vec(),
              lib.into_bytes(),
            ],
            &mut buf,
            &tok,
          )
          .await
          .unwrap();
        let reply = String::from_utf8_lossy(buf.as_slice()).into_owned();
        let cmd_cpu = s.usage.sql_cpu_us.saturating_sub(before_cpu);
        (reply, cmd_cpu)
      }));
    }

    let mut reply_li = Vec::with_capacity(task_cnt);
    for handle in handle_li {
      reply_li.push(handle.await.unwrap());
    }
    for (reply, cmd_cpu) in reply_li {
      assert_eq!(reply, "$6\r\ntarget\r\n", "unexpected reply: {reply}");
      assert!(
        cmd_cpu < 100_000,
        "command CPU exceeded 100 ms budget: {cmd_cpu} us"
      );
    }

    // Calling the registered function returns one of the complete committed versions.
    out.clear();
    srv
      .execute(
        &mut admin,
        &[b"FCALL".to_vec(), b"target_fn".to_vec(), b"0".to_vec()],
        &mut out,
        &token,
      )
      .await
      .unwrap();
    let fcall_reply = String::from_utf8_lossy(out.as_slice()).into_owned();
    assert!(
      fcall_reply.starts_with(':') && fcall_reply.ends_with("\r\n"),
      "{fcall_reply}"
    );

    // An over-limit library under a 1 ms budget must fail cleanly and leave the
    // previously committed library intact and callable.
    srv.cpu_policy().set_default(NonZeroU32::new(1).unwrap());
    let over_lib = format!("#!lua name=target\n{}", large_script_source());
    out.clear();
    srv
      .execute(
        &mut admin,
        &[
          b"FUNCTION".to_vec(),
          b"LOAD".to_vec(),
          b"REPLACE".to_vec(),
          over_lib.into_bytes(),
        ],
        &mut out,
        &token,
      )
      .await
      .unwrap();
    let err_reply = String::from_utf8_lossy(out.as_slice()).into_owned();
    assert!(err_reply.contains("CPU time limit exceeded"), "{err_reply}");

    srv.cpu_policy().set_default(NonZeroU32::new(100).unwrap());
    out.clear();
    srv
      .execute(
        &mut admin,
        &[b"FCALL".to_vec(), b"target_fn".to_vec(), b"0".to_vec()],
        &mut out,
        &token,
      )
      .await
      .unwrap();
    assert_eq!(String::from_utf8_lossy(out.as_slice()), fcall_reply);

    // Retrying with a valid library succeeds and updates the callable version.
    let final_lib = padded_lib("target", "target_fn", 999);
    out.clear();
    srv
      .execute(
        &mut admin,
        &[
          b"FUNCTION".to_vec(),
          b"LOAD".to_vec(),
          b"REPLACE".to_vec(),
          final_lib.into_bytes(),
        ],
        &mut out,
        &token,
      )
      .await
      .unwrap();
    assert_eq!(out.as_slice(), b"$6\r\ntarget\r\n");

    out.clear();
    srv
      .execute(
        &mut admin,
        &[b"FCALL".to_vec(), b"target_fn".to_vec(), b"0".to_vec()],
        &mut out,
        &token,
      )
      .await
      .unwrap();
    assert_eq!(out.as_slice(), b":999\r\n");
  });
}
