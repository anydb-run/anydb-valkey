//! Extended batched read squashing and `MULTI`/`EXEC` read/write segment batching.

use core::num::NonZeroU32;
use std::rc::Rc;

use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::ValkeySession;
use hio::{current_net_core, tcp::TcpStream};

use crate::support::{
  batch::{CountingClient, Metric, ServerHandle, counting_server, read_reply, spawn_server},
  command::{encode_str, run_str},
  peer::send,
};

type CountServer = anydb_valkey_server::ValkeyServer<
  CountingClient,
  anydb_valkey_server::NoopWake,
  anydb_kv_mock::MockCluster,
>;

fn cmd(parts: &[&str]) -> Vec<String> {
  parts.iter().map(|part| (*part).to_owned()).collect()
}

fn refs(command: &[String]) -> Vec<&str> {
  command.iter().map(String::as_str).collect()
}

async fn seed_commands(server: &CountServer, seed: &[Vec<String>]) {
  let mut session = ValkeySession::new(RespVersion::Resp2, 1, [7; 16], 0);
  assert_eq!(
    run_str(server, &mut session, &["AUTH", "alice@acme", "secret"])
      .await
      .0,
    b"+OK\r\n"
  );
  for command in seed {
    let reply = run_str(server, &mut session, &refs(command)).await.0;
    assert!(
      reply.starts_with(b"+") || reply.starts_with(b":"),
      "seed failed for {:?}: {:?}",
      command,
      String::from_utf8_lossy(&reply)
    );
  }
}

fn base_seed() -> Vec<Vec<String>> {
  let mut seed = vec![
    cmd(&["SET", "key:str", "hello"]),
    cmd(&["SET", "key:int", "42"]),
    cmd(&["HSET", "h:in", "f1", "v1", "f2", "v2"]),
    cmd(&["SADD", "s:in", "a", "b", "c"]),
    cmd(&["ZADD", "z:in", "1.5", "a", "2", "b"]),
  ];
  let mut hset = vec!["HSET".to_owned(), "h:ext".to_owned()];
  let mut sadd = vec!["SADD".to_owned(), "s:ext".to_owned()];
  let mut zadd = vec!["ZADD".to_owned(), "z:ext".to_owned()];
  for idx in 0..70 {
    hset.push(format!("f{idx}"));
    hset.push(format!("ev{idx}"));
    sadd.push(format!("m{idx}"));
    zadd.push(format!("{}", idx as f64 + 0.5));
    zadd.push(format!("m{idx}"));
  }
  seed.push(hset);
  seed.push(sadd);
  seed.push(zadd);
  seed
}

fn extended_read_workload() -> Vec<Vec<String>> {
  vec![
    cmd(&["GET", "key:str"]),
    cmd(&["STRLEN", "key:str"]),
    cmd(&["STRLEN", "key:int"]),
    cmd(&["STRLEN", "missing:key"]),
    cmd(&["STRLEN", "h:in"]),
    cmd(&["EXISTS", "key:str"]),
    cmd(&["TTL", "key:str"]),
    cmd(&["PTTL", "key:str"]),
    cmd(&["HGET", "h:in", "f1"]),
    cmd(&["HGET", "h:ext", "f65"]),
    cmd(&["HEXISTS", "h:in", "f1"]),
    cmd(&["HEXISTS", "h:in", "nope"]),
    cmd(&["HEXISTS", "h:ext", "f65"]),
    cmd(&["HEXISTS", "h:ext", "f0"]),
    cmd(&["HEXISTS", "h:ext", "nope"]),
    cmd(&["HLEN", "h:in"]),
    cmd(&["HLEN", "h:ext"]),
    cmd(&["HLEN", "missing:key"]),
    cmd(&["HLEN", "key:str"]),
    cmd(&["SISMEMBER", "s:in", "a"]),
    cmd(&["SISMEMBER", "s:in", "z"]),
    cmd(&["SISMEMBER", "s:ext", "m65"]),
    cmd(&["SISMEMBER", "s:ext", "nope"]),
    cmd(&["SCARD", "s:in"]),
    cmd(&["SCARD", "s:ext"]),
    cmd(&["SCARD", "key:str"]),
    cmd(&["ZSCORE", "z:in", "a"]),
    cmd(&["ZSCORE", "z:in", "b"]),
    cmd(&["ZSCORE", "z:in", "nope"]),
    cmd(&["ZSCORE", "z:ext", "m65"]),
    cmd(&["ZSCORE", "z:ext", "nope"]),
    cmd(&["ZSCORE", "key:str", "a"]),
    cmd(&["ZCARD", "z:in"]),
    cmd(&["ZCARD", "z:ext"]),
    cmd(&["ZCARD", "missing:key"]),
    cmd(&["ZCARD", "key:str"]),
    cmd(&["GET", "h:in"]),
  ]
}

async fn tcp_login(handle: &ServerHandle, buf: &mut Vec<u8>) -> TcpStream {
  let mut io = TcpStream::connect(current_net_core(), handle.addr)
    .await
    .expect("connect");
  send(&mut io, &encode_str(&["AUTH", "alice@acme", "secret"]))
    .await
    .expect("auth");
  assert_eq!(read_reply(&mut io, buf).await, b"+OK\r\n");
  io
}

async fn tcp_run_sequential(
  io: &mut TcpStream,
  buf: &mut Vec<u8>,
  commands: &[Vec<String>],
) -> Vec<Vec<u8>> {
  let mut replies = Vec::with_capacity(commands.len());
  for command in commands {
    send(io, &encode_str(&refs(command))).await.expect("send");
    replies.push(read_reply(io, buf).await);
  }
  replies
}

async fn tcp_run_pipeline(
  io: &mut TcpStream,
  buf: &mut Vec<u8>,
  commands: &[Vec<String>],
) -> Vec<Vec<u8>> {
  let mut pipeline = Vec::new();
  for command in commands {
    pipeline.extend_from_slice(&encode_str(&refs(command)));
  }
  send(io, &pipeline).await.expect("pipeline");
  let mut replies = Vec::with_capacity(commands.len());
  for _ in commands {
    replies.push(read_reply(io, buf).await);
  }
  replies
}

#[hio::test]
async fn pipeline_extended_read_commands_coalesce_and_match_sequential() {
  let metric = Rc::new(Metric::default());
  let server = counting_server(Rc::clone(&metric));
  let handle = spawn_server(server).expect("loopback server");
  let mut buf = Vec::new();
  let mut io = tcp_login(&handle, &mut buf).await;

  let seed = base_seed();
  let seed_replies = tcp_run_sequential(&mut io, &mut buf, &seed).await;
  assert!(
    seed_replies
      .iter()
      .all(|reply| reply.starts_with(b"+") || reply.starts_with(b":"))
  );

  let workload = extended_read_workload();
  metric.reset();
  let expected = tcp_run_sequential(&mut io, &mut buf, &workload).await;
  let seq_get = metric.get_call.get();
  assert!(
    seq_get >= workload.len() as u64,
    "sequential baseline must touch storage per command: {seq_get}"
  );

  metric.reset();
  let batch = tcp_run_pipeline(&mut io, &mut buf, &workload).await;
  let batch_get = metric.get_call.get();
  assert_eq!(
    batch, expected,
    "batched replies must match sequential replies"
  );
  assert!(
    batch_get > 0,
    "batched path must still count real storage calls"
  );
  assert!(
    batch_get * 2 < seq_get,
    "batched reads must coalesce: batch={batch_get}, seq={seq_get}"
  );
  assert!(
    metric.max_batch.get() >= workload.len(),
    "one metadata batch must carry every read key: {}",
    metric.max_batch.get()
  );

  drop(io);
  handle.stop.trigger();
}

#[hio::test]
async fn pipeline_extended_read_acl_denial_truncates_and_continues() {
  let metric = Rc::new(Metric::default());
  let server = counting_server(Rc::clone(&metric));
  let handle = spawn_server(server).expect("loopback server");
  let mut buf = Vec::new();
  let mut io = tcp_login(&handle, &mut buf).await;

  let setup = vec![
    cmd(&["SET", "allow:s", "abc"]),
    cmd(&["HSET", "allow:h", "f", "v"]),
    cmd(&["SADD", "allow:set", "m"]),
    cmd(&["ZADD", "allow:z", "2", "m"]),
    cmd(&["SET", "secret", "s"]),
    cmd(&[
      "ACL",
      "SETUSER",
      "limited",
      "on",
      ">pw",
      "~allow:*",
      "+get",
      "+strlen",
      "+hexists",
      "+hlen",
      "+sismember",
      "+scard",
      "+zscore",
      "+zcard",
      "+hget",
      "+exists",
      "+ttl",
      "+pttl",
    ]),
  ];
  let setup_replies = tcp_run_sequential(&mut io, &mut buf, &setup).await;
  assert!(
    setup_replies
      .iter()
      .all(|reply| reply.starts_with(b"+") || reply.starts_with(b":"))
  );
  send(&mut io, &encode_str(&["AUTH", "limited", "pw"]))
    .await
    .expect("auth");
  assert_eq!(read_reply(&mut io, &mut buf).await, b"+OK\r\n");

  let workload = vec![
    cmd(&["STRLEN", "allow:s"]),
    cmd(&["HEXISTS", "allow:h", "f"]),
    cmd(&["HLEN", "allow:h"]),
    cmd(&["STRLEN", "secret"]),
    cmd(&["SISMEMBER", "allow:set", "m"]),
    cmd(&["SCARD", "allow:set"]),
    cmd(&["ZSCORE", "allow:z", "m"]),
    cmd(&["ZCARD", "allow:z"]),
    cmd(&["STRLEN", "allow:s"]),
  ];
  metric.reset();
  let replies = tcp_run_pipeline(&mut io, &mut buf, &workload).await;
  assert_eq!(replies[0], b":3\r\n");
  assert_eq!(replies[1], b":1\r\n");
  assert_eq!(replies[2], b":1\r\n");
  assert!(replies[3].starts_with(b"-NOPERM"));
  assert_eq!(replies[4], b":1\r\n");
  assert_eq!(replies[5], b":1\r\n");
  assert_eq!(replies[6], b"$1\r\n2\r\n");
  assert_eq!(replies[7], b":1\r\n");
  assert_eq!(replies[8], b":3\r\n");
  assert!(
    metric.max_batch.get() >= 3,
    "the three allowed prefix commands must coalesce: {}",
    metric.max_batch.get()
  );

  drop(io);
  handle.stop.trigger();
}

fn exec_workload() -> Vec<Vec<String>> {
  let mut workload = vec![
    cmd(&["SET", "mw:a", "first"]),
    cmd(&["GET", "mw:a"]),
    cmd(&["SET", "mw:b", "bee"]),
    cmd(&["STRLEN", "mw:b"]),
    cmd(&["SET", "mw:a", "second-longer"]),
    cmd(&["GET", "mw:a"]),
    cmd(&["STRLEN", "mw:a"]),
    cmd(&["DEL", "key:str"]),
    cmd(&["GET", "key:str"]),
    cmd(&["HLEN", "h:ext"]),
    cmd(&["HEXISTS", "h:ext", "f65"]),
    cmd(&["SISMEMBER", "s:ext", "m65"]),
    cmd(&["SCARD", "s:ext"]),
    cmd(&["ZSCORE", "z:ext", "m65"]),
    cmd(&["ZCARD", "z:ext"]),
    cmd(&["GET", "key:int"]),
    cmd(&["STRLEN", "key:str"]),
    cmd(&["HGET", "h:in", "f1"]),
    cmd(&["EXISTS", "key:str"]),
    cmd(&["TTL", "key:str"]),
    cmd(&["PTTL", "key:str"]),
    cmd(&["STRLEN", "h:in"]),
  ];
  for idx in 0..16 {
    workload.push(cmd(&["SET", &format!("w{idx}"), &format!("v{idx}")]));
  }
  workload.extend([
    cmd(&["SELECT", "1"]),
    cmd(&["SET", "sdb", "db1"]),
    cmd(&["GET", "sdb"]),
    cmd(&["SELECT", "0"]),
    cmd(&["GET", "sdb"]),
    cmd(&["GET", "mw:a"]),
  ]);
  workload
}

#[hio::test]
async fn multi_exec_read_and_write_segments_coalesce_with_exact_parity() {
  let ref_metric = Rc::new(Metric::default());
  let ref_server = counting_server(Rc::clone(&ref_metric));
  let batch_metric = Rc::new(Metric::default());
  let batch_server = counting_server(Rc::clone(&batch_metric));
  let seed = base_seed();
  seed_commands(&ref_server, &seed).await;
  seed_commands(&batch_server, &seed).await;

  let workload = exec_workload();
  let mut ref_session = ValkeySession::new(RespVersion::Resp2, 2, [8; 16], 0);
  assert_eq!(
    run_str(
      &ref_server,
      &mut ref_session,
      &["AUTH", "alice@acme", "secret"]
    )
    .await
    .0,
    b"+OK\r\n"
  );
  ref_metric.reset();
  let mut ref_replies = Vec::with_capacity(workload.len());
  for command in &workload {
    ref_replies.push(
      run_str(&ref_server, &mut ref_session, &refs(command))
        .await
        .0,
    );
  }
  let ref_get = ref_metric.get_call.get();
  let ref_prewrite = ref_metric.prewrite_call.get();
  let ref_commit = ref_metric.commit_call.get();
  assert!(ref_get > 0, "sequential read counter must be non-zero");
  assert!(
    ref_prewrite > 16,
    "sequential writes prewrite per command: {ref_prewrite}"
  );

  let mut batch_session = ValkeySession::new(RespVersion::Resp2, 3, [9; 16], 0);
  assert_eq!(
    run_str(
      &batch_server,
      &mut batch_session,
      &["AUTH", "alice@acme", "secret"]
    )
    .await
    .0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_str(&batch_server, &mut batch_session, &["MULTI"])
      .await
      .0,
    b"+OK\r\n"
  );
  for command in &workload {
    assert_eq!(
      run_str(&batch_server, &mut batch_session, &refs(command))
        .await
        .0,
      b"+QUEUED\r\n"
    );
  }
  batch_metric.reset();
  let exec_reply = run_str(&batch_server, &mut batch_session, &["EXEC"])
    .await
    .0;
  let batch_get = batch_metric.get_call.get();
  let batch_prewrite = batch_metric.prewrite_call.get();
  let batch_commit = batch_metric.commit_call.get();

  let mut expected = format!("*{}\r\n", ref_replies.len()).into_bytes();
  for reply in &ref_replies {
    expected.extend_from_slice(reply);
  }
  assert_eq!(
    exec_reply,
    expected,
    "batched EXEC replies must equal sequential replies: {}",
    String::from_utf8_lossy(&exec_reply)
  );
  assert!(batch_get > 0, "batched EXEC must still read metadata");
  assert!(
    batch_get * 2 < ref_get,
    "EXEC read/write batching must reduce reads: batch={batch_get}, ref={ref_get}"
  );
  assert!(
    batch_prewrite > 0 && batch_prewrite <= 2 && batch_prewrite < ref_prewrite,
    "EXEC must commit data once plus at most the db-map row: {batch_prewrite}"
  );
  assert!(
    batch_commit <= ref_commit,
    "batched commit count must not exceed sequential: batch={batch_commit}, ref={ref_commit}"
  );

  assert_eq!(
    run_str(&batch_server, &mut batch_session, &["GET", "mw:a"])
      .await
      .0,
    b"$13\r\nsecond-longer\r\n"
  );
  assert_eq!(
    run_str(&batch_server, &mut batch_session, &["GET", "w15"])
      .await
      .0,
    b"$3\r\nv15\r\n"
  );
  assert_eq!(
    run_str(&batch_server, &mut batch_session, &["GET", "key:str"])
      .await
      .0,
    b"$-1\r\n"
  );
  assert_eq!(
    run_str(&batch_server, &mut batch_session, &["SELECT", "1"])
      .await
      .0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_str(&batch_server, &mut batch_session, &["GET", "sdb"])
      .await
      .0,
    b"$3\r\ndb1\r\n"
  );
}

#[hio::test]
async fn multi_exec_cpu_limit_aborts_batched_segments_and_rolls_back() {
  let metric = Rc::new(Metric::default());
  let server = counting_server(Rc::clone(&metric));
  metric.reset();
  let mut session = ValkeySession::new(RespVersion::Resp2, 4, [6; 16], 0);
  assert_eq!(
    run_str(&server, &mut session, &["AUTH", "alice@acme", "secret"])
      .await
      .0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_str(&server, &mut session, &["MULTI"]).await.0,
    b"+OK\r\n"
  );
  for command in [
    cmd(&["SET", "cw:pre", "v"]),
    cmd(&["GET", "cw:m1"]),
    cmd(&["GET", "cw:m2"]),
    cmd(&["GET", "cw:m3"]),
    cmd(&["SET", "cw:post", "v"]),
  ] {
    assert_eq!(
      run_str(&server, &mut session, &refs(&command)).await.0,
      b"+QUEUED\r\n"
    );
  }
  server
    .cpu_policy()
    .set_default(NonZeroU32::new(225).unwrap());
  metric.reset();
  metric.cpu_burn_ms.set(50);
  let reply = run_str(&server, &mut session, &["EXEC"]).await.0;
  let text = String::from_utf8_lossy(&reply);
  assert!(text.starts_with("*5\r\n"), "EXEC reply shape: {text}");
  assert!(text.contains("+OK\r\n"), "first segment succeeded: {text}");
  assert_eq!(
    text.matches("CPU time limit exceeded").count(),
    4,
    "every remaining slot must report the limit: {text}"
  );
  assert_eq!(
    metric.get_call.get(),
    5,
    "four write setup reads plus one read meta batch must not replay per command"
  );
  server
    .cpu_policy()
    .set_default(NonZeroU32::new(1_000).unwrap());
  metric.cpu_burn_ms.set(0);
  for key in ["cw:pre", "cw:post", "cw:m1", "cw:m2", "cw:m3"] {
    assert_eq!(
      run_str(&server, &mut session, &["GET", key]).await.0,
      b"$-1\r\n",
      "aborted transaction must leave no write for {key}"
    );
  }
  assert_eq!(
    run_str(&server, &mut session, &["PING"]).await.0,
    b"+PONG\r\n"
  );
}

#[hio::test]
async fn multi_exec_watch_conflict_still_aborts_batched_writes() {
  let metric = Rc::new(Metric::default());
  let server = counting_server(metric);
  let mut writer = ValkeySession::new(RespVersion::Resp2, 5, [5; 16], 0);
  let mut other = ValkeySession::new(RespVersion::Resp2, 6, [4; 16], 0);
  for session in [&mut writer, &mut other] {
    assert_eq!(
      run_str(&server, session, &["AUTH", "alice@acme", "secret"])
        .await
        .0,
      b"+OK\r\n"
    );
  }
  assert_eq!(
    run_str(&server, &mut writer, &["SET", "wk", "v0"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_str(&server, &mut writer, &["WATCH", "wk"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_str(&server, &mut writer, &["MULTI"]).await.0,
    b"+OK\r\n"
  );
  for command in [
    cmd(&["SET", "wk", "v1"]),
    cmd(&["SET", "wk2", "v2"]),
    cmd(&["SET", "wk3", "v3"]),
  ] {
    assert_eq!(
      run_str(&server, &mut writer, &refs(&command)).await.0,
      b"+QUEUED\r\n"
    );
  }
  assert_eq!(
    run_str(&server, &mut other, &["SET", "wk", "other"])
      .await
      .0,
    b"+OK\r\n"
  );
  assert_eq!(run_str(&server, &mut writer, &["EXEC"]).await.0, b"*-1\r\n");
  assert_eq!(
    run_str(&server, &mut writer, &["GET", "wk"]).await.0,
    b"$5\r\nother\r\n"
  );
  assert_eq!(
    run_str(&server, &mut writer, &["GET", "wk2"]).await.0,
    b"$-1\r\n"
  );
  assert_eq!(
    run_str(&server, &mut writer, &["GET", "wk3"]).await.0,
    b"$-1\r\n"
  );
}
