//! Single-node `CLUSTER` command family, ACL classification and slot routing.

use anydb_valkey_proto::{AclCatFlags, CmdFlags, RespVersion, command_spec_sub};
use anydb_valkey_server::{
  AclPolicy, ValkeySession,
  cmd_table::{RouteFlag, RouteKind, resolve, route_text},
};

use crate::support::{
  command::{default_session, run_cmd, run_str, run_text, session_with_version, text},
  snapshot::{MockServer, auth, mock_server, server_from},
};

const DISABLED: &str = "-ERR This instance has cluster support disabled\r\n";

fn session(client_id: u64) -> ValkeySession {
  ValkeySession::new(RespVersion::Resp2, client_id, [9; 16], 0)
}

fn policy(clause_li: &[&[u8]]) -> AclPolicy {
  let mut policy = AclPolicy::default();
  for clause in clause_li {
    policy.apply_clause(clause).expect("acl clause");
  }
  policy
}

fn bulk_body(raw: &[u8]) -> Vec<u8> {
  let body = raw.strip_prefix(b"$").expect("bulk reply");
  let split = body
    .windows(2)
    .position(|pair| pair == b"\r\n")
    .expect("bulk header");
  let len: usize = text(&body[..split]).parse().expect("bulk length");
  body[split + 2..split + 2 + len].to_vec()
}

async fn run_wire(server: &MockServer, session: &mut ValkeySession, arg_li: &[&str]) -> Vec<u8> {
  let (out, _) = run_str(server, session, arg_li).await;
  out
}

async fn myid(server: &MockServer, session: &mut ValkeySession) -> String {
  let out = run_wire(server, session, &["CLUSTER", "MYID"]).await;
  text(&bulk_body(&out))
}

#[test]
fn cluster_routes_and_catalogue_flags_are_split_by_read_and_write() {
  let route = resolve(b"CLUSTER").expect("CLUSTER route");
  assert_eq!(route.kind, RouteKind::Cluster);
  assert!(route.flag.contains(RouteFlag::CONTAINER));
  assert!(route.cat.contains(AclCatFlags::SLOW));
  assert_eq!(route_text(b"cluster"), Some("cluster"));

  let keyslot = command_spec_sub(b"CLUSTER", b"KEYSLOT").expect("KEYSLOT spec");
  assert!(keyslot.command_flag.contains(CmdFlags::CMD_READONLY));
  assert!(keyslot.acl_cat.contains(AclCatFlags::READ));
  let addslots = command_spec_sub(b"CLUSTER", b"ADDSLOTS").expect("ADDSLOTS spec");
  assert!(addslots.command_flag.contains(CmdFlags::CMD_WRITE));
  assert!(addslots.acl_cat.contains(AclCatFlags::WRITE));
}

#[test]
fn cluster_acl_policy_separates_read_subcommands_and_topology_changes() {
  let read = policy(&[b"-@all", b"+@read"]);
  for sub in [
    b"KEYSLOT".as_slice(),
    b"SLOTS",
    b"SHARDS",
    b"NODES",
    b"INFO",
    b"MYID",
    b"MYSHARDID",
    b"COUNTKEYSINSLOT",
    b"GETKEYSINSLOT",
    b"REPLICAS",
    b"HELP",
  ] {
    assert!(
      read.allows_command_sub(b"CLUSTER", Some(sub)),
      "read policy rejected CLUSTER {}",
      text(sub)
    );
  }
  for sub in [
    b"ADDSLOTS".as_slice(),
    b"DELSLOTS",
    b"MEET",
    b"SETSLOT",
    b"RESET",
  ] {
    assert!(
      !read.allows_command_sub(b"CLUSTER", Some(sub)),
      "read policy admitted CLUSTER {}",
      text(sub)
    );
  }
  let write = policy(&[b"-@all", b"+@write"]);
  assert!(!write.allows_command_sub(b"CLUSTER", Some(b"KEYSLOT")));
  assert!(!write.allows_command_sub(b"CLUSTER", Some(b"SLOTS")));
  assert!(write.allows_command_sub(b"CLUSTER", Some(b"ADDSLOTS")));
  assert!(write.allows_command_sub(b"CLUSTER", Some(b"SETSLOT")));
}

#[hio::test]
async fn cluster_acl_gate_allows_read_only_user_and_denies_topology_change() {
  let server = server_from(auth(&["-@all", "+@read"]));
  let mut read_session = session(1);
  let (out, _) = run_text(
    &server,
    &mut read_session,
    &["AUTH", "alice@acme", "secret"],
  )
  .await;
  assert_eq!(out, "+OK\r\n");
  let (out, _) = run_text(&server, &mut read_session, &["CLUSTER", "KEYSLOT", "foo"]).await;
  assert_eq!(out, ":12182\r\n");
  let (out, _) = run_text(&server, &mut read_session, &["CLUSTER", "SLOTS"]).await;
  assert!(!out.starts_with('-'), "CLUSTER SLOTS denied: {out}");
  let (out, _) = run_text(&server, &mut read_session, &["CLUSTER", "ADDSLOTS", "0"]).await;
  assert!(out.starts_with("-NOPERM"), "ADDSLOTS must be denied: {out}");

  let write_server = server_from(auth(&["-@all", "+@write"]));
  let mut write_session = session(2);
  let (out, _) = run_text(
    &write_server,
    &mut write_session,
    &["AUTH", "alice@acme", "secret"],
  )
  .await;
  assert_eq!(out, "+OK\r\n");
  let (out, _) = run_text(
    &write_server,
    &mut write_session,
    &["CLUSTER", "KEYSLOT", "foo"],
  )
  .await;
  assert!(out.starts_with("-NOPERM"), "KEYSLOT must be denied: {out}");
}

#[hio::test]
async fn keyslot_matches_valkey_crc16_and_hashtag_rule() {
  let server = mock_server();
  let mut session = default_session(&server, 11).await;
  let case_li = [
    ("foo", 12_182),
    ("bar", 5_061),
    ("{foo}bar", 12_182),
    ("{user1000}.following", 3_443),
    ("{user1000}.followers", 3_443),
    ("foo{bar}{zap}", 5_061),
    ("foo{}bar", 14_292),
    ("foo{bar", 15_278),
    ("{{a}}", 10_276),
    ("{}{foo}", 2_263),
    ("SomeKey", 770),
    ("", 0),
  ];
  for (key, slot) in case_li {
    let (out, _) = run_text(&server, &mut session, &["CLUSTER", "KEYSLOT", key]).await;
    assert_eq!(out, format!(":{slot}\r\n"), "key {key:?}");
  }
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[b"cluster".as_slice(), b"keyslot", b"foo{bar}{zap}"],
  )
  .await;
  assert_eq!(out, b":5061\r\n");
}

#[hio::test]
async fn topology_replies_are_single_node_self_consistent() {
  let server = mock_server();
  let mut resp2 = default_session(&server, 21).await;
  let node_id = myid(&server, &mut resp2).await;
  let shard_out = run_wire(&server, &mut resp2, &["CLUSTER", "MYSHARDID"]).await;
  let shard_id = text(&bulk_body(&shard_out));
  assert_eq!(node_id.len(), 40);
  assert_eq!(shard_id.len(), 40);
  assert!(
    node_id
      .bytes()
      .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
  );
  assert!(
    shard_id
      .bytes()
      .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
  );

  let slots = run_wire(&server, &mut resp2, &["CLUSTER", "SLOTS"]).await;
  let expected_slots = format!(
    "*1\r\n*3\r\n:0\r\n:16383\r\n*4\r\n$9\r\n127.0.0.1\r\n:6379\r\n$40\r\n{node_id}\r\n*0\r\n"
  );
  assert_eq!(text(&slots), expected_slots);

  let shards = run_wire(&server, &mut resp2, &["CLUSTER", "SHARDS"]).await;
  let expected_shards = format!(
    "*1\r\n*6\r\n$5\r\nslots\r\n*2\r\n:0\r\n:16383\r\n$5\r\nnodes\r\n*1\r\n*14\r\n\
     $2\r\nid\r\n$40\r\n{node_id}\r\n\
     $4\r\nport\r\n:6379\r\n\
     $2\r\nip\r\n$9\r\n127.0.0.1\r\n\
     $8\r\nendpoint\r\n$9\r\n127.0.0.1\r\n\
     $4\r\nrole\r\n$6\r\nmaster\r\n\
     $18\r\nreplication-offset\r\n:0\r\n\
     $6\r\nhealth\r\n$6\r\nonline\r\n\
     $2\r\nid\r\n$40\r\n{shard_id}\r\n"
  );
  assert_eq!(text(&shards), expected_shards);

  let nodes = run_wire(&server, &mut resp2, &["CLUSTER", "NODES"]).await;
  let nodes_line =
    format!("{node_id} 127.0.0.1:6379@16379 myself,master - 0 0 0 connected 0-16383\n");
  assert_eq!(text(&bulk_body(&nodes)), nodes_line);

  let info = run_wire(&server, &mut resp2, &["CLUSTER", "INFO"]).await;
  let info_text = text(&bulk_body(&info));
  for field in [
    "cluster_state:ok\r\n",
    "cluster_slots_assigned:16384\r\n",
    "cluster_slots_ok:16384\r\n",
    "cluster_known_nodes:1\r\n",
    "cluster_size:1\r\n",
    "cluster_config_save_status:ok\r\n",
  ] {
    assert!(
      info_text.contains(field),
      "missing {field:?} in {info_text:?}"
    );
  }

  let mut resp3 = session_with_version(&server, RespVersion::Resp3, 22).await;
  let slots3 = run_wire(&server, &mut resp3, &["CLUSTER", "SLOTS"]).await;
  let expected_slots3 = format!(
    "*1\r\n*3\r\n:0\r\n:16383\r\n*4\r\n$9\r\n127.0.0.1\r\n:6379\r\n$40\r\n{node_id}\r\n%0\r\n"
  );
  assert_eq!(text(&slots3), expected_slots3);
  let nodes3 = run_wire(&server, &mut resp3, &["CLUSTER", "NODES"]).await;
  let expected_nodes3 = format!("={}\r\ntxt:{nodes_line}\r\n", nodes_line.len() + 4);
  assert_eq!(text(&nodes3), expected_nodes3);
  let info3 = run_wire(&server, &mut resp3, &["CLUSTER", "INFO"]).await;
  assert!(text(&info3).starts_with('='));
  assert!(text(&info3).contains("txt:cluster_state:ok\r\n"));
}

#[hio::test]
async fn count_and_get_keys_in_slot_cover_selected_database() {
  let server = mock_server();
  let mut session = default_session(&server, 31).await;
  let seed_li = [
    ("foo", 12_182),
    ("{foo}one", 12_182),
    ("{foo}two", 12_182),
    ("bar", 5_061),
  ];
  for (key, _) in seed_li {
    let out = run_wire(&server, &mut session, &["SET", key, "v"]).await;
    assert_eq!(out, b"+OK\r\n");
  }
  assert_eq!(
    run_wire(
      &server,
      &mut session,
      &["CLUSTER", "COUNTKEYSINSLOT", "12182"]
    )
    .await,
    b":3\r\n"
  );
  assert_eq!(
    run_wire(
      &server,
      &mut session,
      &["CLUSTER", "COUNTKEYSINSLOT", "5061"]
    )
    .await,
    b":1\r\n"
  );
  assert_eq!(
    run_wire(&server, &mut session, &["CLUSTER", "COUNTKEYSINSLOT", "0"]).await,
    b":0\r\n"
  );

  let two = run_wire(
    &server,
    &mut session,
    &["CLUSTER", "GETKEYSINSLOT", "12182", "2"],
  )
  .await;
  let two_text = text(&two);
  assert!(two_text.starts_with("*2\r\n"), "{two_text:?}");
  let two_cnt = ["foo", "{foo}one", "{foo}two"]
    .into_iter()
    .filter(|key| two_text.contains(&format!("${}\r\n{key}\r\n", key.len())))
    .count();
  assert_eq!(two_cnt, 2, "unexpected keys in {two_text:?}");

  let all = run_wire(
    &server,
    &mut session,
    &["CLUSTER", "GETKEYSINSLOT", "12182", "10"],
  )
  .await;
  let all_text = text(&all);
  assert!(all_text.starts_with("*3\r\n"), "{all_text:?}");
  for key in ["foo", "{foo}one", "{foo}two"] {
    assert!(
      all_text.contains(&format!("${}\r\n{key}\r\n", key.len())),
      "missing {key:?} in {all_text:?}"
    );
  }
  assert_eq!(
    run_wire(
      &server,
      &mut session,
      &["CLUSTER", "GETKEYSINSLOT", "12182", "0"]
    )
    .await,
    b"*0\r\n"
  );

  assert_eq!(
    run_wire(&server, &mut session, &["SELECT", "1"]).await,
    b"+OK\r\n"
  );
  assert_eq!(
    run_wire(&server, &mut session, &["SET", "foo", "other"]).await,
    b"+OK\r\n"
  );
  assert_eq!(
    run_wire(
      &server,
      &mut session,
      &["CLUSTER", "COUNTKEYSINSLOT", "12182"]
    )
    .await,
    b":1\r\n"
  );
  assert_eq!(
    run_wire(
      &server,
      &mut session,
      &["CLUSTER", "GETKEYSINSLOT", "12182", "5"]
    )
    .await,
    b"*1\r\n$3\r\nfoo\r\n"
  );
}

#[hio::test]
async fn replicas_and_unknown_node_follow_valkey_errors() {
  let server = mock_server();
  let mut session = default_session(&server, 41).await;
  let node_id = myid(&server, &mut session).await;
  assert_eq!(
    run_wire(
      &server,
      &mut session,
      &["CLUSTER", "REPLICAS", node_id.as_str()]
    )
    .await,
    b"*0\r\n"
  );
  assert_eq!(
    run_wire(
      &server,
      &mut session,
      &["CLUSTER", "SLAVES", node_id.as_str()]
    )
    .await,
    b"*0\r\n"
  );
  let unknown = "0123456789abcdef0123456789abcdef01234567";
  assert_eq!(
    text(&run_wire(&server, &mut session, &["CLUSTER", "REPLICAS", unknown]).await),
    format!("-ERR Unknown node {unknown}\r\n")
  );
  assert_eq!(
    text(&run_wire(&server, &mut session, &["CLUSTER", "REPLICAS", "bad"]).await),
    "-ERR Unknown node bad\r\n"
  );
}

#[hio::test]
async fn help_lists_subcommands_as_status_lines() {
  let server = mock_server();
  let mut session = default_session(&server, 51).await;
  let out = run_wire(&server, &mut session, &["CLUSTER", "HELP"]).await;
  let body = text(&out);
  assert!(
    body
      .starts_with("*66\r\n+CLUSTER <subcommand> [<arg> [value] [opt] ...]. Subcommands are:\r\n"),
    "{body:?}"
  );
  for line in [
    "+COUNTKEYSINSLOT <slot>\r\n",
    "+GETKEYSINSLOT <slot> <count>\r\n",
    "+KEYSLOT <key>\r\n",
    "+MYSHARDID\r\n",
    "+SLOTS\r\n",
    "+SHARDS\r\n",
    "+ADDSLOTS <slot> [<slot> ...]\r\n",
  ] {
    assert!(body.contains(line), "missing {line:?}");
  }
  assert!(body.ends_with("+HELP\r\n+    Print this help.\r\n"));
}

#[hio::test]
async fn invalid_arguments_and_unknown_subcommands_are_rejected() {
  let server = mock_server();
  let mut session = default_session(&server, 61).await;
  assert_eq!(
    text(&run_wire(&server, &mut session, &["CLUSTER"]).await),
    "-ERR wrong number of arguments for 'CLUSTER' command\r\n"
  );
  for arg_li in [
    &["CLUSTER", "NOPE"][..],
    &["CLUSTER", "NOPE", "x"][..],
    &["CLUSTER", "KEYSLOT"][..],
    &["CLUSTER", "KEYSLOT", "a", "b"][..],
    &["CLUSTER", "SLOTS", "extra"][..],
    &["CLUSTER", "HELP", "extra"][..],
    &["CLUSTER", "REPLICAS"][..],
  ] {
    let sub = arg_li[1];
    assert_eq!(
      text(&run_wire(&server, &mut session, arg_li).await),
      format!(
        "-ERR unknown subcommand or wrong number of arguments for '{sub}'. Try CLUSTER HELP.\r\n"
      ),
      "{arg_li:?}"
    );
  }
  assert_eq!(
    text(&run_wire(&server, &mut session, &["CLUSTER", "COUNTKEYSINSLOT", "x"]).await),
    "-ERR value is not an integer or out of range\r\n"
  );
  assert_eq!(
    text(&run_wire(&server, &mut session, &["CLUSTER", "COUNTKEYSINSLOT", "-1"]).await),
    "-ERR Invalid slot\r\n"
  );
  assert_eq!(
    text(
      &run_wire(
        &server,
        &mut session,
        &["CLUSTER", "COUNTKEYSINSLOT", "16384"]
      )
      .await
    ),
    "-ERR Invalid slot\r\n"
  );
  assert_eq!(
    text(
      &run_wire(
        &server,
        &mut session,
        &["CLUSTER", "GETKEYSINSLOT", "x", "1"]
      )
      .await
    ),
    "-ERR value is not an integer or out of range\r\n"
  );
  assert_eq!(
    text(
      &run_wire(
        &server,
        &mut session,
        &["CLUSTER", "GETKEYSINSLOT", "0", "x"]
      )
      .await
    ),
    "-ERR value is not an integer or out of range\r\n"
  );
  assert_eq!(
    text(
      &run_wire(
        &server,
        &mut session,
        &["CLUSTER", "GETKEYSINSLOT", "0", "-1"]
      )
      .await
    ),
    "-ERR Invalid slot or number of keys\r\n"
  );
  assert_eq!(
    text(
      &run_wire(
        &server,
        &mut session,
        &["CLUSTER", "GETKEYSINSLOT", "16384", "1"]
      )
      .await
    ),
    "-ERR Invalid slot or number of keys\r\n"
  );
}

#[hio::test]
async fn topology_change_subcommands_are_explicitly_disabled() {
  let server = mock_server();
  let mut session = default_session(&server, 71).await;
  let node_id = myid(&server, &mut session).await;
  let case_li: [&[&str]; 17] = [
    &["CLUSTER", "ADDSLOTS", "0"],
    &["CLUSTER", "ADDSLOTSRANGE", "0", "1"],
    &["CLUSTER", "BUMPEPOCH"],
    &["CLUSTER", "CANCELSLOTMIGRATIONS"],
    &["CLUSTER", "DELSLOTS", "0"],
    &["CLUSTER", "DELSLOTSRANGE", "0", "1"],
    &["CLUSTER", "FAILOVER"],
    &["CLUSTER", "FLUSHSLOT", "0"],
    &["CLUSTER", "FLUSHSLOTS"],
    &["CLUSTER", "FORGET", node_id.as_str()],
    &["CLUSTER", "MEET", "127.0.0.1", "7000"],
    &["CLUSTER", "REPLICATE", node_id.as_str()],
    &["CLUSTER", "RESET"],
    &["CLUSTER", "SAVECONFIG"],
    &["CLUSTER", "SET-CONFIG-EPOCH", "1"],
    &["CLUSTER", "SETSLOT", "0", "STABLE"],
    &["CLUSTER", "SYNCSLOTS", "BEGIN"],
  ];
  for arg_li in case_li {
    assert_eq!(
      text(&run_wire(&server, &mut session, arg_li).await),
      DISABLED,
      "{arg_li:?}"
    );
  }
  for arg_li in [
    &["CLUSTER", "LINKS"][..],
    &["CLUSTER", "SLOT-STATS", "SLOTS", "1"][..],
  ] {
    assert_eq!(
      text(&run_wire(&server, &mut session, arg_li).await),
      DISABLED,
      "{arg_li:?}"
    );
  }
}

#[hio::test]
async fn lua_redis_call_reuses_cluster_replies_and_read_only_gates() {
  let server = mock_server();
  let mut session = default_session(&server, 81).await;
  let node_id = myid(&server, &mut session).await;

  let (out, _) = run_text(
    &server,
    &mut session,
    &["EVAL", "return redis.call('CLUSTER','KEYSLOT','foo')", "0"],
  )
  .await;
  assert_eq!(out, ":12182\r\n");

  let (out, _) = run_str(
    &server,
    &mut session,
    &["EVAL", "return redis.call('CLUSTER','MYID')", "0"],
  )
  .await;
  assert_eq!(text(&bulk_body(&out)), node_id);

  let (out, _) = run_text(
    &server,
    &mut session,
    &[
      "EVAL_RO",
      "return redis.call('CLUSTER','KEYSLOT','{foo}bar')",
      "0",
    ],
  )
  .await;
  assert_eq!(out, ":12182\r\n");

  let (out, _) = run_text(
    &server,
    &mut session,
    &[
      "EVAL_RO",
      "return redis.call('CLUSTER','ADDSLOTS','0')",
      "0",
    ],
  )
  .await;
  assert!(
    out.starts_with('-') && out.contains("not allowed"),
    "read-only script must reject topology change: {out}"
  );

  let (out, _) = run_text(
    &server,
    &mut session,
    &["EVAL", "return redis.call('CLUSTER','ADDSLOTS','0')", "0"],
  )
  .await;
  assert!(
    out.starts_with('-') && out.contains("cluster support disabled"),
    "topology change must surface the disabled reply: {out}"
  );

  let (out, _) = run_text(
    &server,
    &mut session,
    &[
      "EVAL",
      "local r = redis.pcall('CLUSTER','NOPE'); return r.err",
      "0",
    ],
  )
  .await;
  assert!(out.contains("unknown subcommand"), "{out}");

  let out = run_wire(&server, &mut session, &["SET", "foo", "v"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_text(
    &server,
    &mut session,
    &[
      "EVAL",
      "return redis.call('CLUSTER','COUNTKEYSINSLOT','12182')",
      "0",
    ],
  )
  .await;
  assert_eq!(out, ":1\r\n");
  let (out, _) = run_text(
    &server,
    &mut session,
    &[
      "EVAL",
      "local k = redis.call('CLUSTER','GETKEYSINSLOT','12182','5'); return k[1]",
      "0",
    ],
  )
  .await;
  assert_eq!(out, "$3\r\nfoo\r\n");
}

#[hio::test]
async fn lua_cluster_acl_checks_subcommand_categories() {
  let server = server_from(auth(&["-@all", "+@scripting", "+@read"]));
  let mut session = session(82);
  let (out, _) = run_text(&server, &mut session, &["AUTH", "alice@acme", "secret"]).await;
  assert_eq!(out, "+OK\r\n");
  let (out, _) = run_text(
    &server,
    &mut session,
    &["EVAL", "return redis.call('CLUSTER','KEYSLOT','foo')", "0"],
  )
  .await;
  assert_eq!(out, ":12182\r\n");
  let (out, _) = run_text(
    &server,
    &mut session,
    &["EVAL", "return redis.call('CLUSTER','ADDSLOTS','0')", "0"],
  )
  .await;
  assert!(
    out.starts_with('-') && out.contains("NOPERM"),
    "Lua topology change must be ACL-denied: {out}"
  );
}
