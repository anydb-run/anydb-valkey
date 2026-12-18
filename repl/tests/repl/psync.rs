use anydb_base::{DatabaseId, OrgId};
use anydb_valkey_proto::{RespDecoder, RespFrame};
use anydb_valkey_repl::{
  Error, MAX_REPL_ARG_BYTES, MAX_REPLICA_ADDRESS_BYTES, OutboundRepl, ReplCfg, ReplIdentity,
  ReplReply, ReplScope, ReplSession, is_repl_id,
};

fn scope() -> ReplScope {
  ReplScope::new(OrgId::new(1), DatabaseId::new(2))
}

fn session() -> ReplSession {
  ReplSession::new(scope())
}

fn identity() -> ReplIdentity {
  ReplIdentity::from_entropy([0xAB; 20])
}

fn repl(max_backlog_bytes: usize) -> OutboundRepl {
  OutboundRepl::with_identity(ReplCfg::new(scope(), max_backlog_bytes), identity()).unwrap()
}

fn decode_one(raw: &[u8]) -> RespFrame<'_> {
  RespDecoder::new(raw).next_frame().unwrap().unwrap()
}

fn repl_id_text(repl: &OutboundRepl) -> String {
  String::from_utf8(repl.identity().repl_id().to_vec()).unwrap()
}

#[test]
fn generated_replid_is_forty_lowercase_hex_and_non_predictable() {
  let first = ReplIdentity::generate().unwrap();
  let second = ReplIdentity::generate().unwrap();
  assert_eq!(first.repl_id().len(), 40);
  assert!(first.repl_id().iter().all(u8::is_ascii_hexdigit));
  assert!(
    first
      .repl_id()
      .iter()
      .all(|byte| !byte.is_ascii_uppercase())
  );
  assert!(is_repl_id(first.repl_id().as_slice()));
  assert_ne!(first.repl_id(), second.repl_id());
  assert_eq!(first.offset(), 0);
  assert_eq!(first.repl_id2(), &[0; 40]);
  assert_eq!(first.second_repl_offset(), 0);
}

#[test]
fn replconf_negotiates_port_capabilities_and_acknowledgements() {
  let mut repl = repl(64);
  let mut session = session();
  let ok = repl
    .handle(&mut session, &[b"REPLCONF", b"listening-port", b"6380"])
    .unwrap();
  assert_eq!(ok, ReplReply::Bytes(b"+OK\r\n".to_vec()));
  assert_eq!(session.listening_port, Some(6380));
  let ok = repl
    .handle(&mut session, &[b"REPLCONF", b"capa", b"eof"])
    .unwrap();
  assert_eq!(ok, ReplReply::Bytes(b"+OK\r\n".to_vec()));
  assert!(session.eof_cap);
  let ok = repl
    .handle(&mut session, &[b"REPLCONF", b"capa", b"psync2"])
    .unwrap();
  assert_eq!(ok, ReplReply::Bytes(b"+OK\r\n".to_vec()));
  assert!(session.psync2_cap);
  let ack = repl
    .handle(&mut session, &[b"REPLCONF", b"ack", b"17"])
    .unwrap();
  assert_eq!(ack, ReplReply::None);
  assert_eq!(session.ack_offset, 17);
  assert!(matches!(
    repl.handle(&mut session, &[b"REPLCONF", b"capa", b"unknown"]),
    Err(Error::Protocol(_))
  ));
  assert!(matches!(
    repl.handle(&mut session, &[b"REPLCONF", b"unknown", b"1"]),
    Err(Error::Protocol(_))
  ));
  assert!(matches!(
    repl.handle(&mut session, &[b"REPLCONF", b"listening-port"]),
    Err(Error::Protocol(_))
  ));
}

#[test]
fn replconf_accepts_the_valkey92_replica_handshake_options() {
  let mut repl = repl(64);
  let mut session = session();
  // A stock Valkey 9.2.1 replica always reports its version and address.
  let ok = repl
    .handle(&mut session, &[b"REPLCONF", b"version", b"9.2.1"])
    .unwrap();
  assert_eq!(ok, ReplReply::Bytes(b"+OK\r\n".to_vec()));
  assert_eq!(session.replica_version, (9_u32 << 16) | (2 << 8) | 1);
  let ok = repl
    .handle(&mut session, &[b"REPLCONF", b"ip-address", b"127.0.0.1"])
    .unwrap();
  assert_eq!(ok, ReplReply::Bytes(b"+OK\r\n".to_vec()));

  // Capabilities this primary does not implement are ignored like upstream.
  for capa in [
    b"dual-channel".as_slice(),
    b"skip-rdb-checksum",
    b"inband-repl",
    b"lz4",
    b"zstd",
  ] {
    let ok = repl
      .handle(&mut session, &[b"REPLCONF", b"capa", capa])
      .unwrap();
    assert_eq!(ok, ReplReply::Bytes(b"+OK\r\n".to_vec()));
  }

  let ok = repl
    .handle(&mut session, &[b"REPLCONF", b"rdb-only", b"1"])
    .unwrap();
  assert_eq!(ok, ReplReply::Bytes(b"+OK\r\n".to_vec()));
  assert!(session.rdb_only);
  let ok = repl
    .handle(&mut session, &[b"REPLCONF", b"rdb-channel", b"0"])
    .unwrap();
  assert_eq!(ok, ReplReply::Bytes(b"+OK\r\n".to_vec()));
  assert!(!session.rdb_channel);

  // `ACK` carries an optional `FACK` pair and never replies.
  let ack = repl
    .handle(&mut session, &[b"REPLCONF", b"ack", b"42", b"fack", b"41"])
    .unwrap();
  assert_eq!(ack, ReplReply::None);
  assert_eq!(session.ack_offset, 42);
  // `GETACK` asks a replica to acknowledge, so a primary stays silent.
  assert_eq!(
    repl
      .handle(&mut session, &[b"REPLCONF", b"getack", b"*"])
      .unwrap(),
    ReplReply::None
  );
}

#[test]
fn replconf_rejects_unimplemented_and_malformed_options() {
  let mut repl = repl(64);
  let mut session = session();
  let long_ip = vec![b'x'; MAX_REPLICA_ADDRESS_BYTES + 1];
  let case_li: Vec<Vec<&[u8]>> = vec![
    vec![b"REPLCONF", b"rdb-filter-only", b"functions"],
    vec![b"REPLCONF", b"set-cluster-node-id", b"node"],
    vec![b"REPLCONF", b"set-rdb-client-id", b"1"],
    vec![b"REPLCONF", b"version", b"9.2"],
    vec![b"REPLCONF", b"version", b"9.2.256"],
    vec![b"REPLCONF", b"version", b"nine.two.one"],
    vec![b"REPLCONF", b"rdb-only", b"2"],
    vec![b"REPLCONF", b"rdb-channel", b"yes"],
    vec![b"REPLCONF", b"ip-address", long_ip.as_slice()],
  ];
  for arg_li in case_li {
    assert!(
      matches!(repl.handle(&mut session, &arg_li), Err(Error::Protocol(_))),
      "{arg_li:?} must be rejected"
    );
  }
}

#[test]
fn psync_resumes_inside_the_backlog_and_falls_back_outside_it() {
  let mut repl = repl(64);
  repl.append(b"0123456789").unwrap();
  let repl_id = repl_id_text(&repl);
  let current_id = *repl.identity().repl_id();
  let mut session = session();
  let reply = repl
    .handle(&mut session, &[b"PSYNC", current_id.as_slice(), b"5"])
    .unwrap();
  let ReplReply::Resync(plan) = reply else {
    panic!("expected a resync plan");
  };
  assert!(plan.partial);
  assert_eq!(plan.offset, 10);
  assert_eq!(plan.stream, b"456789".to_vec());
  assert_eq!(plan.reply, format!("+CONTINUE {repl_id}\r\n").into_bytes());
  let reply = repl
    .handle(&mut session, &[b"PSYNC", current_id.as_slice(), b"11"])
    .unwrap();
  let ReplReply::Resync(plan) = reply else {
    panic!("expected a resync plan");
  };
  assert!(plan.partial);
  assert!(plan.stream.is_empty());

  let reply = repl
    .handle(&mut session, &[b"PSYNC", current_id.as_slice(), b"-1"])
    .unwrap();
  let ReplReply::Resync(plan) = reply else {
    panic!("expected a resync plan");
  };
  assert!(!plan.partial);
  assert_eq!(
    plan.reply,
    format!("+FULLRESYNC {repl_id} 10\r\n").into_bytes()
  );

  for request_id in [b"?".as_slice(), b"cccccccccccccccccccccccccccccccccccccccc"] {
    let reply = repl
      .handle(&mut session, &[b"PSYNC", request_id, b"0"])
      .unwrap();
    let ReplReply::Resync(plan) = reply else {
      panic!("expected a resync plan");
    };
    assert!(!plan.partial);
    assert!(plan.stream.is_empty());
    assert_eq!(
      plan.reply,
      format!("+FULLRESYNC {repl_id} 10\r\n").into_bytes()
    );
  }
}

#[test]
fn backlog_eviction_forces_a_full_resync() {
  let mut repl = repl(8);
  repl.append(b"0123456789ab").unwrap();
  assert_eq!(repl.identity().offset(), 12);
  assert_eq!(repl.backlog().earliest_offset(), 4);
  let current_id = *repl.identity().repl_id();
  let mut session = session();
  let evicted = repl
    .handle(&mut session, &[b"PSYNC", current_id.as_slice(), b"4"])
    .unwrap();
  let ReplReply::Resync(plan) = evicted else {
    panic!("expected a resync plan");
  };
  assert!(!plan.partial);
  let kept = repl
    .handle(&mut session, &[b"PSYNC", current_id.as_slice(), b"5"])
    .unwrap();
  let ReplReply::Resync(plan) = kept else {
    panic!("expected a resync plan");
  };
  assert!(plan.partial);
  assert_eq!(plan.stream, b"456789ab".to_vec());
}

#[test]
fn replid2_resumes_only_up_to_the_second_offset() {
  let mut repl = repl(64);
  repl.append(b"0123456789").unwrap();
  let old_id = *repl.identity().repl_id();
  repl.rotate().unwrap();
  assert_eq!(repl.identity().repl_id2(), &old_id);
  assert_eq!(repl.identity().second_repl_offset(), 11);
  repl.append(b"abcde").unwrap();
  let mut session = session();
  let partial = repl
    .handle(&mut session, &[b"PSYNC", old_id.as_slice(), b"7"])
    .unwrap();
  let ReplReply::Resync(plan) = partial else {
    panic!("expected a resync plan");
  };
  assert!(plan.partial);
  assert_eq!(plan.stream, b"6789abcde".to_vec());
  let beyond = repl
    .handle(&mut session, &[b"PSYNC", old_id.as_slice(), b"12"])
    .unwrap();
  let ReplReply::Resync(plan) = beyond else {
    panic!("expected a resync plan");
  };
  assert!(!plan.partial);
}

#[test]
fn sync_and_role_report_the_primary_state() {
  let mut repl = repl(64);
  repl.append(b"0123456789").unwrap();
  let mut session = session();
  let reply = repl.handle(&mut session, &[b"SYNC"]).unwrap();
  let ReplReply::Resync(plan) = reply else {
    panic!("expected a resync plan");
  };
  assert!(!plan.partial);
  assert!(plan.reply.is_empty(), "legacy SYNC has no status line");
  assert_eq!(plan.offset, 10);
  assert!(matches!(
    repl.handle(&mut session, &[b"SYNC", b"x"]),
    Err(Error::Protocol(_))
  ));

  let id = repl.attach_replica("10.0.0.1", 6380);
  assert!(repl.ack_replica(id, 7));
  let reply = repl.handle(&mut session, &[b"ROLE"]).unwrap();
  let ReplReply::Bytes(raw) = reply else {
    panic!("expected role bytes");
  };
  let RespFrame::Array(Some(element_li)) = decode_one(&raw) else {
    panic!("role must be an array");
  };
  assert_eq!(element_li[0], RespFrame::Bulk(Some(b"master")));
  assert_eq!(element_li[1], RespFrame::Integer(10));
  let RespFrame::Array(Some(replica_li)) = &element_li[2] else {
    panic!("replicas must be an array");
  };
  assert_eq!(replica_li.len(), 1);
  let RespFrame::Array(Some(field_li)) = &replica_li[0] else {
    panic!("one replica must be an array");
  };
  assert_eq!(field_li[0], RespFrame::Bulk(Some(b"10.0.0.1")));
  assert_eq!(field_li[1], RespFrame::Bulk(Some(b"6380")));
  assert_eq!(field_li[2], RespFrame::Bulk(Some(b"7")));
}

#[test]
fn wait_counts_acknowledged_replicas_and_waitaof_reports_fsync() {
  let mut repl = repl(64);
  repl.append(b"0123456789").unwrap();
  let first = repl.attach_replica("10.0.0.1", 6380);
  let second = repl.attach_replica("10.0.0.2", 6381);
  assert!(repl.ack_replica(first, 10));
  assert!(repl.ack_replica(second, 4));
  assert!(repl.ack_replica(second, 3));
  assert_eq!(repl.replica_li()[1].ack_offset, 4);
  assert_eq!(repl.count_acked_at(10), 1);
  assert!(!repl.aof_fsync_enabled());
  let mut session = session();
  let reply = repl.handle(&mut session, &[b"WAIT", b"2", b"100"]).unwrap();
  let ReplReply::Wait(plan) = reply else {
    panic!("expected wait plan");
  };
  assert_eq!(plan.want, 2);
  assert_eq!(plan.timeout_ms, 100);
  assert_eq!(plan.offset, 10);

  let reply = repl
    .handle(&mut session, &[b"WAITAOF", b"1", b"2", b"100"])
    .unwrap();
  let ReplReply::WaitAof(plan) = reply else {
    panic!("expected waitaof plan");
  };
  assert_eq!(plan.local, 1);
  assert_eq!(plan.want, 2);
  assert_eq!(plan.timeout_ms, 100);
  assert_eq!(plan.offset, 10);
  repl.set_aof_fsync(true);
  assert!(repl.aof_fsync_enabled());
  assert!(repl.detach_replica(second));
  assert!(!repl.detach_replica(second));
}

#[test]
fn requests_reject_oversized_control_and_foreign_scope_input() {
  let mut repl = repl(64);
  let mut session = session();
  let huge = vec![b'1'; MAX_REPL_ARG_BYTES + 1];
  assert!(matches!(
    repl.handle(&mut session, &[b"REPLCONF", b"ack", huge.as_slice()]),
    Err(Error::Protocol(_))
  ));
  assert!(matches!(
    repl.handle(&mut session, &[b"REPLCONF", b"ack", b"bad\rvalue"]),
    Err(Error::Protocol(_))
  ));
  let current_id = *repl.identity().repl_id();
  assert!(matches!(
    repl.handle(&mut session, &[b"PSYNC", current_id.as_slice(), b"1x"]),
    Err(Error::Protocol(_))
  ));
  assert!(matches!(
    repl.handle(&mut session, &[b"PSYNC", b"short", b"0"]),
    Err(Error::Protocol(_))
  ));
  assert!(matches!(
    repl.handle(&mut session, &[b"UNKNOWN"]),
    Err(Error::Protocol(_))
  ));
  assert!(matches!(
    repl.handle(&mut session, &[]),
    Err(Error::Protocol(_))
  ));

  let foreign = ReplScope::new(OrgId::new(9), DatabaseId::new(2));
  let mut foreign_session = ReplSession::new(foreign);
  assert!(matches!(
    repl.handle(&mut foreign_session, &[b"SYNC"]),
    Err(Error::Scope)
  ));
}
