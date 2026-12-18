//! Pure-Rust `REPLICAOF` handshake, full resync, stream apply and anti-loop.

use anydb_engine_spi::CdcOrigin;
use anydb_valkey_proto::{RespFrame, RespVersion, encode_vec};
use anydb_valkey_repl::{
  Error, RDB_OPCODE_UPDATE, RDB_TYPE_STRING, RdbVersion, ReplPos, ReplicaAction, ReplicaAuth,
  ReplicaCfg, ReplicaClient, ReplicaState, ReplicaWrite, SnapshotEntry, SnapshotValue, crc64,
  encode_snapshot, source_tag,
};

const REPL_ID: [u8; 40] = [b'a'; 40];
const MASTER_OFFSET: u64 = 42;

fn snapshot_rdb() -> Vec<u8> {
  encode_snapshot(
    &[SnapshotEntry {
      db_id: 0,
      key: b"user:1".to_vec(),
      expire_at_ms: None,
      value: SnapshotValue::String(b"value".to_vec()),
    }],
    RdbVersion::V11,
    1,
    0,
  )
  .unwrap()
}

fn command(arg_li: &[&[u8]]) -> Vec<u8> {
  let element_li = arg_li
    .iter()
    .map(|arg| RespFrame::Bulk(Some(*arg)))
    .collect();
  encode_vec(&RespFrame::Array(Some(element_li)), RespVersion::Resp2).unwrap()
}

fn only_send(action_li: &[ReplicaAction]) -> Vec<u8> {
  match action_li {
    [ReplicaAction::Send(bytes)] => bytes.clone(),
    other => panic!("expected one send action, got {other:?}"),
  }
}

fn begin() -> ReplicaClient {
  let mut client = ReplicaClient::new(ReplicaCfg::new("127.0.0.1", 6380, 7000)).unwrap();
  assert_eq!(client.start().unwrap(), b"*1\r\n$4\r\nPING\r\n");
  assert_eq!(client.state(), ReplicaState::Ping);
  client
}

/// Drives the client through `PING` and every `REPLCONF` round trip.
fn handshake(client: &mut ReplicaClient) {
  let listen = only_send(&client.feed(b"+PONG\r\n").unwrap());
  assert!(listen.windows(8).any(|window| window == b"REPLCONF"));
  assert!(listen.windows(14).any(|window| window == b"listening-port"));
  assert!(listen.windows(4).any(|window| window == b"7000"));
  let eof = only_send(&client.feed(b"+OK\r\n").unwrap());
  assert!(eof.windows(3).any(|window| window == b"eof"));
  let psync2 = only_send(&client.feed(b"+OK\r\n").unwrap());
  assert!(psync2.windows(6).any(|window| window == b"psync2"));
  let psync = only_send(&client.feed(b"+OK\r\n").unwrap());
  assert!(psync.windows(5).any(|window| window == b"PSYNC"));
  assert!(psync.windows(2).any(|window| window == b"-1"));
  assert_eq!(client.state(), ReplicaState::Psync);
}

fn full_resync(client: &mut ReplicaClient, diskless: bool) -> Vec<ReplicaAction> {
  let rdb = snapshot_rdb();
  let mut payload = Vec::new();
  payload.extend_from_slice(
    format!(
      "+FULLRESYNC {} {}\r\n",
      String::from_utf8_lossy(&REPL_ID),
      MASTER_OFFSET
    )
    .as_bytes(),
  );
  if diskless {
    payload.extend_from_slice(format!("$EOF:{}\r\n", String::from_utf8_lossy(&REPL_ID)).as_bytes());
    payload.extend_from_slice(&rdb);
    payload.extend_from_slice(&REPL_ID);
  } else {
    payload.extend_from_slice(format!("${}\r\n", rdb.len()).as_bytes());
    payload.extend_from_slice(&rdb);
  }
  client.feed(&payload).unwrap()
}

#[test]
fn full_resync_snapshot_then_incremental_stream() {
  let mut client = begin();
  handshake(&mut client);
  let action_li = full_resync(&mut client, false);
  assert!(matches!(
    action_li[0],
    ReplicaAction::FullResync(pos) if pos.offset == MASTER_OFFSET
  ));
  assert!(matches!(
    &action_li[1],
    ReplicaAction::Snapshot(entry)
      if entry.key == b"user:1"
        && entry.value == SnapshotValue::String(b"value".to_vec())
  ));
  assert_eq!(client.state(), ReplicaState::Stream);
  assert_eq!(client.offset(), MASTER_OFFSET);

  let set = command(&[b"SET", b"user:2", b"two"]);
  let action_li = client.feed(&set).unwrap();
  let [ReplicaAction::Write(write)] = action_li.as_slice() else {
    panic!("expected one write, got {action_li:?}");
  };
  assert_eq!(
    write,
    &ReplicaWrite {
      arg_li: vec![b"SET".to_vec(), b"user:2".to_vec(), b"two".to_vec()],
      origin: CdcOrigin::Replica(source_tag()),
    }
  );
  assert_eq!(write.origin, CdcOrigin::Replica(source_tag()));
  assert_eq!(client.offset(), MASTER_OFFSET + set.len() as u64);
}

#[test]
fn chunked_snapshot_payload_is_applied_incrementally() {
  let mut client = begin();
  handshake(&mut client);
  client
    .feed(
      format!(
        "+FULLRESYNC {} {}\r\n",
        String::from_utf8_lossy(&REPL_ID),
        0
      )
      .as_bytes(),
    )
    .unwrap();
  let rdb = snapshot_rdb();
  let mut entry_cnt = 0;
  for chunk in format!("${}\r\n", rdb.len()).as_bytes().chunks(7) {
    client.feed(chunk).unwrap();
  }
  for chunk in rdb.chunks(5) {
    for action in client.feed(chunk).unwrap() {
      if matches!(action, ReplicaAction::Snapshot(_)) {
        entry_cnt += 1;
      }
    }
  }
  assert_eq!(entry_cnt, 1);
  assert_eq!(client.state(), ReplicaState::Stream);
}

#[test]
fn diskless_marker_ends_the_snapshot_and_keeps_pipelined_commands() {
  let mut client = begin();
  handshake(&mut client);
  let mut payload = Vec::new();
  payload.extend_from_slice(
    format!(
      "+FULLRESYNC {} {}\r\n",
      String::from_utf8_lossy(&REPL_ID),
      MASTER_OFFSET
    )
    .as_bytes(),
  );
  payload.extend_from_slice(format!("$EOF:{}\r\n", String::from_utf8_lossy(&REPL_ID)).as_bytes());
  payload.extend_from_slice(&snapshot_rdb());
  payload.extend_from_slice(&REPL_ID);
  payload.extend_from_slice(&command(&[b"DEL", b"user:1"]));
  let action_li = client.feed(&payload).unwrap();
  assert!(matches!(action_li[0], ReplicaAction::FullResync(_)));
  assert!(matches!(&action_li[1], ReplicaAction::Snapshot(entry) if entry.key == b"user:1"));
  assert_eq!(action_li[2], ReplicaAction::Streaming);
  assert!(matches!(&action_li[3], ReplicaAction::Write(write) if write.arg_li[0] == b"DEL"));
  assert_eq!(client.state(), ReplicaState::Stream);
}

#[test]
fn continue_resumes_with_or_without_a_new_repl_id() {
  let mut client = begin();
  handshake(&mut client);
  let action_li = client.feed(b"+CONTINUE\r\n").unwrap();
  assert_eq!(action_li, vec![ReplicaAction::Continue(None)]);
  assert_eq!(client.state(), ReplicaState::Stream);

  let mut rotated = begin();
  handshake(&mut rotated);
  let rotated_id = [b'b'; 40];
  let line = format!("+CONTINUE {}\r\n", String::from_utf8_lossy(&rotated_id));
  let action_li = rotated.feed(line.as_bytes()).unwrap();
  assert_eq!(action_li, vec![ReplicaAction::Continue(Some(rotated_id))]);
  assert_eq!(rotated.repl_id(), &rotated_id);
}

#[test]
fn checkpoint_resumes_with_a_psync_id_and_offset() {
  let pos = ReplPos::new(REPL_ID, 99);
  let mut client =
    ReplicaClient::new(ReplicaCfg::new("127.0.0.1", 6380, 7000).with_checkpoint(pos)).unwrap();
  client.start().unwrap();
  client.feed(b"+PONG\r\n").unwrap();
  client.feed(b"+OK\r\n").unwrap();
  client.feed(b"+OK\r\n").unwrap();
  let psync = only_send(&client.feed(b"+OK\r\n").unwrap());
  assert!(psync.windows(40).any(|window| window == REPL_ID));
  // The checkpoint stores the last applied byte, while `PSYNC` announces the
  // one-based next byte the replica expects.
  assert_eq!(psync, command(&[b"PSYNC", &REPL_ID, b"100"]));
}

#[test]
fn auth_is_sent_only_when_a_credential_is_configured() {
  let auth = ReplicaAuth {
    user: Some(String::from("replica")),
    password: String::from("secret"),
  };
  let mut client =
    ReplicaClient::new(ReplicaCfg::new("127.0.0.1", 6380, 7000).with_auth(auth)).unwrap();
  client.start().unwrap();
  let auth_cmd = only_send(&client.feed(b"+PONG\r\n").unwrap());
  assert!(auth_cmd.windows(4).any(|window| window == b"AUTH"));
  assert!(auth_cmd.windows(7).any(|window| window == b"replica"));
  assert_eq!(client.state(), ReplicaState::Auth);
  let listen = only_send(&client.feed(b"+OK\r\n").unwrap());
  assert!(listen.windows(4).any(|window| window == b"7000"));
}

#[test]
fn getack_and_periodic_ack_report_the_processed_offset() {
  let mut cfg = ReplicaCfg::new("127.0.0.1", 6380, 7000);
  cfg.ack_interval_bytes = 1;
  let mut client = ReplicaClient::new(cfg).unwrap();
  client.start().unwrap();
  handshake(&mut client);
  client
    .feed(
      format!(
        "+FULLRESYNC {} {}\r\n",
        String::from_utf8_lossy(&REPL_ID),
        0
      )
      .as_bytes(),
    )
    .unwrap();
  let rdb = snapshot_rdb();
  client
    .feed(format!("${}\r\n", rdb.len()).as_bytes())
    .unwrap();
  client.feed(&rdb).unwrap();

  let command_bytes = command(&[b"REPLCONF", b"GETACK", b"*"]);
  let action_li = client.feed(&command_bytes).unwrap();
  let ack = only_send(&action_li);
  let offset_text = command_bytes.len().to_string();
  assert_eq!(ack, command(&[b"REPLCONF", b"ACK", offset_text.as_bytes()]));

  let set = command(&[b"SET", b"k", b"v"]);
  let action_li = client.feed(&set).unwrap();
  assert!(matches!(action_li[0], ReplicaAction::Write(_)));
  assert!(matches!(action_li[1], ReplicaAction::Send(_)));
}

#[test]
fn rejected_handshake_and_malformed_snapshot_fail_cleanly() {
  let mut client = begin();
  assert!(matches!(client.feed(b"-NOPERM\r\n"), Err(Error::Link(_))));

  let mut client = begin();
  client.feed(b"+PONG\r\n").unwrap();
  assert!(matches!(client.feed(b"+NOPE\r\n"), Err(Error::Link(_))));

  let mut client = begin();
  handshake(&mut client);
  assert!(matches!(
    client.feed(b"+FULLRESYNC short 0\r\n"),
    Err(Error::Corrupt)
  ));

  let mut client = begin();
  handshake(&mut client);
  let mut corrupt = snapshot_rdb();
  corrupt[12] ^= 0xFF;
  let mut payload = Vec::new();
  payload.extend_from_slice(b"+FULLRESYNC aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa 0\r\n");
  payload.extend_from_slice(format!("${}\r\n", corrupt.len()).as_bytes());
  payload.extend_from_slice(&corrupt);
  assert!(matches!(client.feed(&payload), Err(Error::Corrupt)));
}

#[test]
fn oversized_line_and_bad_configuration_are_rejected() {
  let mut client = begin();
  assert!(matches!(client.feed(&[b'x'; 5000]), Err(Error::Corrupt)));
  assert!(matches!(
    ReplicaClient::new(ReplicaCfg::new("", 6380, 7000)),
    Err(Error::Link(_))
  ));
  assert!(matches!(
    ReplicaClient::new(ReplicaCfg::new("127.0.0.1", 0, 7000)),
    Err(Error::Link(_))
  ));
  assert!(matches!(
    ReplicaClient::new(
      ReplicaCfg::new("127.0.0.1", 6380, 7000).with_checkpoint(ReplPos::new([b'Z'; 40], 0))
    ),
    Err(Error::ReplId)
  ));
}

#[test]
fn unbound_link_reports_the_all_zero_identifier() {
  let client = ReplicaClient::new(ReplicaCfg::new("127.0.0.1", 6380, 7000)).unwrap();
  // `INFO replication` copies these bytes verbatim, so they must be printable
  // ASCII zeros rather than NUL padding.
  assert_eq!(client.repl_id(), &[b'0'; 40]);
  assert!(client.repl_id().iter().all(u8::is_ascii));
}

#[test]
fn empty_snapshot_payload_fails_instead_of_stalling() {
  let mut client = begin();
  handshake(&mut client);
  let payload = format!(
    "+FULLRESYNC {} {}\r\n$0\r\n",
    String::from_utf8_lossy(&REPL_ID),
    MASTER_OFFSET
  );
  assert!(matches!(
    client.feed(payload.as_bytes()),
    Err(Error::Corrupt)
  ));
  assert_eq!(client.state(), ReplicaState::Snapshot);
}

#[test]
fn newline_heartbeats_do_not_advance_the_stream_offset() {
  let mut client = begin();
  handshake(&mut client);
  client.feed(b"+CONTINUE\r\n").unwrap();
  assert_eq!(client.offset(), 0);
  // A bare newline is an out-of-band keepalive, not a replicated command.
  assert!(client.feed(b"\n").unwrap().is_empty());
  assert_eq!(client.offset(), 0);
  // An in-line RESP `PING` is a real frame and does advance the offset.
  let ping = command(&[b"PING"]);
  assert!(client.feed(&ping).unwrap().is_empty());
  assert_eq!(client.offset(), ping.len() as u64);
  let set = command(&[b"SET", b"k", b"v"]);
  let action_li = client.feed(&set).unwrap();
  assert!(matches!(action_li[0], ReplicaAction::Write(_)));
  assert_eq!(client.offset(), (ping.len() + set.len()) as u64);
}

#[test]
fn pre_stream_heartbeats_are_ignored_in_psync_and_snapshot() {
  let mut client = begin();
  handshake(&mut client);
  assert!(client.feed(b"\n\n").unwrap().is_empty());
  assert_eq!(client.state(), ReplicaState::Psync);
  let action_li = client.feed(b"+CONTINUE\r\n").unwrap();
  assert_eq!(action_li, vec![ReplicaAction::Continue(None)]);
  assert_eq!(client.state(), ReplicaState::Stream);

  let mut client = begin();
  handshake(&mut client);
  client
    .feed(
      format!(
        "+FULLRESYNC {} {}\r\n",
        String::from_utf8_lossy(&REPL_ID),
        0
      )
      .as_bytes(),
    )
    .unwrap();
  let rdb = snapshot_rdb();
  let mut payload = Vec::new();
  payload.extend_from_slice(b"\n\n");
  payload.extend_from_slice(format!("${}\r\n", rdb.len()).as_bytes());
  payload.extend_from_slice(&rdb);
  let action_li = client.feed(&payload).unwrap();
  assert!(
    action_li
      .iter()
      .any(|action| matches!(action, ReplicaAction::Snapshot(_)))
  );
  assert_eq!(client.state(), ReplicaState::Stream);
}

#[test]
fn rdb_81_inline_update_becomes_a_tagged_write() {
  let mut raw = b"VALKEY081".to_vec();
  raw.push(RDB_OPCODE_UPDATE);
  raw.extend_from_slice(b"*2\r\n$3\r\nDEL\r\n$1\r\nk\r\n");
  raw.push(RDB_TYPE_STRING);
  raw.extend_from_slice(&[1, b'k', 1, b'v']);
  raw.push(0xFF);
  let checksum = crc64(&raw);
  raw.extend_from_slice(&checksum.to_le_bytes());

  let mut client = begin();
  handshake(&mut client);
  let mut payload = Vec::new();
  payload.extend_from_slice(
    format!(
      "+FULLRESYNC {} {}\r\n${}\r\n",
      String::from_utf8_lossy(&REPL_ID),
      MASTER_OFFSET,
      raw.len()
    )
    .as_bytes(),
  );
  payload.extend_from_slice(&raw);
  let action_li = client.feed(&payload).unwrap();
  assert!(matches!(action_li[0], ReplicaAction::FullResync(_)));
  assert!(matches!(
    &action_li[1],
    ReplicaAction::Write(write)
      if write.arg_li == vec![b"DEL".to_vec(), b"k".to_vec()]
        && write.origin == CdcOrigin::Replica(source_tag())
  ));
  assert!(matches!(
    &action_li[2],
    ReplicaAction::Snapshot(entry) if entry.key == b"k"
  ));
}

#[test]
fn stopped_link_rejects_further_bytes() {
  let mut client = begin();
  client.stop();
  assert_eq!(client.state(), ReplicaState::Stopped);
  assert!(matches!(client.feed(b"+PONG\r\n"), Err(Error::Link(_))));
  assert!(matches!(client.start(), Err(Error::Link(_))));
}
