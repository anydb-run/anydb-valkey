//! Outbound `REPLCONF`/`PSYNC`/`SYNC` routing and CDC tap wiring.

use anydb_base::{OrgId, Tso};
use anydb_cdc::CdcChange;
use anydb_engine_spi::{CdcOrigin, ChangeOp};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{SessionControl, ValkeySession};
use anydb_valkey_store::{PhysDb, ValkeyMeta, ValkeyType, encode_meta, meta_key};

use crate::support::{
  command::run_sync_text,
  snapshot::{ORG_ID, auth, server_from},
};

fn session() -> ValkeySession {
  ValkeySession::new(RespVersion::Resp2, 91, [3; 16], 0)
}

fn info_repl(info: &str) -> (String, u64) {
  let repl_id = info
    .lines()
    .find_map(|line| line.strip_prefix("master_replid:"))
    .expect("master_replid")
    .trim()
    .to_owned();
  let offset = info
    .lines()
    .find_map(|line| line.strip_prefix("master_repl_offset:"))
    .expect("master_repl_offset")
    .trim()
    .parse::<u64>()
    .expect("decimal offset");
  (repl_id, offset)
}

#[test]
fn replconf_psync_and_sync_are_served_by_the_outbound_stream() {
  let server = server_from(auth(&[]));
  let mut session = session();
  assert_eq!(
    run_sync_text(&server, &mut session, &["AUTH", "alice@acme", "secret"]).0,
    "+OK\r\n"
  );
  assert_eq!(
    run_sync_text(&server, &mut session, &["SET", "out:k", "v"]).0,
    "+OK\r\n"
  );

  let (out, control) = run_sync_text(
    &server,
    &mut session,
    &["REPLCONF", "listening-port", "6380"],
  );
  assert_eq!(out, "+OK\r\n");
  assert_eq!(control, SessionControl::Continue);
  let (out, control) = run_sync_text(&server, &mut session, &["REPLCONF", "capa", "eof"]);
  assert_eq!(out, "+OK\r\n");
  assert_eq!(control, SessionControl::Continue);

  let (out, control) = run_sync_text(&server, &mut session, &["PSYNC", "?", "-1"]);
  assert_eq!(control, SessionControl::Replica);
  // The status line is written by the replica loop after it aligns the snapshot
  // offset, so the command itself must produce no unknown-command error.
  assert!(out.is_empty(), "PSYNC reply is deferred, got {out:?}");
  let (info, _) = run_sync_text(&server, &mut session, &["INFO", "replication"]);
  let (repl_id, offset) = info_repl(&info);
  assert_eq!(repl_id.len(), 40);
  assert!(repl_id.bytes().all(|byte| byte.is_ascii_hexdigit()));

  // A replica that already consumed the stream resumes partially.
  let next = offset + 1;
  let (out, control) = run_sync_text(
    &server,
    &mut session,
    &["PSYNC", &repl_id, &next.to_string()],
  );
  assert_eq!(control, SessionControl::Replica);
  assert!(
    out.starts_with("+CONTINUE "),
    "expected partial resync, got {out:?}"
  );

  // Legacy `SYNC` has no status line and starts the same snapshot transfer.
  let (out, control) = run_sync_text(&server, &mut session, &["SYNC"]);
  assert_eq!(control, SessionControl::Replica);
  assert!(out.is_empty(), "SYNC reply must stay empty, got {out:?}");
}

#[test]
fn cdc_tap_appends_projected_frame_to_the_attached_stream() {
  let server = server_from(auth(&[]));
  let mut session = session();
  assert_eq!(
    run_sync_text(&server, &mut session, &["AUTH", "alice@acme", "secret"]).0,
    "+OK\r\n"
  );
  let (out, _) = run_sync_text(&server, &mut session, &["PSYNC", "?", "-1"]);
  assert!(out.is_empty());
  let (info, _) = run_sync_text(&server, &mut session, &["INFO", "replication"]);
  let (repl_id, offset) = info_repl(&info);

  let key = meta_key(OrgId::new(ORG_ID), PhysDb::identity(0), b"tap:k");
  let value = encode_meta(&ValkeyMeta {
    kind: ValkeyType::String,
    version: 7,
    expire_at_ms: 0,
    encoding: 0,
    len_mode: 0,
    exact_len: 5,
    ext_header: b"value".to_vec(),
  })
  .expect("metadata");
  let change_li = [CdcChange {
    op: ChangeOp::Put,
    key,
    value: Some(value),
    old_value: None,
    start_ts: Tso::ZERO,
    commit_ts: Tso::new(20),
    origin: CdcOrigin::Local,
  }];
  let tap = server.outbound_tap();
  assert_eq!(tap(&change_li, 20).expect("append"), 1);

  let next = offset + 1;
  let (out, control) = run_sync_text(
    &server,
    &mut session,
    &["PSYNC", &repl_id, &next.to_string()],
  );
  assert_eq!(control, SessionControl::Replica);
  assert!(out.starts_with("+CONTINUE "), "unexpected reply: {out:?}");
  assert!(
    out.contains("SELECT"),
    "backlog must carry the projected frame: {out:?}"
  );
  assert!(
    out.contains("tap:k"),
    "backlog must carry the projected key: {out:?}"
  );
}
