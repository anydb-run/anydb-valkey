//! Command execution, authenticated sessions and RESP requests for the mock server.

use anydb_base::{DatabaseId, OrgId};
use anydb_kv::KvClient;
use anydb_kv_mock::MockCluster;
use anydb_valkey_proto::{RespVersion, put_array_len, put_bulk};
use anydb_valkey_server::{NoopWake, SessionControl, ValkeyServer, ValkeySession};
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

use super::{block_on, snapshot::MockServer};

/// Executes a command with already materialized arguments.
pub async fn execute<B: KvClient + 'static>(
  server: &ValkeyServer<B, NoopWake, MockCluster>,
  session: &mut ValkeySession,
  arg_li: &[Vec<u8>],
) -> (Vec<u8>, SessionControl) {
  let source = AbortSource::new();
  let mut out = LocalBufMut::new();
  let control = server
    .execute(session, arg_li, &mut out, &source.token())
    .await
    .expect("execute");
  (out.as_slice().to_vec(), control)
}

fn owned(arg_li: &[impl AsRef<[u8]>]) -> Vec<Vec<u8>> {
  arg_li.iter().map(|arg| arg.as_ref().to_vec()).collect()
}

/// Executes a binary command.
pub async fn run_cmd(
  server: &MockServer,
  session: &mut ValkeySession,
  arg_li: &[&[u8]],
) -> (Vec<u8>, SessionControl) {
  execute(server, session, &owned(arg_li)).await
}

/// Executes a command with text arguments.
pub async fn run_str<B: KvClient + 'static>(
  server: &ValkeyServer<B, NoopWake, MockCluster>,
  session: &mut ValkeySession,
  arg_li: &[&str],
) -> (Vec<u8>, SessionControl) {
  execute(server, session, &owned(arg_li)).await
}

/// Checks that the connection stays open and returns the wire reply.
pub async fn run_ok(server: &MockServer, session: &mut ValkeySession, arg_li: &[&str]) -> Vec<u8> {
  let (out, control) = run_str(server, session, arg_li).await;
  assert_eq!(control, SessionControl::Continue);
  out
}

/// Executes a text command on the deterministic runtime.
pub fn run(
  server: &MockServer,
  session: &mut ValkeySession,
  arg_li: &[&str],
) -> (Vec<u8>, SessionControl) {
  block_on(run_str(server, session, arg_li))
}

/// Executes a materialized command on the deterministic runtime.
pub fn run_owned(
  server: &MockServer,
  session: &mut ValkeySession,
  arg_li: &[Vec<u8>],
) -> (Vec<u8>, SessionControl) {
  block_on(execute(server, session, arg_li))
}

/// Reads one session's last committed write timestamp for `(org, database)`.
///
/// Tests only see the public idle overlay, so this parses the write timestamp
/// section of [`ValkeySession::encode_idle_overlay`].
#[must_use]
pub fn session_write_ts(session: &ValkeySession, org_id: OrgId, db_id: DatabaseId) -> u64 {
  let raw = session.encode_idle_overlay();
  let mut idx = 0_usize;
  let skip = |idx: &mut usize, len: usize| {
    *idx += len;
  };
  let take = |idx: &mut usize, len: usize| -> &[u8] {
    let slice = &raw[*idx..*idx + len];
    *idx += len;
    slice
  };
  let byte = |idx: &mut usize| -> u8 { take(idx, 1)[0] };
  let word =
    |idx: &mut usize| -> u64 { u64::from_le_bytes(take(idx, 8).try_into().expect("overlay word")) };
  let stamp_present = raw[3] == 1;
  skip(&mut idx, 4);
  skip(&mut idx, 8);
  skip(&mut idx, 8);
  skip(&mut idx, 48);
  skip(&mut idx, 16);
  if stamp_present {
    skip(&mut idx, 16);
  }
  if byte(&mut idx) == 1 {
    skip(&mut idx, 16);
  }
  let sni_len = usize::from(byte(&mut idx));
  skip(&mut idx, sni_len);
  let name_len = usize::from(byte(&mut idx));
  skip(&mut idx, name_len);
  skip(&mut idx, 16);
  let lib_name_len = usize::from(byte(&mut idx));
  skip(&mut idx, lib_name_len);
  let lib_ver_len = usize::from(byte(&mut idx));
  skip(&mut idx, lib_ver_len);
  let write_cnt = u32::from_le_bytes(take(&mut idx, 4).try_into().expect("write count")) as usize;
  for _ in 0..write_cnt {
    let org = word(&mut idx);
    let db = word(&mut idx);
    let ts = word(&mut idx);
    if org == org_id.get() && db == db_id.get() {
      return ts;
    }
  }
  0
}

/// Decodes a reply that may also contain binary payloads.
#[must_use]
pub fn text(raw: &[u8]) -> String {
  String::from_utf8_lossy(raw).into_owned()
}

/// Returns a decoded wire reply and the session control.
pub async fn run_text(
  server: &MockServer,
  session: &mut ValkeySession,
  arg_li: &[&str],
) -> (String, SessionControl) {
  let (out, control) = run_str(server, session, arg_li).await;
  (text(&out), control)
}

/// Executes a text command and decodes its reply on the deterministic runtime.
pub fn run_sync_text(
  server: &MockServer,
  session: &mut ValkeySession,
  arg_li: &[&str],
) -> (String, SessionControl) {
  block_on(run_text(server, session, arg_li))
}

/// Opens a session as the passwordless default user.
pub async fn session_with_version(
  server: &MockServer,
  version: RespVersion,
  client_id: u64,
) -> ValkeySession {
  let mut session = ValkeySession::new(version, client_id, [7; 16], 0);
  let out = run_ok(server, &mut session, &["AUTH", "default@acme", ""]).await;
  assert_eq!(out, b"+OK\r\n");
  session
}

/// Opens a RESP2 session as the passwordless default user.
pub async fn default_session(server: &MockServer, client_id: u64) -> ValkeySession {
  session_with_version(server, RespVersion::Resp2, client_id).await
}

fn encode(arg_li: &[impl AsRef<[u8]>]) -> Vec<u8> {
  let mut out = LocalBufMut::new();
  put_array_len(&mut out, Some(arg_li.len())).expect("array length");
  for arg in arg_li {
    put_bulk(&mut out, Some(arg.as_ref())).expect("bulk argument");
  }
  out.as_slice().to_vec()
}

/// Encodes binary arguments as one RESP command.
#[must_use]
pub fn encode_command(arg_li: &[&[u8]]) -> Vec<u8> {
  encode(arg_li)
}

/// Encodes text arguments as one RESP command.
#[must_use]
pub fn encode_str(arg_li: &[&str]) -> Vec<u8> {
  encode(arg_li)
}
