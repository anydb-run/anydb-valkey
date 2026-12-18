//! `ROLE` replies and the `Replication` section of `INFO`.

use anydb_kv::{GcPd, KvClient};
use anydb_valkey_proto::{put_array_len, put_bulk, put_integer};
use anydb_valkey_repl::{ReplScope, ReplicaState, is_repl_id};
use hio::r#trait::RemoteWake;
use hio_buf::LocalBufMut;

use crate::{
  command::SessionControl, error::Result, login_reply::clamp_i64, repl_command::ZERO_REPL_ID,
  server::ValkeyServer, session::ValkeySession,
};

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Serves `ROLE` in the `master` or `slave` layout.
  pub(crate) fn cmd_role(
    &self,
    session: &ValkeySession,
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    let plane = self.repl.borrow();
    if let Some(upstream) = plane.upstream(session.data_scope()) {
      let state = match upstream.state() {
        ReplicaState::Stream => "connected",
        ReplicaState::Snapshot => "sync",
        _ => "connect",
      };
      put_array_len(out, Some(5))?;
      put_bulk(out, Some(b"slave"))?;
      put_bulk(out, Some(upstream.host().as_bytes()))?;
      put_integer(out, i64::from(upstream.port()))?;
      put_bulk(out, Some(state.as_bytes()))?;
      put_integer(out, clamp_i64(upstream.offset()))?;
      return Ok(SessionControl::Continue);
    }
    let scope = ReplScope::new(session.data_scope(), session.db_id);
    let plane = self.outbound.borrow();
    let replica_li = plane.replica_li(scope);
    let offset = plane
      .identity(scope)
      .map_or(0, |(offset, _)| clamp_i64(offset));
    put_array_len(out, Some(3))?;
    put_bulk(out, Some(b"master"))?;
    put_integer(out, offset)?;
    put_array_len(out, Some(replica_li.len()))?;
    for replica in &replica_li {
      put_array_len(out, Some(3))?;
      put_bulk(out, Some(replica.ip.as_bytes()))?;
      put_bulk(out, Some(replica.port.to_string().as_bytes()))?;
      put_integer(out, clamp_i64(replica.ack_offset))?;
    }
    Ok(SessionControl::Continue)
  }

  /// Renders the `Replication` section of `INFO`.
  pub(crate) fn replication_info(&self, session: &ValkeySession) -> String {
    let org_id = session.data_scope();
    let plane = self.repl.borrow();
    if let Some(upstream) = plane.upstream(org_id) {
      let link = if upstream.is_linked() { "up" } else { "down" };
      let raw_repl_id = upstream.repl_id();
      let repl_id = if is_repl_id(&raw_repl_id) {
        String::from_utf8_lossy(&raw_repl_id).into_owned()
      } else {
        ZERO_REPL_ID.to_owned()
      };
      let progress = match upstream.state() {
        ReplicaState::Snapshot => 1,
        _ => 0,
      };
      return format!(
        "role:slave\r\nmaster_host:{}\r\nmaster_port:{}\r\nmaster_link_status:{}\r\n\
         master_sync_in_progress:{}\r\nmaster_replid:{}\r\nmaster_repl_offset:{}\r\n\
         slave_repl_offset:{}\r\nconnected_slaves:0\r\n",
        upstream.host(),
        upstream.port(),
        link,
        progress,
        repl_id,
        upstream.offset(),
        upstream.offset()
      );
    }
    let scope = ReplScope::new(org_id, session.db_id);
    let plane = self.outbound.borrow();
    let replica_li = plane.replica_li(scope);
    let (offset, repl_id) = plane
      .identity(scope)
      .map_or((0_u64, ZERO_REPL_ID.to_owned()), |(offset, repl_id)| {
        (offset, String::from_utf8_lossy(&repl_id).into_owned())
      });
    let mut text = format!("role:master\r\nconnected_slaves:{}\r\n", replica_li.len());
    for (index, replica) in replica_li.iter().enumerate() {
      text.push_str(&format!(
        "slave{index}:ip={},port={},state=online,offset={},lag=0\r\n",
        replica.ip, replica.port, replica.ack_offset
      ));
    }
    text.push_str(&format!(
      "master_replid:{repl_id}\r\nmaster_repl_offset:{offset}\r\n\
       slave_repl_offset:{offset}\r\nmaster_sync_in_progress:0\r\n"
    ));
    text
  }
}
