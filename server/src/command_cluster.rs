//! Single-node `CLUSTER` command family and CRC16 key-slot routing.
//!
//! Topology discovery subcommands describe the local node as a healthy
//! single-primary cluster with the full slot range, while topology-changing
//! subcommands are rejected with the Valkey disabled-cluster error instead of
//! pretending to modify a cluster that does not exist. The reply is built as a
//! [`ScriptReply`] so the wire dispatcher and Lua `redis.call` share one path.

use core::{ops::ControlFlow, result::Result as CoreResult};
use std::rc::Rc;

use anydb_base::{DatabaseId, Error as BaseError, OrgId};
use anydb_kv::{GcPd, KvClient};
use anydb_valkey_lua::ScriptReply;
use anydb_valkey_proto::{command_spec_sub, put_reply_frame};
use anydb_valkey_store::{Error as StoreError, ScanCfg, ScanCursor, ValkeyStore};
use hio::r#trait::RemoteWake;
use hio_buf::LocalBufMut;

use crate::{
  acl::hex_lower,
  auth::sha256,
  command::SessionControl,
  command_acl::sanitize_reply_text,
  command_store::parse_i64,
  error::{Error, Result},
  login_reply::clamp_i64,
  module::LISTEN_PORT,
  reply::store_err_body,
  server::ValkeyServer,
  session::ValkeySession,
};

/// Total number of hash slots served by one deployment.
const CLUSTER_SLOT_CNT: u16 = 16_384;
/// Highest valid hash slot identifier.
const CLUSTER_SLOT_MAX: i64 = CLUSTER_SLOT_CNT as i64 - 1;
/// Loopback endpoint advertised by the single-node topology view.
const CLUSTER_HOST: &str = "127.0.0.1";
/// Client-facing listener port advertised by the topology view.
const CLUSTER_PORT: u16 = LISTEN_PORT;
/// Cluster bus port advertised next to [`CLUSTER_PORT`].
const CLUSTER_BUS_PORT: u16 = CLUSTER_PORT + 10_000;
/// Full error body of a disabled cluster operation.
const CLUSTER_DISABLED: &[u8] = b"ERR This instance has cluster support disabled";
/// Key rows requested from one metadata scan page.
const CLUSTER_SCAN_PAGE: usize = 1_024;
/// Header line of `CLUSTER HELP`.
const CLUSTER_HELP_HEADER: &[u8] =
  b"CLUSTER <subcommand> [<arg> [value] [opt] ...]. Subcommands are:";

/// Help text of `CLUSTER HELP`, matching the Valkey subcommand list.
const CLUSTER_HELP_LI: &[&str] = &[
  "COUNTKEYSINSLOT <slot>",
  "    Return the number of keys in <slot>.",
  "GETKEYSINSLOT <slot> <count>",
  "    Return key names stored by current node in a slot.",
  "INFO",
  "    Return information about the cluster.",
  "KEYSLOT <key>",
  "    Return the hash slot for <key>.",
  "MYID",
  "    Return the node id.",
  "MYSHARDID",
  "    Return the node's shard id.",
  "NODES",
  "    Return cluster configuration seen by node. Output format:",
  "    <id> <ip:port@bus-port[,hostname]> <flags> <primary> <pings> <pongs> <epoch> <link> <slot> ...",
  "REPLICAS <node-id>",
  "    Return <node-id> replicas.",
  "SLOTS",
  "    Return information about slots range mappings. Each range is made of:",
  "    start, end, primary and replicas IP addresses, ports and ids",
  "SLOT-STATS",
  "    Return an array of slot usage statistics for slots assigned to the current node.",
  "SHARDS",
  "    Return information about slot range mappings and the nodes associated with them.",
  "ADDSLOTS <slot> [<slot> ...]",
  "    Assign slots to current node.",
  "ADDSLOTSRANGE <start slot> <end slot> [<start slot> <end slot> ...]",
  "    Assign slots which are between <start-slot> and <end-slot> to current node.",
  "BUMPEPOCH",
  "    Advance the cluster config epoch.",
  "COUNT-FAILURE-REPORTS <node-id>",
  "    Return number of failure reports for <node-id>.",
  "DELSLOTS <slot> [<slot> ...]",
  "    Delete slots information from current node.",
  "DELSLOTSRANGE <start slot> <end slot> [<start slot> <end slot> ...]",
  "    Delete slots information which are between <start-slot> and <end-slot> from current node.",
  "FAILOVER [FORCE|TAKEOVER]",
  "    Promote current replica node to being a master.",
  "FORGET <node-id>",
  "    Remove a node from the cluster.",
  "FLUSHSLOTS",
  "    Delete current node own slots information.",
  "MEET <ip> <port> [<bus-port>]",
  "    Connect nodes into a working cluster.",
  "REPLICATE <node-id>",
  "    Configure current node as replica to <node-id>.",
  "RESET [HARD|SOFT]",
  "    Reset current node (default: soft).",
  "SET-CONFIG-EPOCH <epoch>",
  "    Set config epoch of current node.",
  "SETSLOT <slot> (IMPORTING <node-id>|MIGRATING <node-id>|STABLE|NODE <node-id>)",
  "    Set slot state.",
  "SAVECONFIG",
  "    Force saving cluster configuration on disk.",
  "LINKS",
  "    Return information about all network links between this node and its peers.",
  "    Output format is an array where each array element is a map containing attributes of a link",
  "MIGRATESLOTS SLOTSRANGE start-slot end-slot [start-slot end-slot ...] NODE node-id [AUTH username password] [SLOTSRANGE start-slot end-slot [start-slot end-slot ...] NODE node-id [AUTH username password] ...]",
  "    Migrate the specified slot ranges from this node to the specified node.",
  "CANCELSLOTMIGRATIONS ALL",
  "    Cancel all migrations.",
  "GETSLOTMIGRATIONS",
  "    Get information about ongoing and recently finished slot imports and exports.",
  "HELP",
  "    Print this help.",
];

/// Static `CLUSTER INFO` body of the single-node topology view.
const CLUSTER_INFO_TEXT: &str = concat!(
  "cluster_state:ok\r\n",
  "cluster_slots_assigned:16384\r\n",
  "cluster_slots_ok:16384\r\n",
  "cluster_slots_pfail:0\r\n",
  "cluster_slots_fail:0\r\n",
  "cluster_nodes_pfail:0\r\n",
  "cluster_nodes_fail:0\r\n",
  "cluster_voting_nodes_pfail:0\r\n",
  "cluster_voting_nodes_fail:0\r\n",
  "cluster_known_nodes:1\r\n",
  "cluster_size:1\r\n",
  "cluster_current_epoch:0\r\n",
  "cluster_my_epoch:0\r\n",
  "cluster_config_save_status:ok\r\n",
  "cluster_config_last_save_time:0\r\n",
  "cluster_stats_messages_sent:0\r\n",
  "cluster_stats_messages_received:0\r\n",
  "cluster_stats_bytes_sent:0\r\n",
  "cluster_stats_bytes_received:0\r\n",
  "cluster_stats_pubsub_bytes_sent:0\r\n",
  "cluster_stats_pubsub_bytes_received:0\r\n",
  "cluster_stats_module_bytes_sent:0\r\n",
  "cluster_stats_module_bytes_received:0\r\n",
  "total_cluster_links_buffer_limit_exceeded:0\r\n",
  "total_cluster_links_established_inbound:0\r\n",
  "total_cluster_links_established_outbound:0\r\n",
  "cluster_io_threaded_reads_processed:0\r\n",
  "cluster_io_threaded_writes_processed:0\r\n",
  "cluster_io_threaded_accepts_processed:0\r\n",
  "cluster_io_main_thread_fallbacks:0\r\n",
);

/// CRC16-CCITT table built at compile time (polynomial `0x1021`, no reflection).
const CRC16_TAB: [u16; 256] = build_crc16_tab();

/// Builds the CRC16-CCITT lookup table.
const fn build_crc16_tab() -> [u16; 256] {
  let mut tab = [0_u16; 256];
  let mut idx = 0_usize;
  while idx < 256 {
    let mut crc = (idx as u16) << 8;
    let mut bit = 0;
    while bit < 8 {
      crc = if crc & 0x8000 != 0 {
        (crc << 1) ^ 0x1021
      } else {
        crc << 1
      };
      bit += 1;
    }
    tab[idx] = crc;
    idx += 1;
  }
  tab
}

/// Computes the Valkey CRC16 hash of one raw key slice.
fn crc16(raw: &[u8]) -> u16 {
  let mut crc = 0_u16;
  for &byte in raw {
    let idx = usize::from(((crc >> 8) as u8) ^ byte);
    crc = (crc << 8) ^ CRC16_TAB[idx];
  }
  crc
}

/// Computes the hash slot of one key, honoring the Valkey `{hashtag}` rule.
fn key_hash_slot(key: &[u8]) -> u16 {
  let Some(open) = key.iter().position(|&byte| byte == b'{') else {
    return crc16(key) & 0x3FFF;
  };
  let Some(close_rel) = key
    .get(open + 1..)
    .and_then(|tail| tail.iter().position(|&byte| byte == b'}'))
  else {
    return crc16(key) & 0x3FFF;
  };
  if close_rel == 0 {
    return crc16(key) & 0x3FFF;
  }
  let tag_begin = open + 1;
  let tag_end = tag_begin + close_rel;
  crc16(key.get(tag_begin..tag_end).unwrap_or(key)) & 0x3FFF
}

/// Derives the 40-character cluster node identifier from the deployment node id.
fn cluster_node_id_text(node_id: u64) -> String {
  let mut raw = [0_u8; 12];
  raw[..4].copy_from_slice(b"node");
  raw[4..].copy_from_slice(&node_id.to_be_bytes());
  let digest = sha256(&raw);
  hex_lower(&digest[..20])
}

/// Derives the 40-character shard identifier from the deployment node id.
fn cluster_shard_id_text(node_id: u64) -> String {
  let mut raw = [0_u8; 13];
  raw[..5].copy_from_slice(b"shard");
  raw[5..].copy_from_slice(&node_id.to_be_bytes());
  let digest = sha256(&raw);
  hex_lower(&digest[..20])
}

/// Wraps one message body into an `ERR` reply.
fn err_reply(body: &[u8]) -> ScriptReply {
  let mut raw = Vec::with_capacity(body.len() + 4);
  raw.extend_from_slice(b"ERR ");
  raw.extend_from_slice(body);
  ScriptReply::Error(raw)
}

/// Builds the upstream unknown-subcommand or wrong-arity error reply.
fn subcommand_syntax_reply(sub: &[u8]) -> ScriptReply {
  let sub = sanitize_reply_text(sub);
  let mut body = Vec::with_capacity(sub.len() + 64);
  body.extend_from_slice(b"unknown subcommand or wrong number of arguments for '");
  body.extend_from_slice(&sub);
  body.extend_from_slice(b"'. Try CLUSTER HELP.");
  err_reply(&body)
}

/// Builds a verbatim text reply with the `txt:` format tag.
fn verbatim_reply(text: &str) -> ScriptReply {
  let mut raw = Vec::with_capacity(4 + text.len());
  raw.extend_from_slice(b"txt:");
  raw.extend_from_slice(text.as_bytes());
  ScriptReply::Verbatim(raw)
}

/// Builds one bulk reply.
fn bulk_reply(raw: &[u8]) -> ScriptReply {
  ScriptReply::Bulk(raw.to_vec())
}

/// Builds one map key/value pair.
fn pair_reply(key: &[u8], value: ScriptReply) -> (ScriptReply, ScriptReply) {
  (bulk_reply(key), value)
}

/// Maps one storage failure onto the matching reply.
fn store_error_reply(err: StoreError) -> Result<ScriptReply> {
  if matches!(err, StoreError::Base(BaseError::CpuLimit)) {
    return Err(Error::Base(BaseError::CpuLimit));
  }
  Ok(ScriptReply::Error(store_err_body(err)))
}

/// Scans one live database and visits each key belonging to `slot`.
async fn scan_slot_keys<B: KvClient + 'static>(
  store: &ValkeyStore<B>,
  slot: u16,
  mut visit: impl FnMut(&[u8]) -> ControlFlow<()>,
) -> CoreResult<(), StoreError> {
  let cfg = ScanCfg {
    pattern: None,
    count: CLUSTER_SCAN_PAGE,
    type_filter: None,
  };
  let mut cursor = ScanCursor::start();
  loop {
    let page = store.scan(&cursor, &cfg).await?;
    for key in &page.key_li {
      if key_hash_slot(key) == slot && visit(key).is_break() {
        return Ok(());
      }
    }
    cursor = page.cursor;
    if cursor.is_start() {
      return Ok(());
    }
  }
}

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Serves the wire `CLUSTER` command family.
  pub(crate) async fn cmd_cluster(
    &self,
    session: &ValkeySession,
    arg_li: &[Vec<u8>],
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    let reply = self
      .cluster_reply(session.data_scope(), session.db_id, arg_li)
      .await?;
    put_reply_frame(out, &reply.as_frame(), session.version)?;
    Ok(SessionControl::Continue)
  }

  /// Builds the reply of one `CLUSTER` invocation for wire and Lua callers.
  pub(crate) async fn cluster_reply(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    arg_li: &[Vec<u8>],
  ) -> Result<ScriptReply> {
    let Some(sub_raw) = arg_li.first() else {
      return Ok(err_reply(
        b"wrong number of arguments for 'CLUSTER' command",
      ));
    };
    let sub = sub_raw.as_slice();
    let Some(spec) = command_spec_sub(b"CLUSTER", sub) else {
      return Ok(subcommand_syntax_reply(sub));
    };
    if !spec.accepts_arg_cnt(arg_li.len() + 1) {
      return Ok(subcommand_syntax_reply(sub));
    }
    let rest = arg_li.get(1..).unwrap_or(&[]);
    if sub.eq_ignore_ascii_case(b"KEYSLOT")
      && let [key] = rest
    {
      return Ok(ScriptReply::Integer(i64::from(key_hash_slot(key))));
    }
    if sub.eq_ignore_ascii_case(b"SLOTS") {
      return Ok(self.cluster_slots_reply());
    }
    if sub.eq_ignore_ascii_case(b"SHARDS") {
      return Ok(self.cluster_shards_reply());
    }
    if sub.eq_ignore_ascii_case(b"NODES") {
      let node_id = cluster_node_id_text(self.node_id());
      let text = format!(
        "{node_id} {CLUSTER_HOST}:{CLUSTER_PORT}@{CLUSTER_BUS_PORT} myself,master - 0 0 0 connected 0-{CLUSTER_SLOT_MAX}\n"
      );
      return Ok(verbatim_reply(&text));
    }
    if sub.eq_ignore_ascii_case(b"INFO") {
      return Ok(verbatim_reply(CLUSTER_INFO_TEXT));
    }
    if sub.eq_ignore_ascii_case(b"MYID") {
      let node_id = cluster_node_id_text(self.node_id());
      return Ok(bulk_reply(node_id.as_bytes()));
    }
    if sub.eq_ignore_ascii_case(b"MYSHARDID") {
      let shard_id = cluster_shard_id_text(self.node_id());
      return Ok(bulk_reply(shard_id.as_bytes()));
    }
    if sub.eq_ignore_ascii_case(b"HELP") {
      let mut item_li = Vec::with_capacity(CLUSTER_HELP_LI.len() + 1);
      item_li.push(ScriptReply::Simple(CLUSTER_HELP_HEADER.to_vec()));
      item_li.extend(
        CLUSTER_HELP_LI
          .iter()
          .map(|line| ScriptReply::Simple(line.as_bytes().to_vec())),
      );
      return Ok(ScriptReply::Array(item_li));
    }
    if sub.eq_ignore_ascii_case(b"COUNTKEYSINSLOT")
      && let [slot_raw] = rest
    {
      let Some(slot) = parse_i64(slot_raw) else {
        return Ok(err_reply(b"value is not an integer or out of range"));
      };
      if !(0..=CLUSTER_SLOT_MAX).contains(&slot) {
        return Ok(err_reply(b"Invalid slot"));
      }
      let store = match self.open_cluster_store(org_id, db_id).await {
        Ok(store) => store,
        Err(err) => return store_error_reply(err),
      };
      let Some(store) = store else {
        return Ok(ScriptReply::Integer(0));
      };
      let mut cnt = 0_u64;
      let slot = slot as u16;
      if let Err(err) = scan_slot_keys(&store, slot, |_| {
        cnt = cnt.saturating_add(1);
        ControlFlow::Continue(())
      })
      .await
      {
        return store_error_reply(err);
      }
      return Ok(ScriptReply::Integer(clamp_i64(cnt)));
    }
    if sub.eq_ignore_ascii_case(b"GETKEYSINSLOT")
      && let [slot_raw, count_raw] = rest
    {
      let Some(slot) = parse_i64(slot_raw) else {
        return Ok(err_reply(b"value is not an integer or out of range"));
      };
      let Some(count) = parse_i64(count_raw) else {
        return Ok(err_reply(b"value is not an integer or out of range"));
      };
      if !(0..=CLUSTER_SLOT_MAX).contains(&slot) || count < 0 {
        return Ok(err_reply(b"Invalid slot or number of keys"));
      }
      let slot = slot as u16;
      let limit = usize::try_from(count).unwrap_or(usize::MAX);
      let mut key_li = Vec::with_capacity(limit.min(CLUSTER_SCAN_PAGE));
      let store = if limit == 0 {
        None
      } else {
        match self.open_cluster_store(org_id, db_id).await {
          Ok(store) => store,
          Err(err) => return store_error_reply(err),
        }
      };
      if let Some(store) = store
        && let Err(err) = scan_slot_keys(&store, slot, |key| {
          key_li.push(key.to_vec());
          if key_li.len() >= limit {
            ControlFlow::Break(())
          } else {
            ControlFlow::Continue(())
          }
        })
        .await
      {
        return store_error_reply(err);
      }
      return Ok(ScriptReply::Array(
        key_li.into_iter().map(ScriptReply::Bulk).collect(),
      ));
    }
    if (sub.eq_ignore_ascii_case(b"REPLICAS") || sub.eq_ignore_ascii_case(b"SLAVES"))
      && let [node_raw] = rest
    {
      let node_id = cluster_node_id_text(self.node_id());
      if node_raw.as_slice() == node_id.as_bytes() {
        return Ok(ScriptReply::Array(Vec::new()));
      }
      let node_raw = sanitize_reply_text(node_raw);
      let mut body = Vec::with_capacity(node_raw.len() + 16);
      body.extend_from_slice(b"Unknown node ");
      body.extend_from_slice(&node_raw);
      return Ok(err_reply(&body));
    }
    if sub.eq_ignore_ascii_case(b"KEYSLOT")
      || sub.eq_ignore_ascii_case(b"COUNTKEYSINSLOT")
      || sub.eq_ignore_ascii_case(b"GETKEYSINSLOT")
      || sub.eq_ignore_ascii_case(b"REPLICAS")
      || sub.eq_ignore_ascii_case(b"SLAVES")
    {
      return Ok(subcommand_syntax_reply(sub));
    }
    Ok(ScriptReply::Error(CLUSTER_DISABLED.to_vec()))
  }

  /// Opens the selected database for a read-only slot query.
  ///
  /// Returns `Ok(None)` for the reserved system org that owns no data keyspace.
  async fn open_cluster_store(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
  ) -> CoreResult<Option<Rc<ValkeyStore<B>>>, StoreError> {
    if org_id.get() == 0 {
      return Ok(None);
    }
    self.backend.ensure_db(org_id, db_id, false).await?;
    self.backend.open(org_id, db_id).map(Some)
  }

  /// Builds the single-node `CLUSTER SLOTS` mapping.
  fn cluster_slots_reply(&self) -> ScriptReply {
    let node_id = cluster_node_id_text(self.node_id());
    ScriptReply::Array(vec![ScriptReply::Array(vec![
      ScriptReply::Integer(0),
      ScriptReply::Integer(CLUSTER_SLOT_MAX),
      ScriptReply::Array(vec![
        bulk_reply(CLUSTER_HOST.as_bytes()),
        ScriptReply::Integer(i64::from(CLUSTER_PORT)),
        bulk_reply(node_id.as_bytes()),
        ScriptReply::Map(Vec::new()),
      ]),
    ])])
  }

  /// Builds the single-node `CLUSTER SHARDS` mapping.
  fn cluster_shards_reply(&self) -> ScriptReply {
    let node_id = cluster_node_id_text(self.node_id());
    let shard_id = cluster_shard_id_text(self.node_id());
    let node_map = ScriptReply::Map(vec![
      pair_reply(b"id", bulk_reply(node_id.as_bytes())),
      pair_reply(b"port", ScriptReply::Integer(i64::from(CLUSTER_PORT))),
      pair_reply(b"ip", bulk_reply(CLUSTER_HOST.as_bytes())),
      pair_reply(b"endpoint", bulk_reply(CLUSTER_HOST.as_bytes())),
      pair_reply(b"role", bulk_reply(b"master")),
      pair_reply(b"replication-offset", ScriptReply::Integer(0)),
      pair_reply(b"health", bulk_reply(b"online")),
    ]);
    ScriptReply::Array(vec![ScriptReply::Map(vec![
      pair_reply(
        b"slots",
        ScriptReply::Array(vec![
          ScriptReply::Integer(0),
          ScriptReply::Integer(CLUSTER_SLOT_MAX),
        ]),
      ),
      pair_reply(b"nodes", ScriptReply::Array(vec![node_map])),
      pair_reply(b"id", bulk_reply(shard_id.as_bytes())),
    ])])
  }
}
