//! Keyspace notification command mapping and pub/sub delivery.
//!
//! Store commits hand their key events to a sink installed by this core. The
//! sink formats the `__keyspace@<db>__:<key>` and `__keyevent@<db>__:<event>`
//! channels and publishes them through the existing pub/sub hub and cross-core
//! mesh, so notifications reuse the normal subscriber wake and fan-out path.

use core::{cell::RefCell, str};
use std::rc::Rc;

use anydb_base::OrgId;
use anydb_valkey_store::{NotifyBatch, NotifyFlags, NotifyMode, NotifySink};
use hio::r#trait::RemoteWake;
use itoa::Buffer as ItoaBuffer;

use crate::{
  pubsub::{MeshEvent, MeshPub},
  pubsub_hub::PubSubHub,
  pubsub_inbox::MeshFanout,
  server::ValkeyServer,
};

/// Longest command name mapped to a notification mode.
const CMD_NAME_MAX: usize = 32;
/// Exact keyspace channel prefix before the database number.
const KEYSPACE_PREFIX: &[u8] = b"__keyspace@";
/// Exact keyevent channel prefix before the database number.
const KEYEVENT_PREFIX: &[u8] = b"__keyevent@";
/// Separator between the database number and channel suffix.
const DB_SEPARATOR: &[u8] = b"__:";

/// Maps one data command name onto its keyspace event mode.
pub(crate) fn command_mode(name: &[u8]) -> Option<NotifyMode> {
  if name.is_empty() || name.len() > CMD_NAME_MAX {
    return None;
  }
  let mut buf = [0_u8; CMD_NAME_MAX];
  for (dst, src) in buf.iter_mut().zip(name) {
    *dst = src.to_ascii_lowercase();
  }
  let key = str::from_utf8(&buf[..name.len()]).ok()?;
  let standard = |event, class| Some(NotifyMode::Standard { event, class });
  let put_only = |event, class| Some(NotifyMode::PutOnly { event, class });
  match key {
    // String writes and expiry-aware setters.
    "set" | "setnx" | "setex" | "psetex" | "mset" | "msetnx" | "msetex" | "getset" => {
      Some(NotifyMode::Set { event: "set" })
    }
    "getex" => Some(NotifyMode::Expire),
    "incr" | "incrby" | "increx" => standard("incrby", NotifyFlags::STRING),
    "decr" | "decrby" => standard("decrby", NotifyFlags::STRING),
    "incrbyfloat" => standard("incrbyfloat", NotifyFlags::STRING),
    "append" => standard("append", NotifyFlags::STRING),
    "setrange" => standard("setrange", NotifyFlags::STRING),
    "setbit" | "bitfield" | "bitop" => standard("setbit", NotifyFlags::STRING),
    "pfadd" => standard("pfadd", NotifyFlags::STRING),
    "pfmerge" => standard("pfmerge", NotifyFlags::STRING),
    // Generic key lifecycle commands.
    "del" | "unlink" | "getdel" | "delex" | "delifeq" => standard("del", NotifyFlags::GENERIC),
    "expire" | "pexpire" | "expireat" | "pexpireat" => Some(NotifyMode::Expire),
    "persist" => standard("persist", NotifyFlags::GENERIC),
    "rename" | "renamenx" => Some(NotifyMode::Rename),
    "move" => Some(NotifyMode::Move),
    "copy" => put_only("copy_to", NotifyFlags::GENERIC),
    "restore" => standard("restore", NotifyFlags::GENERIC),
    "sort" => put_only("sortstore", NotifyFlags::GENERIC),
    // List commands.
    "lpush" | "lpushx" => standard("lpush", NotifyFlags::LIST),
    "rpush" | "rpushx" => standard("rpush", NotifyFlags::LIST),
    "lpop" | "lmpop" => standard("lpop", NotifyFlags::LIST),
    "rpop" => standard("rpop", NotifyFlags::LIST),
    "lset" => standard("lset", NotifyFlags::LIST),
    "lrem" => standard("lrem", NotifyFlags::LIST),
    "ltrim" => standard("ltrim", NotifyFlags::LIST),
    "linsert" => standard("linsert", NotifyFlags::LIST),
    "lmove" => standard("lmove", NotifyFlags::LIST),
    "rpoplpush" => standard("rpoplpush", NotifyFlags::LIST),
    // Hash commands.
    "hset" | "hsetnx" | "hmset" => standard("hset", NotifyFlags::HASH),
    "hdel" => standard("hdel", NotifyFlags::HASH),
    "hincrby" => standard("hincrby", NotifyFlags::HASH),
    "hincrbyfloat" => standard("hincrbyfloat", NotifyFlags::HASH),
    "hsetex" => standard("hsetex", NotifyFlags::HASH),
    "hexpire" | "hpexpire" | "hexpireat" | "hpexpireat" => standard("hexpire", NotifyFlags::HASH),
    // Set commands.
    "sadd" => standard("sadd", NotifyFlags::SET),
    "srem" => standard("srem", NotifyFlags::SET),
    "spop" => standard("spop", NotifyFlags::SET),
    "smove" => standard("smove", NotifyFlags::SET),
    // Sorted-set commands.
    "zadd" => standard("zadd", NotifyFlags::ZSET),
    "zincrby" => standard("zincrby", NotifyFlags::ZSET),
    "zrem" => standard("zrem", NotifyFlags::ZSET),
    "zpopmin" => standard("zpopmin", NotifyFlags::ZSET),
    "zpopmax" => standard("zpopmax", NotifyFlags::ZSET),
    "zremrangebyrank" => standard("zremrangebyrank", NotifyFlags::ZSET),
    "zremrangebyscore" => standard("zremrangebyscore", NotifyFlags::ZSET),
    "zremrangebylex" => standard("zremrangebylex", NotifyFlags::ZSET),
    "zdiffstore" => standard("zdiffstore", NotifyFlags::ZSET),
    "zunionstore" | "zinterstore" | "zrangestore" => standard("zadd", NotifyFlags::ZSET),
    // Geo commands store sorted sets.
    "geoadd" => standard("geoadd", NotifyFlags::ZSET),
    // Stream commands.
    "xadd" => standard("xadd", NotifyFlags::STREAM),
    "xdel" => standard("xdel", NotifyFlags::STREAM),
    "xtrim" => standard("xtrim", NotifyFlags::STREAM),
    "xgroup" => standard("xgroup", NotifyFlags::STREAM),
    "xack" => standard("xack", NotifyFlags::STREAM),
    "xclaim" => standard("xclaim", NotifyFlags::STREAM),
    "xautoclaim" => standard("xautoclaim", NotifyFlags::STREAM),
    "xsetid" => standard("xsetid", NotifyFlags::STREAM),
    // Module commands.
    "json.set" => standard("json.set", NotifyFlags::MODULE),
    "json.del" => standard("json.del", NotifyFlags::MODULE),
    "json.arrappend" => standard("json.arrappend", NotifyFlags::MODULE),
    "json.arrinsert" => standard("json.arrinsert", NotifyFlags::MODULE),
    "json.arrpop" => standard("json.arrpop", NotifyFlags::MODULE),
    "json.numincrby" => standard("json.numincrby", NotifyFlags::MODULE),
    "json.merge" => standard("json.merge", NotifyFlags::MODULE),
    _ => None,
  }
}

impl<B: anydb_kv::KvClient + 'static, W: RemoteWake, P: anydb_kv::GcPd + Clone + 'static>
  ValkeyServer<B, W, P>
{
  /// Installs the core's pub/sub delivery sink once before the first command.
  pub(crate) fn ensure_notify_sink(&self) {
    if self.backend.core.notify_sink_installed() {
      return;
    }
    let pubsub = Rc::clone(&self.pubsub);
    let mesh_peer = Rc::clone(&self.mesh_peer);
    let flags = self.backend.core.notify_handle().flags;
    let sink: NotifySink = Rc::new(move |batch| {
      deliver_batch(&pubsub, &mesh_peer, flags.get(), batch);
    });
    self.backend.core.install_notify_sink(sink);
  }
}

/// Publishes every event of one committed batch through pub/sub and the mesh.
fn deliver_batch<W: RemoteWake>(
  pubsub: &RefCell<PubSubHub>,
  mesh_peer: &RefCell<MeshFanout<W>>,
  flags: NotifyFlags,
  batch: &NotifyBatch,
) {
  if !flags.has_output() {
    return;
  }
  let mut db_buf = ItoaBuffer::new();
  let db_text = db_buf.format(batch.db_id.get());
  let mut channel = Vec::with_capacity(64 + 32);
  for event in &batch.event_li {
    if !flags.has(event.class) {
      continue;
    }
    if flags.has(NotifyFlags::KEYSPACE) {
      channel.clear();
      channel.extend_from_slice(KEYSPACE_PREFIX);
      channel.extend_from_slice(db_text.as_bytes());
      channel.extend_from_slice(DB_SEPARATOR);
      channel.extend_from_slice(&event.key);
      publish_channel(
        pubsub,
        mesh_peer,
        batch.org_id,
        &channel,
        event.event.as_bytes(),
      );
    }
    if flags.has(NotifyFlags::KEYEVENT) {
      channel.clear();
      channel.extend_from_slice(KEYEVENT_PREFIX);
      channel.extend_from_slice(db_text.as_bytes());
      channel.extend_from_slice(DB_SEPARATOR);
      channel.extend_from_slice(event.event.as_bytes());
      publish_channel(pubsub, mesh_peer, batch.org_id, &channel, &event.key);
    }
  }
}

/// Delivers one channel message locally and to every linked mesh peer.
fn publish_channel<W: RemoteWake>(
  pubsub: &RefCell<PubSubHub>,
  mesh_peer: &RefCell<MeshFanout<W>>,
  org_id: OrgId,
  channel: &[u8],
  payload: &[u8],
) {
  let _ = pubsub
    .borrow_mut()
    .deliver_local(org_id, false, channel, payload);
  let byte = MeshEvent::pub_byte_len(channel.len(), payload.len());
  let _ = mesh_peer.borrow().publish_pub(byte, || {
    MeshEvent::Pub(MeshPub {
      org_id,
      is_shard: false,
      channel: channel.to_vec(),
      payload: payload.to_vec(),
    })
  });
}
