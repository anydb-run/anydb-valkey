//! `PUBLISH`, `SUBSCRIBE`, `PSUBSCRIBE`, `SSUBSCRIBE` and `PUBSUB` handlers.
//!
//! Every handler runs after the unified ACL check, so a denied command, channel
//! or database already produced `-NOAUTH` or `-NOPERM` and the exact denied
//! channel is already in `ACL LOG`. Acknowledgements and messages both use
//! [`anydb_valkey_proto::put_push_len`], which emits a RESP3 push frame and a
//! RESP2 array from the same call.

use anydb_base::OrgId;
use anydb_kv::{GcPd, KvClient};
use anydb_valkey_proto::{
  CmdArg, CmdArgLi, Error as ProtoError, RespVersion, put_array_len, put_bulk, put_err_msg,
  put_integer, put_null, put_push_len,
};
use hio::r#trait::RemoteWake;
use hio_buf::LocalBufMut;

use crate::{
  cmd_table::{PubSubRoute, RouteKind, resolve},
  command::SessionControl,
  command_acl::{put_parse_error, sanitize_reply_text},
  error::Result,
  login_reply::clamp_i64,
  meta_codec::encode_pubsub_value,
  pubsub::SubKind,
  server::ValkeyServer,
  session::ValkeySession,
};

/// Writes the RESP2 subscribed-mode command rejection.
pub(crate) fn put_subscribed_error(out: &mut LocalBufMut, name: &[u8]) -> Result<()> {
  let name = sanitize_reply_text(name);
  let mut msg = Vec::with_capacity(name.len() + 96);
  msg.extend_from_slice(b"Can't execute '");
  msg.extend_from_slice(&name);
  msg.extend_from_slice(
    b"': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context",
  );
  put_err_msg(out, &msg)?;
  Ok(())
}

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Serves one pub/sub command.
  pub(crate) async fn cmd_pubsub(
    &self,
    session: &mut ValkeySession,
    name: &[u8],
    list: &CmdArgLi<'_>,
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    let rest = list.rest();
    let Some(RouteKind::PubSub(kind)) = resolve(name).map(|route| route.kind) else {
      return Ok(SessionControl::Continue);
    };
    if kind == PubSubRoute::Publish {
      return self.cmd_publish(session, name, rest, out, false).await;
    }
    if kind == PubSubRoute::SPublish {
      return self.cmd_publish(session, name, rest, out, true).await;
    }
    if kind == PubSubRoute::Introspect {
      return self.cmd_pubsub_introspect(session, rest, out);
    }
    let (sub_kind, ack) = match kind {
      PubSubRoute::Subscribe => (SubKind::Chan, b"subscribe".as_slice()),
      PubSubRoute::PSubscribe => (SubKind::Pattern, b"psubscribe".as_slice()),
      PubSubRoute::SSubscribe => (SubKind::Shard, b"ssubscribe".as_slice()),
      PubSubRoute::Unsubscribe => (SubKind::Chan, b"unsubscribe".as_slice()),
      PubSubRoute::PUnsubscribe => (SubKind::Pattern, b"punsubscribe".as_slice()),
      _ => (SubKind::Shard, b"sunsubscribe".as_slice()),
    };
    if matches!(
      kind,
      PubSubRoute::Unsubscribe | PubSubRoute::PUnsubscribe | PubSubRoute::SUnsubscribe
    ) {
      return self.cmd_unsubscribe(session, sub_kind, ack, rest, out);
    }
    if rest.is_empty() {
      put_arity(out, name)?;
      return Ok(SessionControl::Continue);
    }
    self.cmd_subscribe(session, sub_kind, ack, rest, out)
  }

  /// Registers every requested subscription and acknowledges each one.
  fn cmd_subscribe(
    &self,
    session: &mut ValkeySession,
    kind: SubKind,
    ack: &[u8],
    rest: &[CmdArg<'_>],
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    for arg in rest {
      session.pubsub.subscribe(kind, arg.as_bytes());
      let version = session.version;
      put_sub_ack(
        out,
        version,
        ack,
        Some(arg.as_bytes()),
        session.pubsub.ack_cnt(kind),
      )?;
    }
    session.subscribed = session.pubsub.has_any();
    Ok(SessionControl::Continue)
  }

  /// Drops every requested subscription and acknowledges each one.
  fn cmd_unsubscribe(
    &self,
    session: &mut ValkeySession,
    kind: SubKind,
    ack: &[u8],
    rest: &[CmdArg<'_>],
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    if rest.is_empty() {
      let count = session.pubsub.ack_cnt(kind);
      let removed_li = session.pubsub.unsubscribe_all(kind);
      if removed_li.is_empty() {
        let version = session.version;
        put_sub_ack(out, version, ack, None, count)?;
      } else {
        let mut remaining = count;
        for name in &removed_li {
          // Every acknowledgement reports the count left after its own
          // removal, so the zero-argument form counts down to zero.
          remaining = remaining.saturating_sub(1);
          let version = session.version;
          put_sub_ack(out, version, ack, Some(name), remaining)?;
        }
      }
    } else {
      for arg in rest {
        session.pubsub.unsubscribe(kind, arg.as_bytes());
        let version = session.version;
        put_sub_ack(
          out,
          version,
          ack,
          Some(arg.as_bytes()),
          session.pubsub.ack_cnt(kind),
        )?;
      }
    }
    session.subscribed = session.pubsub.has_any();
    Ok(SessionControl::Continue)
  }

  /// Publishes one channel or shard message and reports the receiver count.
  async fn cmd_publish(
    &self,
    session: &ValkeySession,
    name: &[u8],
    rest: &[CmdArg<'_>],
    out: &mut LocalBufMut,
    is_shard: bool,
  ) -> Result<SessionControl> {
    let [channel, payload] = rest else {
      put_arity(out, name)?;
      return Ok(SessionControl::Continue);
    };
    let cnt = self
      .publish(
        session.data_scope(),
        is_shard,
        channel.as_bytes(),
        payload.as_bytes(),
      )
      .await?;
    put_integer(out, clamp_i64(u64::try_from(cnt).unwrap_or(u64::MAX)))?;
    Ok(SessionControl::Continue)
  }

  /// Publishes one payload for an org and returns the local subscriber count.
  ///
  /// Lua scripts reach the same path, so a script-issued `PUBLISH` registers
  /// the shared feed row and fans out locally exactly like a wire command.
  pub(crate) async fn publish(
    &self,
    org_id: OrgId,
    is_shard: bool,
    channel: &[u8],
    payload: &[u8],
  ) -> Result<usize> {
    // The shared registry row carries the publisher node and core so every
    // peer can deliver it through its CDC consumer, while this node fans out
    // locally and lets its whole node skip the row on the feed.
    let value = encode_pubsub_value(self.node_id(), u64::from(self.core_id()), payload);
    self
      .backend
      .publish_row(org_id, is_shard, channel, &value)
      .await?;
    self.pubsub_publish(org_id, is_shard, channel, payload)
  }

  /// Serves the `PUBSUB` introspection subcommands.
  fn cmd_pubsub_introspect(
    &self,
    session: &ValkeySession,
    rest: &[CmdArg<'_>],
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    let Some(sub) = rest.first() else {
      put_arity(out, b"pubsub")?;
      return Ok(SessionControl::Continue);
    };
    let sub = sub.as_bytes();
    let arg_li = rest.get(1..).unwrap_or(&[]);
    let org_id = session.data_scope();
    if sub.eq_ignore_ascii_case(b"CHANNELS") {
      let pattern = arg_li.first().map(CmdArg::as_bytes);
      let channel_li = self.pubsub.borrow().channel_li(org_id, pattern);
      put_array_len(out, Some(channel_li.len()))?;
      for channel in &channel_li {
        put_bulk(out, Some(channel))?;
      }
    } else if sub.eq_ignore_ascii_case(b"NUMSUB") {
      put_array_len(out, Some(arg_li.len().saturating_mul(2)))?;
      for channel in arg_li {
        let cnt = self
          .pubsub
          .borrow()
          .channel_sub_cnt(org_id, channel.as_bytes());
        put_bulk(out, Some(channel.as_bytes()))?;
        put_integer(out, clamp_i64(u64::try_from(cnt).unwrap_or(u64::MAX)))?;
      }
    } else if sub.eq_ignore_ascii_case(b"NUMPAT") {
      let cnt = self.pubsub.borrow().pattern_cnt(org_id);
      put_integer(out, clamp_i64(u64::try_from(cnt).unwrap_or(u64::MAX)))?;
    } else if sub.eq_ignore_ascii_case(b"SHARDCHANNELS") {
      let pattern = arg_li.first().map(CmdArg::as_bytes);
      let channel_li = self.pubsub.borrow().shard_channel_li(org_id, pattern);
      put_array_len(out, Some(channel_li.len()))?;
      for channel in &channel_li {
        put_bulk(out, Some(channel))?;
      }
    } else if sub.eq_ignore_ascii_case(b"SHARDNUMSUB") {
      put_array_len(out, Some(arg_li.len().saturating_mul(2)))?;
      for channel in arg_li {
        let cnt = self
          .pubsub
          .borrow()
          .shard_sub_cnt(org_id, channel.as_bytes());
        put_bulk(out, Some(channel.as_bytes()))?;
        put_integer(out, clamp_i64(u64::try_from(cnt).unwrap_or(u64::MAX)))?;
      }
    } else {
      let sub = sanitize_reply_text(sub);
      let mut msg = Vec::with_capacity(sub.len() + 64);
      msg.extend_from_slice(b"Unknown PUBSUB subcommand or wrong number of arguments for '");
      msg.extend_from_slice(&sub);
      msg.extend_from_slice(b"'");
      put_err_msg(out, &msg)?;
    }
    Ok(SessionControl::Continue)
  }
}

/// Writes one subscribe or unsubscribe acknowledgement.
fn put_sub_ack(
  out: &mut LocalBufMut,
  version: RespVersion,
  kind: &[u8],
  name: Option<&[u8]>,
  count: usize,
) -> Result<()> {
  put_push_len(out, version, 3)?;
  put_bulk(out, Some(kind))?;
  match name {
    Some(name) => put_bulk(out, Some(name))?,
    None => put_null(out, version)?,
  }
  put_integer(out, clamp_i64(u64::try_from(count).unwrap_or(u64::MAX)))?;
  Ok(())
}

/// Writes the wrong-arity error of one pub/sub command.
fn put_arity(out: &mut LocalBufMut, name: &[u8]) -> Result<()> {
  put_parse_error(out, name, &ProtoError::Arity)?;
  Ok(())
}
