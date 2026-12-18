use core::str::from_utf8;

use anydb_base::now_ms;
use anydb_kv::{GcPd, KvClient};
use anydb_valkey_proto::{CmdArg, put_err_msg, put_ok};
use hio::{time::now_ms as mono_ms, r#trait::RemoteWake};
use hio_buf::LocalBufMut;
use hipstr::LocalHipStr;

use crate::{
  command_acl_reply::protocol_text,
  error::Result,
  server::ValkeyServer,
  session::{CLIENT_INFO_MAX_BYTE, CLIENT_NAME_MAX_BYTE, ValkeySession},
};

/// Stores one validated client name.
pub(crate) fn set_client_name(session: &mut ValkeySession, raw: &[u8]) -> bool {
  let Some(name) = client_name_text(raw) else {
    return false;
  };
  session.client_name = Some(name);
  true
}

/// Parses and installs `CLIENT PAUSE <timeout> [WRITE|ALL]`.
pub(super) fn client_pause<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static>(
  server: &ValkeyServer<B, W, P>,
  arg_li: &[CmdArg<'_>],
  out: &mut LocalBufMut,
) -> Result<()> {
  let (raw_timeout, all) = match arg_li {
    [timeout] => (timeout, true),
    [timeout, mode] => {
      let mode = mode.as_bytes();
      if mode.eq_ignore_ascii_case(b"WRITE") {
        (timeout, false)
      } else if mode.eq_ignore_ascii_case(b"ALL") {
        (timeout, true)
      } else {
        put_err_msg(out, b"CLIENT PAUSE mode must be WRITE or ALL")?;
        return Ok(());
      }
    }
    _ => {
      put_err_msg(out, b"wrong number of arguments for 'client|pause' command")?;
      return Ok(());
    }
  };
  let Ok(text) = from_utf8(raw_timeout.as_bytes()) else {
    put_err_msg(out, b"timeout is not an integer or out of range")?;
    return Ok(());
  };
  let Ok(ms) = text.parse::<i64>() else {
    put_err_msg(out, b"timeout is not an integer or out of range")?;
    return Ok(());
  };
  if ms < 0 {
    put_err_msg(out, b"timeout is negative")?;
    return Ok(());
  }
  let Ok(timeout_ms) = u64::try_from(ms) else {
    put_err_msg(out, b"timeout is out of range")?;
    return Ok(());
  };
  if timeout_ms > i64::MAX as u64 - mono_ms() {
    put_err_msg(out, b"timeout is out of range")?;
    return Ok(());
  }
  server.active.pause(timeout_ms, all);
  put_ok(out)?;
  Ok(())
}

/// Validates one `CLIENT SETNAME` value without installing it.
pub(crate) fn client_name_text(raw: &[u8]) -> Option<LocalHipStr<'static>> {
  protocol_text(raw, CLIENT_NAME_MAX_BYTE).map(|name| LocalHipStr::from(name.to_owned()))
}

/// Renders the `CLIENT LIST` line of one session.
pub(super) fn client_line(session: &ValkeySession) -> String {
  let name = session.client_name.as_ref().map_or("", LocalHipStr::as_str);
  let identity = session
    .identity
    .as_ref()
    .map_or("default", |identity| identity.role_name.as_str());
  format!(
    "id={} name={} user={} db={} resp={} flags=N",
    session.client_id,
    name,
    identity,
    session.db_id.get(),
    session.version.hello_ver()
  )
}

/// Renders the `CLIENT INFO` line of the current session.
pub(super) fn client_info_line(session: &ValkeySession) -> String {
  let name = session.client_name.as_ref().map_or("", LocalHipStr::as_str);
  let identity = session
    .identity
    .as_ref()
    .map_or("default", |identity| identity.role_name.as_str());
  let cmd = session.current_cmd.as_ref().map_or("", LocalHipStr::as_str);
  let addr = session
    .peer
    .map_or_else(String::new, |peer| peer.to_string());
  let lib_name = session.lib_name.as_ref().map_or("", LocalHipStr::as_str);
  let lib_ver = session.lib_ver.as_ref().map_or("", LocalHipStr::as_str);
  let now = now_ms();
  let age = now.saturating_sub(session.connected_at_ms) / 1_000;
  let idle = now.saturating_sub(session.last_cmd_ms) / 1_000;
  format!(
    "id={} addr={} name={} age={age} idle={idle} flags=N db={} resp={} cmd={cmd} user={identity} lib-name={lib_name} lib-ver={lib_ver}",
    session.client_id,
    addr,
    name,
    session.db_id.get(),
    session.version.hello_ver()
  )
}

/// Applies one `CLIENT SETINFO` option.
pub(super) fn set_client_info(
  session: &mut ValkeySession,
  arg_li: &[CmdArg<'_>],
  out: &mut LocalBufMut,
) -> Result<()> {
  let [option, value] = arg_li else {
    put_err_msg(
      out,
      b"wrong number of arguments for 'client|setinfo' command",
    )?;
    return Ok(());
  };
  let raw = value.as_bytes();
  if raw.len() > CLIENT_INFO_MAX_BYTE {
    put_err_msg(
      out,
      b"lib-name/lib-ver must be a string of 128 characters or less",
    )?;
    return Ok(());
  }
  let Ok(text) = from_utf8(raw) else {
    put_err_msg(
      out,
      b"lib-name/lib-ver must be a string of 128 characters or less",
    )?;
    return Ok(());
  };
  let text = LocalHipStr::from(text.to_owned());
  if option.as_bytes().eq_ignore_ascii_case(b"LIB-NAME") {
    session.lib_name = Some(text);
  } else if option.as_bytes().eq_ignore_ascii_case(b"LIB-VER") {
    session.lib_ver = Some(text);
  } else {
    put_err_msg(
      out,
      b"CLIENT SETINFO must be specified with one of the following options: LIB-NAME, LIB-VER",
    )?;
    return Ok(());
  }
  put_ok(out)?;
  Ok(())
}

pub(super) enum KillTarget<'a> {
  Id(u64),
  User { user: &'a [u8], skip_me: bool },
}

/// Parses `CLIENT KILL` arguments (`<id>`, `ID <id>`, or `USER <user> [SKIPME yes|no]`).
pub(super) fn client_kill_target<'a>(arg_li: &'a [CmdArg<'a>]) -> Option<KillTarget<'a>> {
  if let [id] = arg_li {
    return anydb_base::parse_u64(id.as_bytes()).map(KillTarget::Id);
  }
  let mut id_target = None;
  let mut user_target = None;
  let mut skip_me = true;
  let mut idx = 0_usize;
  if !arg_li.len().is_multiple_of(2) || arg_li.is_empty() {
    return None;
  }
  while idx < arg_li.len() {
    let key = arg_li[idx].as_bytes();
    let val = arg_li[idx + 1].as_bytes();
    if key.eq_ignore_ascii_case(b"ID") {
      id_target = Some(anydb_base::parse_u64(val)?);
    } else if key.eq_ignore_ascii_case(b"USER") {
      user_target = Some(val);
    } else if key.eq_ignore_ascii_case(b"SKIPME") {
      if val.eq_ignore_ascii_case(b"NO") {
        skip_me = false;
      } else if val.eq_ignore_ascii_case(b"YES") {
        skip_me = true;
      } else {
        return None;
      }
    } else {
      return None;
    }
    idx += 2;
  }
  if let Some(id) = id_target {
    Some(KillTarget::Id(id))
  } else {
    user_target.map(|user| KillTarget::User { user, skip_me })
  }
}
