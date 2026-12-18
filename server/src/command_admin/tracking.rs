use core::str::from_utf8;

use anydb_kv::{GcPd, KvClient};
use anydb_valkey_proto::{
  CmdArg, put_array_len, put_bulk, put_err_msg, put_integer, put_map_len, put_ok,
};
use hio::r#trait::RemoteWake;
use hio_buf::LocalBufMut;

use crate::{
  error::Result, login_reply::clamp_i64, server::ValkeyServer, session::ValkeySession,
  tracking::TrackingCfg,
};

/// Parsed options of one `CLIENT TRACKING ON` invocation.
#[derive(Default)]
struct TrackingOpt {
  redirect: u64,
  bcast: bool,
  optin: bool,
  optout: bool,
  noloop: bool,
  prefix_li: Vec<Vec<u8>>,
}

/// Whether two BCAST prefixes can emit an invalidation for the same key.
fn prefix_overlap(a: &[u8], b: &[u8]) -> bool {
  let min_len = a.len().min(b.len());
  a[..min_len] == b[..min_len]
}

/// Writes the `TRACKING ON` prefix collision error, returning whether both
/// prefix lists are collision free.
fn check_prefix_collision(
  existing_li: &[Vec<u8>],
  new_li: &[Vec<u8>],
  out: &mut LocalBufMut,
) -> Result<bool> {
  for (idx, prefix) in new_li.iter().enumerate() {
    for old in existing_li {
      if prefix_overlap(old, prefix) {
        put_prefix_collision_error(out, prefix, old, false)?;
        return Ok(false);
      }
    }
    for other in &new_li[idx + 1..] {
      if prefix_overlap(prefix, other) {
        put_prefix_collision_error(out, prefix, other, true)?;
        return Ok(false);
      }
    }
  }
  Ok(true)
}

/// Writes one overlapping-prefix error in the upstream wording.
fn put_prefix_collision_error(
  out: &mut LocalBufMut,
  prefix: &[u8],
  other: &[u8],
  same_list: bool,
) -> Result<()> {
  let mut msg = Vec::with_capacity(prefix.len() + other.len() + 96);
  msg.extend_from_slice(b"ERR Prefix '");
  msg.extend_from_slice(prefix);
  msg.extend_from_slice(b"' overlaps with ");
  if same_list {
    msg.extend_from_slice(b"another provided prefix '");
  } else {
    msg.extend_from_slice(b"an existing prefix '");
  }
  msg.extend_from_slice(other);
  msg.extend_from_slice(b"'. Prefixes for a single client must not overlap.");
  put_err_msg(out, &msg)?;
  Ok(())
}

/// Writes the `flags` / `redirect` / `prefixes` map of `CLIENT TRACKINGINFO`.
pub(super) fn put_tracking_info(session: &ValkeySession, out: &mut LocalBufMut) -> Result<()> {
  let cfg = &session.tracking.cfg;
  let mut flag_cnt = 1_usize;
  if cfg.enabled {
    flag_cnt += usize::from(cfg.bcast)
      + usize::from(cfg.optin)
      + usize::from(cfg.optout)
      + usize::from(cfg.optin && cfg.caching)
      + usize::from(cfg.optout && cfg.caching)
      + usize::from(cfg.noloop)
      + usize::from(cfg.broken_redirect);
  }
  put_map_len(out, session.version, Some(3))?;
  put_bulk(out, Some(b"flags"))?;
  put_array_len(out, Some(flag_cnt))?;
  put_bulk(out, Some(if cfg.enabled { b"on" } else { b"off" }))?;
  if cfg.enabled {
    if cfg.bcast {
      put_bulk(out, Some(b"bcast"))?;
    }
    if cfg.optin {
      put_bulk(out, Some(b"optin"))?;
      if cfg.caching {
        put_bulk(out, Some(b"caching-yes"))?;
      }
    }
    if cfg.optout {
      put_bulk(out, Some(b"optout"))?;
      if cfg.caching {
        put_bulk(out, Some(b"caching-no"))?;
      }
    }
    if cfg.noloop {
      put_bulk(out, Some(b"noloop"))?;
    }
    if cfg.broken_redirect {
      put_bulk(out, Some(b"broken_redirect"))?;
    }
  }
  put_bulk(out, Some(b"redirect"))?;
  let redirect = if cfg.enabled {
    clamp_i64(cfg.redirect)
  } else {
    -1
  };
  put_integer(out, redirect)?;
  put_bulk(out, Some(b"prefixes"))?;
  if cfg.enabled && cfg.bcast && !cfg.prefix_li.is_empty() {
    put_array_len(out, Some(cfg.prefix_li.len()))?;
    for prefix in &cfg.prefix_li {
      put_bulk(out, Some(prefix))?;
    }
  } else {
    put_array_len(out, Some(0))?;
  }
  Ok(())
}

/// Serves `CLIENT CACHING YES|NO` on the session.
pub(super) fn put_client_caching(
  session: &mut ValkeySession,
  arg_li: &[CmdArg<'_>],
  out: &mut LocalBufMut,
) -> Result<()> {
  let [arg] = arg_li else {
    put_err_msg(
      out,
      b"wrong number of arguments for 'client|caching' command",
    )?;
    return Ok(());
  };
  if !session.tracking.enabled() {
    put_err_msg(
      out,
      b"CLIENT CACHING can be called only when the client is in tracking mode with OPTIN or OPTOUT mode enabled",
    )?;
    return Ok(());
  }
  let raw = arg.as_bytes();
  if raw.eq_ignore_ascii_case(b"YES") {
    if !session.tracking.cfg.optin {
      put_err_msg(
        out,
        b"CLIENT CACHING YES is only valid when tracking is enabled in OPTIN mode.",
      )?;
      return Ok(());
    }
  } else if raw.eq_ignore_ascii_case(b"NO") {
    if !session.tracking.cfg.optout {
      put_err_msg(
        out,
        b"CLIENT CACHING NO is only valid when tracking is enabled in OPTOUT mode.",
      )?;
      return Ok(());
    }
  } else {
    put_err_msg(out, b"syntax error")?;
    return Ok(());
  }
  session.tracking.cfg.caching = true;
  put_ok(out)?;
  Ok(())
}

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Serves `CLIENT TRACKING ON|OFF [REDIRECT id] [PREFIX p ...] [BCAST]
  /// [OPTIN] [OPTOUT] [NOLOOP]`.
  pub(super) async fn client_tracking(
    &self,
    session: &mut ValkeySession,
    arg_li: &[CmdArg<'_>],
    out: &mut LocalBufMut,
  ) -> Result<()> {
    if arg_li.is_empty() {
      put_err_msg(
        out,
        b"wrong number of arguments for 'client|tracking' command",
      )?;
      return Ok(());
    }
    let status = arg_li[0].as_bytes();
    let mut opt = TrackingOpt::default();
    let mut idx = 1_usize;
    while idx < arg_li.len() {
      let token = arg_li[idx].as_bytes();
      if token.eq_ignore_ascii_case(b"REDIRECT") {
        let Some(raw) = arg_li.get(idx + 1) else {
          put_err_msg(out, b"syntax error")?;
          return Ok(());
        };
        idx += 2;
        if opt.redirect != 0 {
          put_err_msg(out, b"A client can only redirect to a single other client")?;
          return Ok(());
        }
        let Ok(text) = from_utf8(raw.as_bytes()) else {
          put_err_msg(out, b"value is not an integer or out of range")?;
          return Ok(());
        };
        let Ok(redir) = text.parse::<i64>() else {
          put_err_msg(out, b"value is not an integer or out of range")?;
          return Ok(());
        };
        if redir <= 0 {
          put_err_msg(out, b"The client ID you want redirect to does not exist")?;
          return Ok(());
        }
        opt.redirect = redir as u64;
      } else if token.eq_ignore_ascii_case(b"BCAST") {
        opt.bcast = true;
        idx += 1;
      } else if token.eq_ignore_ascii_case(b"OPTIN") {
        opt.optin = true;
        idx += 1;
      } else if token.eq_ignore_ascii_case(b"OPTOUT") {
        opt.optout = true;
        idx += 1;
      } else if token.eq_ignore_ascii_case(b"NOLOOP") {
        opt.noloop = true;
        idx += 1;
      } else if token.eq_ignore_ascii_case(b"PREFIX") {
        let Some(raw) = arg_li.get(idx + 1) else {
          put_err_msg(out, b"syntax error")?;
          return Ok(());
        };
        opt.prefix_li.push(raw.as_bytes().to_vec());
        idx += 2;
      } else {
        put_err_msg(out, b"syntax error")?;
        return Ok(());
      }
    }
    if status.eq_ignore_ascii_case(b"OFF") {
      session.tracking.disable();
      put_ok(out)?;
      return Ok(());
    }
    if !status.eq_ignore_ascii_case(b"ON") {
      put_err_msg(out, b"syntax error")?;
      return Ok(());
    }
    if !opt.bcast && !opt.prefix_li.is_empty() {
      put_err_msg(out, b"PREFIX option requires BCAST mode to be enabled")?;
      return Ok(());
    }
    if opt.bcast && (opt.optin || opt.optout) {
      put_err_msg(out, b"OPTIN and OPTOUT are not compatible with BCAST")?;
      return Ok(());
    }
    if opt.optin && opt.optout {
      put_err_msg(out, b"You can't specify both OPTIN mode and OPTOUT mode")?;
      return Ok(());
    }
    if opt.redirect != 0
      && !self
        .verify_redirect_target(session.client_id, session.data_scope(), opt.redirect)
        .await
    {
      put_err_msg(out, b"The client ID you want redirect to does not exist")?;
      return Ok(());
    }
    let cur = session.tracking.cfg.clone();
    if cur.enabled {
      if cur.bcast != opt.bcast {
        put_err_msg(
          out,
          b"You can't switch BCAST mode on/off before disabling tracking for this client, and then re-enabling it with a different mode.",
        )?;
        return Ok(());
      }
      if (opt.optin && cur.optout) || (opt.optout && cur.optin) {
        put_err_msg(
          out,
          b"You can't switch OPTIN/OPTOUT mode before disabling tracking for this client, and then re-enabling it with a different mode.",
        )?;
        return Ok(());
      }
    }
    let prefix_li = if opt.bcast {
      if opt.prefix_li.is_empty() {
        vec![Vec::new()]
      } else {
        opt.prefix_li
      }
    } else {
      Vec::new()
    };
    if opt.bcast && !check_prefix_collision(&cur.prefix_li, &prefix_li, out)? {
      return Ok(());
    }
    let org_id = session.data_scope();
    let db_id = session.db_id;
    let phys_db = self.backend.core.phys_db(org_id, db_id);
    let cfg = TrackingCfg {
      enabled: true,
      bcast: opt.bcast,
      optin: opt.optin,
      optout: opt.optout,
      noloop: opt.noloop,
      caching: cur.caching,
      prev_client: true,
      redirect: opt.redirect,
      prefix_li,
      broken_redirect: false,
    };
    session
      .tracking
      .apply_cfg(session.client_id, org_id, db_id, phys_db, cfg);
    put_ok(out)?;
    Ok(())
  }
}
