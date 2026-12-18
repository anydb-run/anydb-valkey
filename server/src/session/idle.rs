use core::net::SocketAddr;

use anydb_base::{DatabaseId, EffectiveTimeout, OrgId, Tso, UserId};
use anydb_engine_spi::SessionIdentity;
use anydb_valkey_proto::RespVersion;
use hipstr::LocalHipStr;
use itoa::Buffer as ItoaBuffer;

use super::{
  AclSyncClock, CLIENT_INFO_MAX_BYTE, CLIENT_NAME_MAX_BYTE, IDLE_FLAG_AUTH_REQUIRED,
  IDLE_FLAG_BOUND_DB, IDLE_FLAG_PASSWORD_LOGIN, IDLE_FLAG_READ_ONLY, IDLE_FLAG_TLS,
  IDLE_OVERLAY_FIXED_BYTE, IDLE_OVERLAY_TAG, IDLE_TRACKING_BCAST, IDLE_TRACKING_BROKEN,
  IDLE_TRACKING_CACHING, IDLE_TRACKING_ENABLED, IDLE_TRACKING_NOLOOP, IDLE_TRACKING_OPTIN,
  IDLE_TRACKING_OPTOUT, SNI_MAX_BYTE, ValkeySession,
};
use crate::{
  acl::AclPolicy,
  error::{Error, Result},
  idle::ValkeyIdle,
  tracking::{
    TRACKING_KEY_BYTE_MAX, TRACKING_KEY_MAX, TRACKING_PREFIX_MAX, TrackingCfg, TrackingState,
    release_idle_client, take_idle_hub,
  },
};

impl ValkeySession {
  /// Encodes the mutable session state into a compact idle overlay.
  ///
  /// The parked slot keeps only shared handles and scalars, so the complete
  /// [`ValkeySession`] is released at the idle boundary and rebuilt from this
  /// payload when the connection resumes.
  #[must_use]
  pub fn encode_idle_overlay(&self) -> Vec<u8> {
    let name_len = self
      .client_name
      .as_ref()
      .map_or(0, |name| name.as_str().len().min(CLIENT_NAME_MAX_BYTE));
    let sni_len = self
      .sni
      .as_ref()
      .map_or(0, |sni| sni.as_str().len().min(SNI_MAX_BYTE));
    let lib_name_len = self
      .lib_name
      .as_ref()
      .map_or(0, |name| name.as_str().len().min(CLIENT_INFO_MAX_BYTE));
    let lib_ver_len = self
      .lib_ver
      .as_ref()
      .map_or(0, |ver| ver.as_str().len().min(CLIENT_INFO_MAX_BYTE));
    let stamp_present = self.acl_sync.stamp.is_some();
    let watermark_len = if self.acl_sync.watermark.is_some() {
      17
    } else {
      1
    };
    let mut out = Vec::with_capacity(
      IDLE_OVERLAY_FIXED_BYTE
        + if stamp_present { 16 } else { 0 }
        + watermark_len
        + sni_len
        + name_len
        + lib_name_len
        + lib_ver_len
        + 20,
    );
    out.push(IDLE_OVERLAY_TAG);
    out.push(match self.version {
      RespVersion::Resp2 => 2,
      RespVersion::Resp3 => 3,
    });
    let mut flags = 0_u8;
    if self.auth_required {
      flags |= IDLE_FLAG_AUTH_REQUIRED;
    }
    if self.is_tls {
      flags |= IDLE_FLAG_TLS;
    }
    if self.read_only {
      flags |= IDLE_FLAG_READ_ONLY;
    }
    if self.password_login {
      flags |= IDLE_FLAG_PASSWORD_LOGIN;
    }
    if self.bound_db {
      flags |= IDLE_FLAG_BOUND_DB;
    }
    out.push(flags);
    out.push(u8::from(stamp_present));
    out.extend_from_slice(&self.db_id.get().to_le_bytes());
    out.extend_from_slice(&self.node_id.to_le_bytes());
    for ms in [
      self.effective.statement_ms,
      self.effective.transaction_ms,
      self.effective.idle_in_txn_ms,
      self.effective.lock_ms,
      self.effective.idle_session_ms,
      self.effective.lock_ttl_cap_ms,
    ] {
      out.extend_from_slice(&ms.to_le_bytes());
    }
    out.extend_from_slice(&self.token);
    if let Some((org_id, stamp)) = self.acl_sync.stamp {
      out.extend_from_slice(&org_id.get().to_le_bytes());
      out.extend_from_slice(&stamp.to_le_bytes());
    }
    out.push(u8::from(self.acl_sync.watermark.is_some()));
    if let Some((org_id, tso)) = self.acl_sync.watermark {
      out.extend_from_slice(&org_id.get().to_le_bytes());
      out.extend_from_slice(&tso.get().to_le_bytes());
    }
    out.push(sni_len as u8);
    if let Some(sni) = &self.sni {
      let raw = sni.as_str().as_bytes();
      out.extend_from_slice(&raw[..sni_len.min(raw.len())]);
    }
    out.push(name_len as u8);
    if let Some(name) = &self.client_name {
      let raw = name.as_str().as_bytes();
      out.extend_from_slice(&raw[..name_len.min(raw.len())]);
    }
    out.extend_from_slice(&self.connected_at_ms.to_le_bytes());
    out.extend_from_slice(&self.last_cmd_ms.to_le_bytes());
    out.push(lib_name_len as u8);
    if let Some(name) = &self.lib_name {
      let raw = name.as_str().as_bytes();
      out.extend_from_slice(&raw[..lib_name_len.min(raw.len())]);
    }
    out.push(lib_ver_len as u8);
    if let Some(ver) = &self.lib_ver {
      let raw = ver.as_str().as_bytes();
      out.extend_from_slice(&raw[..lib_ver_len.min(raw.len())]);
    }
    let write_cnt = u32::try_from(self.write_ts_map.len()).unwrap_or(u32::MAX);
    out.extend_from_slice(&write_cnt.to_le_bytes());
    for (&(org_id, db_id), &ts) in self.write_ts_map.iter().take(write_cnt as usize) {
      out.extend_from_slice(&org_id.get().to_le_bytes());
      out.extend_from_slice(&db_id.get().to_le_bytes());
      out.extend_from_slice(&ts.to_le_bytes());
    }
    let cfg = &self.tracking.cfg;
    if cfg.enabled {
      // The hub keeps the live key registration while this session rests.
      self.tracking.prepare_park();
    }
    let mut flags = 0_u8;
    if cfg.enabled {
      flags |= IDLE_TRACKING_ENABLED;
    }
    if cfg.bcast {
      flags |= IDLE_TRACKING_BCAST;
    }
    if cfg.optin {
      flags |= IDLE_TRACKING_OPTIN;
    }
    if cfg.optout {
      flags |= IDLE_TRACKING_OPTOUT;
    }
    if cfg.noloop {
      flags |= IDLE_TRACKING_NOLOOP;
    }
    if cfg.caching {
      flags |= IDLE_TRACKING_CACHING;
    }
    if cfg.broken_redirect {
      flags |= IDLE_TRACKING_BROKEN;
    }
    out.push(flags);
    out.extend_from_slice(&cfg.redirect.to_le_bytes());
    let prefix_cnt = u32::try_from(cfg.prefix_li.len()).unwrap_or(u32::MAX);
    out.extend_from_slice(&prefix_cnt.to_le_bytes());
    for prefix in cfg.prefix_li.iter().take(prefix_cnt as usize) {
      let len = u32::try_from(prefix.len()).unwrap_or(u32::MAX);
      out.extend_from_slice(&len.to_le_bytes());
      out.extend_from_slice(prefix);
    }
    let key_li = if cfg.enabled {
      self.tracking.export_keys()
    } else {
      Vec::new()
    };
    let key_cnt = key_li.len();
    out.extend_from_slice(&u32::try_from(key_cnt).unwrap_or(u32::MAX).to_le_bytes());
    for key in &key_li {
      let len = u32::try_from(key.len()).unwrap_or(u32::MAX);
      out.extend_from_slice(&len.to_le_bytes());
      out.extend_from_slice(key);
    }
    match self.dedicated_db_id {
      Some(db_id) => {
        out.push(1);
        out.extend_from_slice(&db_id.get().to_le_bytes());
      }
      None => out.push(0),
    }
    let grant_cnt = u32::try_from(self.grant_db_li.len()).unwrap_or(u32::MAX);
    out.extend_from_slice(&grant_cnt.to_le_bytes());
    for db_id in self.grant_db_li.iter().take(grant_cnt as usize) {
      out.extend_from_slice(&db_id.get().to_le_bytes());
    }
    out
  }

  /// Rebuilds an active session from one parked light handle and overlay.
  #[must_use]
  pub(crate) fn from_idle(
    identity: Option<SessionIdentity>,
    policy: AclPolicy,
    client_id: u64,
    driver_id: u64,
    peer: Option<SocketAddr>,
    state: IdleOverlay,
  ) -> Self {
    let mut session = Self::new(state.version, client_id, state.token, state.node_id);
    if let Some(identity) = &identity {
      session.usage.org_id = identity.org_id.get();
      session.usage.role_id = identity.role_id.get();
      session.usage.user_id = identity.user_id.map_or(0, UserId::get);
    }
    session.identity = identity;
    session.policy = policy;
    session.db_id = state.db_id;
    let mut buf = ItoaBuffer::new();
    session.db_name = LocalHipStr::from(buf.format(state.db_id.get()));
    session.client_name = state.client_name;
    session.lib_name = state.lib_name;
    session.lib_ver = state.lib_ver;
    session.connected_at_ms = state.connected_at_ms;
    session.last_cmd_ms = state.last_cmd_ms;
    session.sni = state.sni;
    session.peer = peer;
    session.driver_id = driver_id;
    session.is_tls = state.is_tls;
    session.read_only = state.read_only;
    session.auth_required = state.auth_required;
    session.password_login = state.password_login;
    session.bound_db = state.bound_db;
    session.dedicated_db_id = state.dedicated_db_id;
    session.grant_db_li = state.grant_db_li;
    session.effective = state.effective;
    session.usage.db_id = session.database_id().unwrap_or(state.db_id).get();
    session.acl_sync = state.acl_sync;
    let hub = take_idle_hub(client_id);
    session.tracking =
      TrackingState::restore(state.tracking, state.tracking_key_li, hub, client_id);
    for (org_id, db_id, ts) in state.write_ts_li {
      session.record_write_ts(org_id, db_id, ts);
    }
    session.sync_identity_db();
    session
  }
}

impl Drop for ValkeyIdle {
  fn drop(&mut self) {
    release_idle_client(self.client_id);
  }
}

/// Mutable state recovered from one idle overlay.
#[derive(Debug, Clone)]
pub(crate) struct IdleOverlay {
  /// Negotiated RESP dialect.
  pub version: RespVersion,
  /// Selected logical database.
  pub db_id: DatabaseId,
  /// Cluster node identifier stamped into usage slices.
  pub node_id: u64,
  /// Per-connection cancel secret.
  pub token: [u8; 16],
  /// Four-level effective timeouts.
  pub effective: EffectiveTimeout,
  /// Client name set through `CLIENT SETNAME`.
  pub client_name: Option<LocalHipStr<'static>>,
  /// Library name reported by `CLIENT SETINFO LIB-NAME`.
  pub lib_name: Option<LocalHipStr<'static>>,
  /// Library version reported by `CLIENT SETINFO LIB-VER`.
  pub lib_ver: Option<LocalHipStr<'static>>,
  /// Wall-clock milliseconds at which the connection was accepted.
  pub connected_at_ms: u64,
  /// Wall-clock milliseconds of the last processed command.
  pub last_cmd_ms: u64,
  /// TLS SNI host captured during the handshake.
  pub sni: Option<LocalHipStr<'static>>,
  /// Whether the deployment default user requires an explicit `AUTH`.
  pub auth_required: bool,
  /// Whether this login was password verified before parking.
  pub password_login: bool,
  bound_db: bool,
  /// Dedicated database of a default login user, if any.
  dedicated_db_id: Option<DatabaseId>,
  /// Databases explicitly granted to the authenticated user.
  grant_db_li: Vec<DatabaseId>,
  /// Whether the transport negotiated TLS.
  pub is_tls: bool,
  /// Whether the connection requested read-only replica mode.
  pub read_only: bool,
  /// Handshake dedup stamp and policy scan watermark.
  pub acl_sync: AclSyncClock,
  /// Committed write timestamps per `(org, database)` preserved across idle parking.
  pub write_ts_li: Vec<(OrgId, DatabaseId, u64)>,
  /// Tracking configuration preserved across idle parking.
  pub tracking: TrackingCfg,
  /// Tracked keys remembered before idle parking.
  pub tracking_key_li: Vec<Vec<u8>>,
}

/// Decodes one idle overlay produced by [`ValkeySession::encode_idle_overlay`].
///
/// # Errors
///
/// Returns [`Error::Protocol`] for a truncated, trailing or malformed payload.
pub(crate) fn decode_idle_overlay(payload: &[u8]) -> Result<IdleOverlay> {
  if payload.len() < IDLE_OVERLAY_FIXED_BYTE || payload[0] != IDLE_OVERLAY_TAG {
    return Err(Error::Protocol("truncated session overlay"));
  }
  let version = match payload[1] {
    2 => RespVersion::Resp2,
    3 => RespVersion::Resp3,
    _ => return Err(Error::Protocol("invalid session overlay dialect")),
  };
  let flags = payload[2];
  let stamp_present = payload[3];
  let db_id = read_u64(payload, 4)?;
  let node_id = read_u64(payload, 12)?;
  let effective = EffectiveTimeout {
    statement_ms: read_u64(payload, 20)?,
    transaction_ms: read_u64(payload, 28)?,
    idle_in_txn_ms: read_u64(payload, 36)?,
    lock_ms: read_u64(payload, 44)?,
    idle_session_ms: read_u64(payload, 52)?,
    lock_ttl_cap_ms: read_u64(payload, 60)?,
  };
  let token = payload
    .get(68..84)
    .ok_or(Error::Protocol("truncated session overlay token"))?
    .try_into()
    .map_err(|_| Error::Protocol("truncated session overlay token"))?;
  let mut pos = IDLE_OVERLAY_FIXED_BYTE;
  let stamp = if stamp_present != 0 {
    let org_id = read_u64(payload, pos)?;
    let stamp = read_u64(payload, pos + 8)?;
    pos += 16;
    Some((OrgId::new(org_id), stamp))
  } else {
    None
  };
  let watermark_present = *payload
    .get(pos)
    .ok_or(Error::Protocol("truncated session overlay watermark"))?;
  pos += 1;
  let watermark = if watermark_present != 0 {
    let org_id = read_u64(payload, pos)?;
    let tso = read_u64(payload, pos + 8)?;
    pos += 16;
    Some((OrgId::new(org_id), Tso::new(tso)))
  } else {
    None
  };
  let (sni, next) = read_text(payload, pos)?;
  pos = next;
  let (client_name, next) = read_text(payload, pos)?;
  pos = next;
  let connected_at_ms = read_u64(payload, pos)?;
  let last_cmd_ms = read_u64(payload, pos + 8)?;
  pos += 16;
  let (lib_name, next) = read_text(payload, pos)?;
  pos = next;
  let (lib_ver, next) = read_text(payload, pos)?;
  pos = next;
  let write_cnt = read_u32(payload, pos)? as usize;
  pos += 4;
  let mut write_ts_li = Vec::with_capacity(write_cnt.min(64));
  for _ in 0..write_cnt {
    let org_id = OrgId::new(read_u64(payload, pos)?);
    let db_id = DatabaseId::new(read_u64(payload, pos + 8)?);
    let ts = read_u64(payload, pos + 16)?;
    pos += 24;
    write_ts_li.push((org_id, db_id, ts));
  }
  let tracking_flags = read_u8(payload, pos)?;
  pos += 1;
  let redirect = read_u64(payload, pos)?;
  pos += 8;
  let prefix_cnt = read_u32(payload, pos)? as usize;
  pos += 4;
  if prefix_cnt > TRACKING_PREFIX_MAX {
    return Err(Error::Protocol(
      "session overlay tracking prefix bound exceeded",
    ));
  }
  let mut prefix_li = Vec::with_capacity(prefix_cnt.min(64));
  for _ in 0..prefix_cnt {
    let len = read_u32(payload, pos)? as usize;
    pos += 4;
    let end = pos
      .checked_add(len)
      .ok_or(Error::Protocol("session overlay overflow"))?;
    let raw = payload
      .get(pos..end)
      .ok_or(Error::Protocol("truncated session overlay tracking prefix"))?;
    prefix_li.push(raw.to_vec());
    pos = end;
  }
  let key_cnt = read_u32(payload, pos)? as usize;
  pos += 4;
  if key_cnt > TRACKING_KEY_MAX {
    return Err(Error::Protocol(
      "session overlay tracking key bound exceeded",
    ));
  }
  let mut tracking_key_li = Vec::with_capacity(key_cnt.min(64));
  let mut key_byte = 0_usize;
  for _ in 0..key_cnt {
    let len = read_u32(payload, pos)? as usize;
    pos += 4;
    key_byte = key_byte.checked_add(len).ok_or(Error::Protocol(
      "session overlay tracking key byte overflow",
    ))?;
    if key_byte > TRACKING_KEY_BYTE_MAX {
      return Err(Error::Protocol(
        "session overlay tracking key byte bound exceeded",
      ));
    }
    let end = pos
      .checked_add(len)
      .ok_or(Error::Protocol("session overlay overflow"))?;
    let raw = payload
      .get(pos..end)
      .ok_or(Error::Protocol("truncated session overlay tracking key"))?;
    tracking_key_li.push(raw.to_vec());
    pos = end;
  }
  let dedicated_flag = read_u8(payload, pos)?;
  pos += 1;
  let dedicated_db_id = match dedicated_flag {
    0 => None,
    1 => {
      let db_id = DatabaseId::new(read_u64(payload, pos)?);
      pos += 8;
      Some(db_id)
    }
    _ => return Err(Error::Protocol("invalid dedicated database flag")),
  };
  let grant_cnt = read_u32(payload, pos)? as usize;
  pos += 4;
  if grant_cnt > 4096 {
    return Err(Error::Protocol("session overlay grant bound exceeded"));
  }
  let mut grant_db_li = Vec::with_capacity(grant_cnt);
  for _ in 0..grant_cnt {
    grant_db_li.push(DatabaseId::new(read_u64(payload, pos)?));
    pos += 8;
  }
  grant_db_li.sort_unstable();
  grant_db_li.dedup();
  if pos != payload.len() {
    return Err(Error::Protocol("trailing session overlay bytes"));
  }
  let tracking = TrackingCfg {
    enabled: tracking_flags & IDLE_TRACKING_ENABLED != 0,
    bcast: tracking_flags & IDLE_TRACKING_BCAST != 0,
    optin: tracking_flags & IDLE_TRACKING_OPTIN != 0,
    optout: tracking_flags & IDLE_TRACKING_OPTOUT != 0,
    noloop: tracking_flags & IDLE_TRACKING_NOLOOP != 0,
    caching: tracking_flags & IDLE_TRACKING_CACHING != 0,
    prev_client: false,
    redirect: if tracking_flags & IDLE_TRACKING_ENABLED != 0 {
      redirect
    } else {
      0
    },
    prefix_li,
    broken_redirect: tracking_flags & IDLE_TRACKING_BROKEN != 0,
  };
  Ok(IdleOverlay {
    version,
    db_id: DatabaseId::new(db_id),
    node_id,
    token,
    effective,
    client_name,
    sni,
    lib_name,
    lib_ver,
    connected_at_ms,
    last_cmd_ms,
    auth_required: flags & IDLE_FLAG_AUTH_REQUIRED != 0,
    bound_db: flags & IDLE_FLAG_BOUND_DB != 0,
    dedicated_db_id,
    grant_db_li,
    password_login: flags & IDLE_FLAG_PASSWORD_LOGIN != 0,
    is_tls: flags & IDLE_FLAG_TLS != 0,
    read_only: flags & IDLE_FLAG_READ_ONLY != 0,
    acl_sync: AclSyncClock { stamp, watermark },
    write_ts_li,
    tracking,
    tracking_key_li,
  })
}

/// Reads one byte at `offset`.
fn read_u8(payload: &[u8], offset: usize) -> Result<u8> {
  payload
    .get(offset)
    .copied()
    .ok_or(Error::Protocol("truncated session overlay"))
}

/// Reads one little-endian `u32` at `offset`.
fn read_u32(payload: &[u8], offset: usize) -> Result<u32> {
  let raw: [u8; 4] = payload
    .get(offset..offset + 4)
    .ok_or(Error::Protocol("truncated session overlay"))?
    .try_into()
    .map_err(|_| Error::Protocol("truncated session overlay"))?;
  Ok(u32::from_le_bytes(raw))
}

/// Reads one little-endian `u64` at `offset`.
fn read_u64(payload: &[u8], offset: usize) -> Result<u64> {
  let raw: [u8; 8] = payload
    .get(offset..offset + 8)
    .ok_or(Error::Protocol("truncated session overlay"))?
    .try_into()
    .map_err(|_| Error::Protocol("truncated session overlay"))?;
  Ok(u64::from_le_bytes(raw))
}

/// Reads one length-prefixed text field and returns the next offset.
fn read_text(payload: &[u8], offset: usize) -> Result<(Option<LocalHipStr<'static>>, usize)> {
  let len = usize::from(
    *payload
      .get(offset)
      .ok_or(Error::Protocol("truncated session overlay text"))?,
  );
  let start = offset + 1;
  let end = start
    .checked_add(len)
    .ok_or(Error::Protocol("session overlay overflow"))?;
  let raw = payload
    .get(start..end)
    .ok_or(Error::Protocol("truncated session overlay text"))?;
  let text = if len == 0 {
    None
  } else {
    Some(LocalHipStr::from(String::from_utf8_lossy(raw).into_owned()))
  };
  Ok((text, end))
}
