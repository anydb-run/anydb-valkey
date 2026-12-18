//! Zero-copy headers and bounds-checked codecs for Valkey HA metadata keys and payloads.

use core::mem::size_of;

use anydb_base::{AuthCredential, OrgId, RoleId, WireReader, WireWriter};
use anydb_valkey_store::{
  SHA1_LEN, SYS_VALKEY_FUNC_END, SYS_VALKEY_SCRIPT_END, func_key, func_prefix, script_key,
};
use hipstr::LocalHipStr;
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, byteorder::big_endian::U64,
};

use crate::{
  acl::AclPolicy,
  auth::{AclRoleRecord, AclUserRecord},
  error::{Error, Result},
};

/// Number of high bits carrying the owning node in every wire `CLIENT ID`.
///
/// The full 32-bit random `cluster_node_id` is preserved, so a cross-node
/// `CLIENT KILL` never aliases a peer that differs only in its high bits.
pub const CLIENT_NODE_BIT: u32 = 32;
/// Number of middle bits carrying the owning worker core.
pub const CLIENT_CORE_BIT: u32 = 8;
/// Shift of the node field inside one wire `CLIENT ID`.
pub const CLIENT_NODE_SHIFT: u32 = 63 - CLIENT_NODE_BIT;
/// Shift of the core field inside one wire `CLIENT ID`.
pub const CLIENT_CORE_SHIFT: u32 = CLIENT_NODE_SHIFT - CLIENT_CORE_BIT;
/// Mask of the per-core sequence inside one wire `CLIENT ID`.
pub const CLIENT_SEQ_MASK: u64 = (1_u64 << CLIENT_CORE_SHIFT) - 1;
/// Mask of the node field inside one wire `CLIENT ID`.
pub const CLIENT_NODE_MASK: u64 = ((1_u64 << CLIENT_NODE_BIT) - 1) << CLIENT_NODE_SHIFT;
/// Mask of the core field inside one wire `CLIENT ID`.
pub const CLIENT_CORE_MASK: u64 = ((1_u64 << CLIENT_CORE_BIT) - 1) << CLIENT_CORE_SHIFT;
/// Org plus client tail appended to a catalog cancel-signal prefix.
pub const CANCEL_TAIL_LEN: usize = 16;

const ACL_ENC_VERSION: u8 = 2;
const FLAG_ENABLED: u8 = 1 << 0;
const FLAG_PASS_RESET: u8 = 1 << 1;
const FLAG_NOPASS: u8 = 1 << 2;
/// The user owns a runtime-only `SYS_ORG_ROLE` row.
const FLAG_RUNTIME_ROLE: u8 = 1 << 3;
const FLAG_KNOWN_MASK: u8 = FLAG_ENABLED | FLAG_PASS_RESET | FLAG_NOPASS | FLAG_RUNTIME_ROLE;

const CRED_NONE: u8 = 0;
const CRED_AUTH_NONE: u8 = 1;
const CRED_SHA256: u8 = 2;
const CRED_LIST: u8 = 3;
const SHA256_LEN: usize = 32;
const ACL_ROLE_HEAD_LEN: usize = 2;

/// Fixed big-endian metadata epoch value.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct EpochVal {
  epoch: U64,
}

/// Fixed binary header of an encoded runtime ACL user payload.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct AclUserHead {
  version: u8,
  flag_bits: u8,
  cred_tag: u8,
}

const EPOCH_VAL_LEN: usize = size_of::<EpochVal>();
const ACL_USER_HEAD_LEN: usize = size_of::<AclUserHead>();

const _: () = assert!(EPOCH_VAL_LEN == 8);
const _: () = assert!(ACL_USER_HEAD_LEN == 3);

/// Half-open CDC range covering every org database map row.
#[must_use]
pub fn db_map_cdc_range() -> (Vec<u8>, Vec<u8>) {
  (
    anydb_valkey_store::SYS_VALKEY_DB_MAP.to_vec(),
    anydb_valkey_store::SYS_VALKEY_DB_MAP_END.to_vec(),
  )
}

/// Builds the half-open scan bounds of one org sparse database map.
#[must_use]
pub fn db_map_range(org_id: OrgId) -> (Vec<u8>, Vec<u8>) {
  anydb_valkey_store::db_map_org_range(org_id)
}

/// Logical database identifier carried by one sparse database map key.
///
/// # Errors
///
/// Returns [`Error::Protocol`] when the key is not exactly one fixed row.
pub fn db_map_logical_id(key: &[u8]) -> Result<u64> {
  anydb_valkey_store::parse_db_map_key(key)
    .map(|(_, db_id)| db_id)
    .ok_or(Error::Protocol("corrupt valkey db map key"))
}

/// Builds the epoch row of one org Lua function registry.
#[must_use]
pub fn func_epoch_key(org_id: OrgId) -> Vec<u8> {
  func_key(org_id, b"")
}

/// Builds one org Lua function library key.
#[must_use]
pub fn func_entry_key(org_id: OrgId, lib_name: &[u8]) -> Vec<u8> {
  func_key(org_id, lib_name)
}

/// Builds the half-open scan bounds of one org function registry.
#[must_use]
pub fn func_range(org_id: OrgId) -> (Vec<u8>, Vec<u8>) {
  let start = func_prefix(org_id);
  let end = match org_id.get().checked_add(1) {
    Some(next_tid) => func_prefix(OrgId::new(next_tid)),
    None => SYS_VALKEY_FUNC_END.to_vec(),
  };
  (start, end)
}

/// Decoded `(org, is_shard, channel)` parts of one pub/sub registry key.
pub type PubSubKeyView = (OrgId, bool, Vec<u8>);

/// Validates and strips the org header from one function library key.
///
/// # Errors
///
/// Returns [`Error::Protocol`] for a foreign key or the reserved epoch row.
pub fn func_entry_name(org_id: OrgId, key: &[u8]) -> Result<&[u8]> {
  let prefix = func_prefix(org_id);
  let name = key
    .strip_prefix(prefix.as_slice())
    .ok_or(Error::Protocol("foreign valkey function key"))?;
  if name.is_empty() {
    return Err(Error::Protocol("reserved valkey function epoch key"));
  }
  Ok(name)
}

/// Builds the epoch row of one org script cache.
///
/// The key is exactly `SYS_VALKEY_SCRIPT || org_id` (eight bytes after the
/// prefix), so it is structurally distinct from the 36-byte
/// `(org, sha1, epoch)` entry rows. The flush range still covers both, but
/// [`crate::meta_kv`] skips this row when deleting the prefix.
#[must_use]
pub fn script_epoch_key(org_id: OrgId) -> Vec<u8> {
  let mut out = Vec::with_capacity(anydb_valkey_store::SYS_VALKEY_SCRIPT.len() + 8);
  out.extend_from_slice(anydb_valkey_store::SYS_VALKEY_SCRIPT);
  out.extend_from_slice(&org_id.get().to_be_bytes());
  out
}

/// Builds one script cache row under the current flush epoch.
#[must_use]
pub fn script_entry_key(org_id: OrgId, sha1: &[u8; SHA1_LEN], epoch: u64) -> Vec<u8> {
  script_key(org_id, sha1, epoch)
}

/// Builds the half-open scan bounds of one org script cache.
#[must_use]
pub fn script_range(org_id: OrgId) -> (Vec<u8>, Vec<u8>) {
  let start = script_epoch_key(org_id);
  let end = match org_id.get().checked_add(1) {
    Some(next_tid) => script_epoch_key(OrgId::new(next_tid)),
    None => SYS_VALKEY_SCRIPT_END.to_vec(),
  };
  (start, end)
}

/// Decodes the `(org, is_shard, channel)` head of one pub/sub row key.
///
/// # Errors
///
/// Returns [`Error::Protocol`] for a truncated or foreign registry row.
pub fn pubsub_row_parts(key: &[u8]) -> Result<PubSubKeyView> {
  anydb_valkey_store::parse_pubsub_key(key)
    .map(|(org_id, is_shard, channel, _)| (org_id, is_shard, channel.to_vec()))
    .ok_or(Error::Protocol("corrupt valkey pubsub key"))
}

/// Fixed origin head of one published message value.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct PubSubValueHead {
  origin_node: U64,
  origin_core: U64,
}

const PUBSUB_VALUE_HEAD_LEN: usize = size_of::<PubSubValueHead>();
const _: () = assert!(PUBSUB_VALUE_HEAD_LEN == 16);

/// Fixed `(org, client)` tail of one catalog cancel-signal row key.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct CancelSignalTail {
  org_id: U64,
  client_id: U64,
}

const CANCEL_SIGNAL_TAIL_LEN: usize = size_of::<CancelSignalTail>();
const _: () = assert!(CANCEL_SIGNAL_TAIL_LEN == CANCEL_TAIL_LEN);

/// Encodes the origin node, origin core and payload of one published message.
#[must_use]
pub fn encode_pubsub_value(origin_node_id: u64, origin_core_id: u64, payload: &[u8]) -> Vec<u8> {
  let head = PubSubValueHead {
    origin_node: U64::new(origin_node_id),
    origin_core: U64::new(origin_core_id),
  };
  let mut out = Vec::with_capacity(PUBSUB_VALUE_HEAD_LEN + payload.len());
  out.extend_from_slice(head.as_bytes());
  out.extend_from_slice(payload);
  out
}

/// Decoded `(origin node, origin core, payload)` of one published message.
pub type PubSubValueView<'a> = (u64, u64, &'a [u8]);

/// Decodes one published message value.
///
/// # Errors
///
/// Returns [`Error::Protocol`] when the fixed origin head is truncated.
pub fn decode_pubsub_value(raw: &[u8]) -> Result<PubSubValueView<'_>> {
  let (head, payload) = PubSubValueHead::ref_from_prefix(raw)
    .map_err(|_| Error::Protocol("truncated valkey pubsub value"))?;
  Ok((head.origin_node.get(), head.origin_core.get(), payload))
}

/// Builds the key of one cross-node client cancel signal addressed to a node.
///
/// The catalog table prefix already binds the target node, and the fixed tail
/// binds the target org and wire client identifier, so a consumer never acts
/// on a foreign org's session.
#[must_use]
pub fn cancel_signal_row_key(target_node_id: u64, org_id: OrgId, client_id: u64) -> Vec<u8> {
  let tail = CancelSignalTail {
    org_id: U64::new(org_id.get()),
    client_id: U64::new(client_id),
  };
  let mut out = anydb_catalog::cancel_signal_prefix(target_node_id);
  out.extend_from_slice(tail.as_bytes());
  out
}

/// Node scope shared by every broadcast cancel signal.
///
/// A real node identifier is a 32-bit value, so the all-ones scope can never
/// collide with a node-addressed row. Every core scans this scope in addition
/// to its own, which turns one row into a cluster-wide broadcast.
pub const BROADCAST_NODE_ID: u64 = u64::MAX;

/// Builds the key of one broadcast `CLIENT KILL USER` signal.
///
/// The tail carries the org, the client to spare (`0` for none) and the raw
/// user bytes, so a consumer matches sessions by org and user without
/// resolving an org name.
#[must_use]
pub fn user_kill_signal_row_key(org_id: OrgId, skip_client_id: u64, user: &[u8]) -> Vec<u8> {
  let mut out = anydb_catalog::cancel_signal_prefix(BROADCAST_NODE_ID);
  out.extend_from_slice(&org_id.get().to_be_bytes());
  out.extend_from_slice(&skip_client_id.to_be_bytes());
  out.extend_from_slice(user);
  out
}

/// Decoded tail of one broadcast user-kill row.
pub type UserKillTail<'a> = (OrgId, u64, &'a [u8]);

/// Decodes the `(org, skip client, user)` tail of one user-kill row.
///
/// # Errors
///
/// Returns [`Error::Protocol`] when the key is outside the broadcast scope or
/// carries no user bytes.
pub fn decode_user_kill_signal_tail(key: &[u8]) -> Result<UserKillTail<'_>> {
  let prefix = anydb_catalog::cancel_signal_prefix(BROADCAST_NODE_ID);
  let tail = key
    .strip_prefix(prefix.as_slice())
    .ok_or(Error::Protocol("foreign valkey user kill signal"))?;
  let (head, user) = tail
    .split_at_checked(16)
    .ok_or(Error::Protocol("truncated valkey user kill signal"))?;
  if user.is_empty() {
    return Err(Error::Protocol("empty valkey user kill signal"));
  }
  Ok((
    OrgId::new(u64::from_be_bytes(
      head
        .get(..8)
        .and_then(|raw| raw.try_into().ok())
        .ok_or(Error::Protocol("corrupt valkey user kill signal"))?,
    )),
    u64::from_be_bytes(
      head
        .get(8..)
        .and_then(|raw| raw.try_into().ok())
        .ok_or(Error::Protocol("corrupt valkey user kill signal"))?,
    ),
    user,
  ))
}

/// Decodes the `(org, client)` tail of one cancel-signal row key.
///
/// # Errors
///
/// Returns [`Error::Protocol`] when the key does not belong to the local node
/// prefix or its fixed tail is truncated.
pub fn decode_cancel_signal_tail(local_node_id: u64, key: &[u8]) -> Result<(OrgId, u64)> {
  let prefix = anydb_catalog::cancel_signal_prefix(local_node_id);
  let tail = key
    .strip_prefix(prefix.as_slice())
    .ok_or(Error::Protocol("foreign valkey cancel signal"))?;
  let tail = CancelSignalTail::ref_from_bytes(tail)
    .map_err(|_| Error::Protocol("corrupt valkey cancel signal"))?;
  Ok((OrgId::new(tail.org_id.get()), tail.client_id.get()))
}

/// Node identifier encoded in the high bits of one wire `CLIENT ID`.
#[inline]
#[must_use]
pub const fn client_node_id(client_id: u64) -> u64 {
  (client_id & CLIENT_NODE_MASK) >> CLIENT_NODE_SHIFT
}

/// Worker core encoded in the middle bits of one wire `CLIENT ID`.
#[inline]
#[must_use]
pub const fn client_core_id(client_id: u64) -> u32 {
  ((client_id & CLIENT_CORE_MASK) >> CLIENT_CORE_SHIFT) as u32
}

/// Builds one 63-bit wire `CLIENT ID` from its node, core and sequence fields.
///
/// The layout is 32 node bits, 8 core bits and 23 sequence bits. Bit 63 stays
/// clear, so the value always survives a signed wire conversion without
/// clamping; a single core can issue more than eight million identifiers
/// before its sequence wraps, and the full random node id is never truncated.
#[inline]
#[must_use]
pub const fn make_client_id(node_id: u64, core_id: u32, seq: u64) -> u64 {
  let node_part = (node_id << CLIENT_NODE_SHIFT) & CLIENT_NODE_MASK;
  let core_part = ((core_id as u64) << CLIENT_CORE_SHIFT) & CLIENT_CORE_MASK;
  let client_id = node_part | core_part | (seq & CLIENT_SEQ_MASK);
  if client_id == 0 { 1 } else { client_id }
}

/// Extracts the logical user key appended to one physical metadata key.
///
/// The exported physical key parser decodes the fixed `v{tid}{did}M{hash8}`
/// head, so this never repeats its byte offsets.
#[must_use]
pub fn cdc_logical_key(key: &[u8]) -> Option<&[u8]> {
  anydb_valkey_store::parse_meta_key(key).map(|view| view.key)
}

/// Extracts the `(org, physical database)` scope of one physical user key.
#[must_use]
pub fn user_key_scope(key: &[u8]) -> Option<(OrgId, anydb_valkey_store::PhysDb)> {
  anydb_valkey_store::parse_user_key_scope(key)
}

/// Encodes a metadata epoch counter in canonical big-endian layout.
#[must_use]
pub fn encode_epoch(epoch: u64) -> [u8; EPOCH_VAL_LEN] {
  let val = EpochVal {
    epoch: U64::new(epoch),
  };
  let mut out = [0_u8; EPOCH_VAL_LEN];
  out.copy_from_slice(val.as_bytes());
  out
}

/// Decodes a persisted metadata epoch (`0` only when the key is absent).
///
/// # Errors
///
/// Returns [`Error::Protocol`] when an existing value has a length other than 8 bytes.
pub fn decode_epoch(raw: Option<&[u8]>) -> Result<u64> {
  let Some(slice) = raw else {
    return Ok(0);
  };
  let val = EpochVal::ref_from_bytes(slice)
    .map_err(|_| Error::Protocol("corrupt valkey metadata epoch"))?;
  Ok(val.epoch.get())
}

/// Encodes one [`AclUserRecord`] into a compact bounds-checked binary payload.
///
/// # Errors
///
/// Returns [`Error::Protocol`] when the credential variant is unsupported or a
/// length overflows `u32`.
pub fn encode_acl_user(_org_id: OrgId, record: &AclUserRecord) -> Result<Vec<u8>> {
  for verifier in &record.verifier_li {
    if matches!(verifier, AuthCredential::ScramSha256(_)) {
      return Err(Error::Protocol("unsupported valkey ACL credential"));
    }
  }
  let mut flag_bits = 0_u8;
  if record.enabled {
    flag_bits |= FLAG_ENABLED;
  }
  if record.pass_reset {
    flag_bits |= FLAG_PASS_RESET;
  }
  if record.nopass {
    flag_bits |= FLAG_NOPASS;
  }
  if record.is_runtime_role {
    flag_bits |= FLAG_RUNTIME_ROLE;
  }
  let cred_tag = if record.verifier_li.is_empty() {
    CRED_NONE
  } else {
    CRED_LIST
  };
  let head = AclUserHead {
    version: ACL_ENC_VERSION,
    flag_bits,
    cred_tag,
  };
  let mut writer = WireWriter::with_capacity(128);
  writer.buf.extend_from_slice(head.as_bytes());
  if cred_tag == CRED_LIST {
    writer.u32(
      u32::try_from(record.verifier_li.len())
        .map_err(|_| Error::Protocol("valkey ACL verifier count overflow"))?,
    );
    for verifier in &record.verifier_li {
      match verifier {
        AuthCredential::None => writer.u8(CRED_AUTH_NONE),
        AuthCredential::ValkeySha256(digest) => {
          writer.u8(CRED_SHA256);
          writer.buf.extend_from_slice(digest);
        }
        _ => return Err(Error::Protocol("unsupported valkey ACL credential")),
      }
    }
  }
  writer.u64(record.role_id.get());
  writer.u32(
    u32::try_from(record.role_name_li.len())
      .map_err(|_| Error::Protocol("valkey ACL role count overflow"))?,
  );
  for role in &record.role_name_li {
    writer.text(role.as_str())?;
  }
  let clause_li = policy_clause_text_li(&record.policy);
  writer.u32(
    u32::try_from(clause_li.len())
      .map_err(|_| Error::Protocol("valkey ACL clause count overflow"))?,
  );
  for clause in &clause_li {
    writer.text(clause)?;
  }
  Ok(writer.buf)
}

/// Decodes one [`AclUserRecord`] stored under `SYS_ORG_ACL_DOC`.
///
/// # Errors
///
/// Returns [`Error::Protocol`] on truncated buffers, unknown versions or tags,
/// invalid clauses, or trailing unparsed bytes.
pub fn decode_acl_user(
  _org_id: OrgId,
  org_name: &str,
  name: &str,
  raw: &[u8],
) -> Result<AclUserRecord> {
  let (head, rest) = AclUserHead::ref_from_prefix(raw)
    .map_err(|_| Error::Protocol("corrupt valkey ACL user header"))?;
  if head.version != ACL_ENC_VERSION || (head.flag_bits & !FLAG_KNOWN_MASK) != 0 {
    return Err(Error::Protocol("unsupported valkey ACL user header"));
  }
  let mut reader = WireReader::new(rest);
  let verifier_li = decode_verifier_li(&mut reader, head.cred_tag)?;
  let role_id = RoleId::new(
    reader
      .u64()
      .map_err(|_| Error::Protocol("corrupt valkey ACL role id"))?,
  );
  let role_name_li = read_text_li(&mut reader, "valkey ACL role count")?
    .into_iter()
    .map(LocalHipStr::from)
    .collect();
  let clause_li = read_text_li(&mut reader, "valkey ACL clause count")?;
  if !reader.is_empty() {
    return Err(Error::Protocol("trailing bytes in valkey ACL record"));
  }
  // A user document always starts restrictive: a missing seed such as `-@all`
  // must narrow the policy, never silently widen it to every command.
  let mut policy = AclPolicy::restrictive();
  for clause in clause_li {
    policy.apply_clause_text(clause.as_bytes())?;
  }
  Ok(AclUserRecord {
    org_name: LocalHipStr::from(org_name.to_owned()),
    name: LocalHipStr::from(name.to_owned()),
    enabled: (head.flag_bits & FLAG_ENABLED) != 0,
    nopass: (head.flag_bits & FLAG_NOPASS) != 0,
    pass_reset: (head.flag_bits & FLAG_PASS_RESET) != 0,
    verifier_li,
    is_runtime_role: (head.flag_bits & FLAG_RUNTIME_ROLE) != 0,
    role_id,
    role_name_li,
    policy,
  })
}

/// Encodes one RBAC role document payload.
///
/// # Errors
///
/// Returns [`Error::Protocol`] when a clause length overflows `u32`.
pub(crate) fn encode_acl_role(record: &AclRoleRecord) -> Result<Vec<u8>> {
  let mut writer = WireWriter::with_capacity(128);
  writer.u8(ACL_ENC_VERSION);
  writer.u8(0);
  let clause_li = policy_clause_text_li(&record.policy);
  writer.u32(
    u32::try_from(clause_li.len())
      .map_err(|_| Error::Protocol("valkey ACL clause count overflow"))?,
  );
  for clause in &clause_li {
    writer.text(clause)?;
  }
  Ok(writer.buf)
}

/// Decodes one RBAC role document payload.
///
/// # Errors
///
/// Returns [`Error::Protocol`] on a truncated or unrecognized payload.
pub(crate) fn decode_acl_role(org_name: &str, name: &str, raw: &[u8]) -> Result<AclRoleRecord> {
  let (head, rest) = raw
    .split_at_checked(ACL_ROLE_HEAD_LEN)
    .ok_or(Error::Protocol("corrupt valkey ACL role header"))?;
  if head.first() != Some(&ACL_ENC_VERSION) {
    return Err(Error::Protocol("unsupported valkey ACL role header"));
  }
  let mut reader = WireReader::new(rest);
  let clause_li = read_text_li(&mut reader, "valkey ACL role clause count")?;
  if !reader.is_empty() {
    return Err(Error::Protocol("trailing bytes in valkey ACL role"));
  }
  let mut policy = AclPolicy::restrictive();
  for clause in clause_li {
    policy.apply_clause_text(clause.as_bytes())?;
  }
  Ok(AclRoleRecord {
    org_name: LocalHipStr::from(org_name.to_owned()),
    name: LocalHipStr::from(name.to_owned()),
    policy,
  })
}

/// Encoded ACL clauses that recreate one policy, root selector first.
fn policy_clause_text_li(policy: &AclPolicy) -> Vec<String> {
  let mut clause_li = vec![policy.root().render()];
  for extra in policy.extra_selector_text_li() {
    clause_li.push(format!("({extra})"));
  }
  clause_li.extend(policy.host_clause_li());
  clause_li
}

/// Decodes one verifier list from its header tag.
fn decode_verifier_li(reader: &mut WireReader<'_>, cred_tag: u8) -> Result<Vec<AuthCredential>> {
  match cred_tag {
    CRED_NONE => Ok(Vec::new()),
    CRED_AUTH_NONE => Ok(vec![AuthCredential::None]),
    CRED_SHA256 => Ok(vec![AuthCredential::ValkeySha256(read_digest(reader)?)]),
    CRED_LIST => {
      let cnt = usize::try_from(
        reader
          .u32()
          .map_err(|_| Error::Protocol("corrupt valkey ACL verifier count"))?,
      )
      .map_err(|_| Error::Protocol("valkey ACL verifier count overflow"))?;
      if cnt > reader.remaining() {
        return Err(Error::Protocol("corrupt valkey ACL verifier count"));
      }
      let mut verifier_li = Vec::with_capacity(cnt);
      for _ in 0..cnt {
        let tag = reader
          .u8()
          .map_err(|_| Error::Protocol("truncated valkey ACL verifier tag"))?;
        verifier_li.push(match tag {
          CRED_AUTH_NONE => AuthCredential::None,
          CRED_SHA256 => AuthCredential::ValkeySha256(read_digest(reader)?),
          _ => return Err(Error::Protocol("unknown valkey ACL credential tag")),
        });
      }
      Ok(verifier_li)
    }
    _ => Err(Error::Protocol("unknown valkey ACL credential tag")),
  }
}

/// Reads one 32-byte SHA-256 digest.
fn read_digest(reader: &mut WireReader<'_>) -> Result<[u8; SHA256_LEN]> {
  let raw = reader
    .take(SHA256_LEN)
    .map_err(|_| Error::Protocol("truncated valkey ACL sha256 digest"))?;
  let mut digest = [0_u8; SHA256_LEN];
  digest.copy_from_slice(raw);
  Ok(digest)
}

/// Reads one length-prefixed UTF-8 string list.
fn read_text_li(reader: &mut WireReader<'_>, label: &'static str) -> Result<Vec<String>> {
  let cnt = usize::try_from(reader.u32().map_err(|_| Error::Protocol(label))?)
    .map_err(|_| Error::Protocol(label))?;
  if cnt > reader.remaining() {
    return Err(Error::Protocol(label));
  }
  let mut text_li = Vec::with_capacity(cnt);
  for _ in 0..cnt {
    let text = reader.str_ref().map_err(|_| Error::Protocol(label))?;
    text_li.push(text.to_owned());
  }
  Ok(text_li)
}
