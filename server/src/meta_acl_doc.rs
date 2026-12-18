//! Runtime ACL document encoding, decoding and transaction helpers.

use anydb_base::{EngineKind, OrgId, Tso};
use anydb_kv::{KvClient, TiKvTxn, TxnCfg, TxnMode};
use anydb_org::{AclDoc, AclDocKind, Error as AnydbOrgError};

use crate::{
  auth::{AclRoleRecord, AclUserRecord},
  error::{Error, Result},
  meta_codec::{decode_acl_role, decode_acl_user, encode_acl_role, encode_acl_user},
};

/// Rolls back the pessimistic locks of a failed ACL transaction.
///
/// The rollback is awaited instead of relying on `Drop`, because a dropped
/// transaction only schedules its rollback on the background group. A caller
/// that retries immediately (or the next command on the same org) must not
/// wait for a guard lock that this transaction still holds.
pub(super) async fn finish_acl_txn<B: KvClient + Clone + 'static, T>(
  txn: &mut TiKvTxn<B>,
  result: Result<T>,
) -> Result<T> {
  if result.is_err() {
    let _ = txn.rollback_in_place().await;
  }
  result
}

/// Decodes the existing user row read under the org guard.
pub(super) fn decode_existing_user(
  org_id: OrgId,
  org_name: &str,
  user_name: &str,
  raw: Option<&[u8]>,
) -> Result<Option<AclUserRecord>> {
  let Some(raw) = raw else {
    return Ok(None);
  };
  let doc = AclDoc::decode(raw).map_err(|_| Error::Protocol("corrupt valkey ACL document"))?;
  decode_acl_user(org_id, org_name, user_name, &doc.rule_raw).map(Some)
}

/// Decodes the existing role row read under the org guard.
pub(super) fn decode_existing_role(
  org_name: &str,
  role_name: &str,
  raw: Option<&[u8]>,
) -> Result<Option<AclRoleRecord>> {
  let Some(raw) = raw else {
    return Ok(None);
  };
  let doc = AclDoc::decode(raw).map_err(|_| Error::Protocol("corrupt valkey ACL document"))?;
  decode_acl_role(org_name, role_name, &doc.rule_raw).map(Some)
}

/// Reserved org-level serialization row of every ACL mutation.
///
/// The prefix is outside the ACL document range, so the ACL scan never tries to
/// decode it, while every peer using the same bytes serializes its writes.
pub(super) fn acl_guard_key(org_id: OrgId) -> Vec<u8> {
  const GUARD_PREFIX: &[u8] = b"\x00anydb_valkey_acl_guard\x00";
  let mut key = Vec::with_capacity(GUARD_PREFIX.len() + 8);
  key.extend_from_slice(GUARD_PREFIX);
  key.extend_from_slice(&org_id.get().to_be_bytes());
  key
}

/// Pessimistic transaction configuration used by ACL read-check-write CAS.
pub(super) fn acl_txn_cfg() -> TxnCfg {
  TxnCfg {
    mode: TxnMode::Pessimistic,
    ..TxnCfg::optimistic()
  }
}

/// Encodes one runtime ACL user as its `<prefix>_sys` document row.
pub(super) fn acl_doc_from_record(org_id: OrgId, record: &AclUserRecord) -> Result<Vec<u8>> {
  AclDoc {
    org_id,
    engine: EngineKind::Valkey,
    kind: AclDocKind::User,
    name: record.name.clone(),
    verifier_li: record.verifier_li.clone(),
    selector_li: Vec::new(),
    rbac_role_li: record.role_name_li.clone(),
    rule_raw: encode_acl_user(org_id, record)?,
    commit_ts: Tso::ZERO,
  }
  .encode()
  .map_err(org_error)
}

/// Encodes one runtime RBAC role as its `<prefix>_sys` document row.
pub(super) fn acl_doc_from_role(org_id: OrgId, record: &AclRoleRecord) -> Result<Vec<u8>> {
  AclDoc {
    org_id,
    engine: EngineKind::Valkey,
    kind: AclDocKind::Role,
    name: record.name.clone(),
    verifier_li: Vec::new(),
    selector_li: Vec::new(),
    rbac_role_li: Vec::new(),
    rule_raw: encode_acl_role(record)?,
    commit_ts: Tso::ZERO,
  }
  .encode()
  .map_err(org_error)
}

/// Maps one org control-plane failure onto the server error.
fn org_error(err: anydb_org::Error) -> Error {
  match err {
    AnydbOrgError::Base(base) => Error::Base(base),
    _ => Error::Protocol("valkey ACL metadata operation failed"),
  }
}
