use anydb_base::crypto::sha256;

use super::ManagementIdentity;
use crate::command_store::{cursor_decode, cursor_text};

pub(super) fn binding_bytes(identity: &ManagementIdentity, query: &str, after: &[u8]) -> [u8; 16] {
  let mut raw = Vec::with_capacity(64 + after.len());
  raw.extend_from_slice(b"anydb-management-cursor-v1\0");
  raw.extend_from_slice(&identity.org_id.get().to_be_bytes());
  raw.extend_from_slice(&identity.role_id.get().to_be_bytes());
  raw.extend_from_slice(&identity.version.to_be_bytes());
  raw.push(u8::from(identity.platform));
  raw.extend_from_slice(&(query.len() as u64).to_be_bytes());
  raw.extend_from_slice(query.as_bytes());
  raw.extend_from_slice(after);
  let digest = sha256(&raw);
  let mut out = [0_u8; 16];
  out.copy_from_slice(&digest[..16]);
  out
}

pub(super) fn encode_cursor(identity: &ManagementIdentity, query: &str, after: &[u8]) -> Vec<u8> {
  let digest = binding_bytes(identity, query, after);
  cursor_text(&[&digest, after])
}

pub(super) fn decode_cursor(
  raw: &[u8],
  identity: &ManagementIdentity,
  query: &str,
) -> Option<Vec<u8>> {
  if raw == b"0" {
    return Some(Vec::new());
  }
  let parts = cursor_decode(raw)?;
  let [digest, after] = parts.as_slice() else {
    return None;
  };
  let want = binding_bytes(identity, query, after);
  if digest.as_slice() != want.as_slice() {
    return None;
  }
  Some(after.clone())
}
