//! Directory command request parsing and reply encoding.

use std::{result::Result as StdResult, str::from_utf8};

use anydb_admin_proto::{parse_nonzero_u64, parse_u64};
use anydb_base::{EngineKind, OrgId};
use anydb_org::{DbReceipt, DbRequest, Error as OrgError};
use anydb_valkey_proto::{
  RespVersion, put_array_len, put_bulk, put_err_code, put_err_msg, put_null,
};
use hio_buf::LocalBufMut;
use itoa::Buffer;

use crate::error::Result;

pub(super) fn parse_engine(raw: &[u8]) -> Option<EngineKind> {
  let text = from_utf8(raw).ok()?;
  EngineKind::ALL
    .iter()
    .copied()
    .find(|engine| engine.as_str().eq_ignore_ascii_case(text))
}

pub(super) fn put_org_error(out: &mut LocalBufMut) -> Result<()> {
  put_err_msg(out, b"invalid organization arguments")?;
  Ok(())
}

pub(super) fn put_org_id_error(out: &mut LocalBufMut) -> Result<()> {
  put_err_msg(out, b"expected positive source and binding IDs")?;
  Ok(())
}

pub(super) fn org_pair(source: &[u8], binding: &[u8]) -> Option<(u64, u64)> {
  parse_nonzero_u64(source).zip(parse_nonzero_u64(binding))
}

pub(super) fn put_org_reply(
  out: &mut LocalBufMut,
  version: RespVersion,
  result: StdResult<Option<OrgId>, OrgError>,
) -> Result<()> {
  match result {
    Ok(Some(id)) => put_bulk(out, Some(Buffer::new().format(id.get()).as_bytes()))?,
    Ok(None) => put_null(out, version)?,
    Err(err) => put_directory_error(out, err)?,
  }
  Ok(())
}

pub(super) fn put_directory_error(out: &mut LocalBufMut, err: OrgError) -> Result<()> {
  match err {
    OrgError::Retired => put_err_code(out, b"RETIRED", b"database or login retired")?,
    OrgError::UnknownOrg => put_err_code(out, b"NOORG", b"unknown organization binding")?,
    OrgError::OrgSuspended => put_err_code(out, b"NOPERM", b"organization is suspended")?,
    OrgError::LastAdmin => put_err_code(
      out,
      b"NOPERM",
      b"cannot disable the last effective administrator",
    )?,
    OrgError::EngineDisabled { .. } => put_err_code(out, b"NOPERM", b"engine disabled")?,
    OrgError::InvalidReservation => put_err_msg(out, b"invalid database parameters")?,
    OrgError::RequestConflict => {
      put_err_code(out, b"REQUESTCONFLICT", b"request parameters changed")?
    }
    OrgError::DatabaseExists => put_err_code(out, b"NAMEINUSE", b"database name already reserved")?,
    OrgError::UserNotFound { .. } => put_err_code(out, b"NOUSER", b"unknown user")?,
    OrgError::UserExists { .. } => put_err_code(out, b"USEREXISTS", b"user name already taken")?,
    OrgError::BindConflict { .. } => {
      put_err_code(out, b"BINDING", b"login is bound to another user")?
    }
    OrgError::UserOwnsResource { .. } => put_err_code(out, b"OWNED", b"user still owns resources")?,
    OrgError::DatabaseNotFound { .. } => put_err_code(out, b"NODB", b"unknown database")?,
    OrgError::RoleNotFound { .. } => put_err_code(out, b"NOROLE", b"unknown login role")?,
    OrgError::RoleNotAuthorized => put_err_code(out, b"NOPERM", b"login role not authorized")?,
    OrgError::InvalidUser { .. } | OrgError::InvalidRole { .. } => {
      put_err_msg(out, b"invalid user parameters")?
    }
    err if err.is_retryable() => put_err_code(out, b"TRYAGAIN", b"retry with the same request")?,
    _ => put_err_msg(out, b"database directory unavailable")?,
  }
  Ok(())
}

pub(super) fn request(
  source: &[u8],
  binding: &[u8],
  namespace: &[u8],
  ticket: &[u8],
) -> Option<DbRequest> {
  let source = parse_nonzero_u64(source)?;
  let binding = parse_nonzero_u64(binding)?;
  let (namespace, ticket) = request_pair(namespace, ticket)?;
  request_parts(source, binding, namespace, ticket)
}

pub(super) fn request_pair(namespace: &[u8], ticket: &[u8]) -> Option<(u64, u64)> {
  let namespace = parse_u64(namespace)?;
  let ticket = parse_nonzero_u64(ticket)?;
  Some((namespace, ticket))
}

pub(super) fn request_parts(
  source: u64,
  binding: u64,
  namespace: u64,
  ticket: u64,
) -> Option<DbRequest> {
  (source != 0 && binding != 0 && ticket != 0).then_some(DbRequest {
    source,
    binding,
    namespace,
    ticket,
  })
}

pub(super) fn put_receipt(out: &mut LocalBufMut, req: DbRequest, receipt: DbReceipt) -> Result<()> {
  let job = receipt.resource;
  let row = job.reservation;
  let ids = [
    req.source,
    req.binding,
    req.namespace,
    req.ticket,
    row.org_id.get(),
    job.db_id.get(),
    job.user_id.get(),
    job.role_id.get(),
  ];
  let text = [
    row.engine.as_str(),
    row.name.as_str(),
    receipt.org_name.as_str(),
    receipt.login.as_str(),
  ];
  put_array_len(out, Some(ids.len() + text.len()))?;
  let mut buf = Buffer::new();
  for id in ids {
    put_bulk(out, Some(buf.format(id).as_bytes()))?;
  }
  for field in text {
    put_bulk(out, Some(field.as_bytes()))?;
  }
  Ok(())
}
