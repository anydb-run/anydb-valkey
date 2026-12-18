//! Shared login and reply helpers of the core command dispatch.

use anydb_base::AuthCredential;
use anydb_valkey_proto::{put_bulk, put_err_code};
use hio_buf::LocalBufMut;

use crate::{
  auth::{constant_time_eq, sha256},
  error::Result,
};

/// Writes one bulk string from a static string.
pub(crate) fn put_str(out: &mut LocalBufMut, raw: &str) -> Result<()> {
  put_bulk(out, Some(raw.as_bytes()))?;
  Ok(())
}

/// Writes `-WRONGPASS invalid username-password pair or user is disabled.`.
pub(crate) fn put_wrongpass(out: &mut LocalBufMut) -> Result<()> {
  put_err_code(
    out,
    b"WRONGPASS",
    b"invalid username-password pair or user is disabled.",
  )?;
  Ok(())
}

/// Verifies one password against the stored Valkey verifier.
pub(crate) fn verify_credential(credential: &AuthCredential, password: &[u8]) -> bool {
  match credential {
    AuthCredential::None => true,
    AuthCredential::ValkeySha256(stored) => constant_time_eq(&sha256(password), stored),
    _ => false,
  }
}

/// Clamps one unsigned counter into the RESP integer range.
pub(crate) fn clamp_i64(raw: u64) -> i64 {
  i64::try_from(raw).unwrap_or(i64::MAX)
}
