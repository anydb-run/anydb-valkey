use std::{io, result};

use thiserror::Error;

#[derive(Debug, Error)]
pub enum Error {
  #[error(transparent)]
  Io(#[from] io::Error),
  #[error(transparent)]
  Valkey(#[from] hivk::Error),
  #[error("missing credentials or unexpected account permissions")]
  Credential,
  #[error("expected a positive identifier")]
  Id,
  #[error("unsupported database engine")]
  Engine,
  #[error("invalid credential verifier")]
  Verifier,
  #[error("invalid user name")]
  UserName,
  #[error("unknown, suspended or mismatched organization")]
  Org,
  #[error("missing, revoked or reserved management account")]
  Account,
  #[error("unexpected management view row")]
  Row,
  #[error("conflicting management view rows for one identifier")]
  RowConflict,
  #[error("invalid or conflicting database request")]
  Order,
  #[error("unknown or invalid CPU group")]
  Group,
  #[error("CPU budget must be a positive number of milliseconds")]
  Budget,
  #[error("group not granted to this org")]
  NotGranted,
  #[error("invalid usage snapshot or database key")]
  Snapshot,
  #[error("different usage snapshots carry the same timestamp")]
  Conflict,
  #[error("cumulative CPU or storage duration decreased")]
  Regression,
}

pub type Result<T> = result::Result<T, Error>;
