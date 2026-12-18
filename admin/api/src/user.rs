//! Organization-scoped user lifecycle, database grants and grant listings.
use std::collections::BTreeMap;

use anydb_admin_proto::{
  DB_GRANT, DB_REVOKE, USER_BIND, USER_CREATE, USER_RESUME, USER_ROTATE, USER_STOP,
};
use hio::buf::LocalBuf;
use hivk::{Client, Cmd, Exec, FromVal, Json, ScanOpt, Val};
use itoa::Buffer;
use serde::{Deserialize, de::DeserializeOwned};

use crate::{
  error::{Error, Result},
  usage::BATCH,
};

/// Maximum user display name byte length accepted by the directory.
const USER_NAME_MAX_BYTE: usize = 128;
/// Maximum credential verifier byte length accepted by the management entry.
const VERIFIER_MAX_BYTE: usize = 1024;
/// Canonical engine identifiers accepted by the server, matched case-insensitively.
const ENGINE_LI: [&str; 4] = ["pg", "mariadb", "oracle", "valkey"];

fn positive(id: u64) -> Result<u64> {
  if id == 0 {
    return Err(Error::Id);
  }
  Ok(id)
}

/// Match the server rule: exact canonical engine name, case-insensitive.
fn engine(raw: &str) -> Result<&'static str> {
  ENGINE_LI
    .into_iter()
    .find(|name| name.eq_ignore_ascii_case(raw))
    .ok_or(Error::Engine)
}

fn user_name(name: &str) -> Result<()> {
  if name.is_empty()
    || name.len() > USER_NAME_MAX_BYTE
    || name.trim() != name
    || name.contains('@')
    || name.chars().any(char::is_control)
  {
    return Err(Error::UserName);
  }
  Ok(())
}

fn db_name(engine: &str, name: &str) -> bool {
  if name.is_empty() || name.trim() != name || name.chars().any(char::is_control) {
    return false;
  }
  match engine {
    "pg" => name.len() <= 63,
    "valkey" => name.len() <= 128,
    _ => true,
  }
}

fn view_id(raw: &str) -> Result<u64> {
  if raw.is_empty()
    || raw.len() > 20
    || raw.starts_with('0')
    || !raw.bytes().all(|byte| byte.is_ascii_digit())
  {
    return Err(Error::Row);
  }
  raw.parse::<u64>().map_err(|_| Error::Row)
}

fn db_user_key(db: u64) -> String {
  ["db:", Buffer::new().format(db), ":user"].concat()
}

fn user_db_key(user: u64) -> String {
  ["user:", Buffer::new().format(user), ":db"].concat()
}

fn decode_row<T: DeserializeOwned>(raw: &LocalBuf) -> Result<T> {
  Json::<T>::from_val(Val::Bulk(raw.clone()))
    .map(Json::into_inner)
    .map_err(|_| Error::Row)
}

/// Publication state of one database in the management view.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DbStatus {
  Unpublished,
  Published,
  Unavailable,
  Retired,
}

/// One user row read from the `db:<id>:user` or `user` management view.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DbUser {
  pub user: u64,
  pub name: String,
  pub enabled: bool,
  pub effective: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DbUserRow {
  name: String,
  enabled: bool,
  effective: bool,
}

impl DbUser {
  fn check(&self) -> Result<()> {
    if self.user == 0 || user_name(&self.name).is_err() || (self.effective && !self.enabled) {
      return Err(Error::Row);
    }
    Ok(())
  }
}

/// One database row read from the `user:<id>:db` or `db` management view.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UserDb {
  pub db: u64,
  pub namespace: u64,
  pub engine: String,
  pub name: String,
  pub status: DbStatus,
  pub default_user: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UserDbRow {
  namespace: u64,
  engine: String,
  name: String,
  status: DbStatus,
  default_user: Option<u64>,
}

impl UserDb {
  fn check(&self) -> Result<()> {
    if self.db == 0 {
      return Err(Error::Row);
    }
    // The server renders a missing or retired resource as an all-empty stub.
    if self.status == DbStatus::Retired
      && self.namespace == 0
      && self.engine.is_empty()
      && self.name.is_empty()
      && self.default_user.is_none()
    {
      return Ok(());
    }
    if !ENGINE_LI.contains(&self.engine.as_str())
      || !db_name(&self.engine, &self.name)
      || self.default_user == Some(0)
    {
      return Err(Error::Row);
    }
    Ok(())
  }
}

/// One organization user row read from the `user` view.
pub type OrgUser = DbUser;

/// One organization database row read from the `db` view.
pub type OrgDb = UserDb;

type RawPage = (u64, Vec<(String, LocalBuf)>);

fn parse_user_row_li(row_li: Vec<(String, LocalBuf)>) -> Result<Vec<OrgUser>> {
  let mut out = Vec::with_capacity(row_li.len());
  for (field, raw) in row_li {
    let user = view_id(&field)?;
    let row: DbUserRow = decode_row(&raw)?;
    let row = DbUser {
      user,
      name: row.name,
      enabled: row.enabled,
      effective: row.effective,
    };
    row.check()?;
    out.push(row);
  }
  Ok(out)
}

fn parse_db_row_li(row_li: Vec<(String, LocalBuf)>) -> Result<Vec<OrgDb>> {
  let mut out = Vec::with_capacity(row_li.len());
  for (field, raw) in row_li {
    let db = view_id(&field)?;
    let row: UserDbRow = decode_row(&raw)?;
    let row = UserDb {
      db,
      namespace: row.namespace,
      engine: row.engine,
      name: row.name,
      status: row.status,
      default_user: row.default_user,
    };
    row.check()?;
    out.push(row);
  }
  Ok(out)
}

async fn collect_pages<T, F, Fut>(mut fetch: F, id: impl Fn(&T) -> u64) -> Result<Vec<T>>
where
  T: PartialEq,
  F: FnMut(u64) -> Fut,
  Fut: Future<Output = Result<(u64, Vec<T>)>>,
{
  let mut rows: BTreeMap<u64, T> = BTreeMap::new();
  let mut cursor = 0;
  loop {
    let (next, page) = fetch(cursor).await?;
    for row in page {
      let key = id(&row);
      match rows.get(&key) {
        Some(prior) if prior != &row => return Err(Error::RowConflict),
        Some(_) => {}
        None => {
          rows.insert(key, row);
        }
      }
    }
    if next == 0 {
      break;
    }
    if next == cursor {
      return Err(Error::Row);
    }
    cursor = next;
  }
  Ok(rows.into_values().collect())
}

/// Organization administrator management of user records, login bindings and
/// database admission grants. Each connection stays bound to one organization.
pub trait OrgUserExt {
  /// Create or replay one organization user. Returns the stable positive user id.
  fn create_user(&self, name: &str, dedicated_db: Option<u64>)
  -> impl Future<Output = Result<u64>>;
  /// Bind one existing login role of `engine` to `user`, idempotently.
  fn bind_user_role(&self, user: u64, engine: &str, role: u64) -> impl Future<Output = Result<()>>;
  /// Replace the verifier of one login role and invalidate its old sessions.
  fn rotate_user_credential(
    &self,
    engine: &str,
    role: u64,
    verifier: &[u8],
  ) -> impl Future<Output = Result<()>>;
  /// Disable one user without touching its organization row.
  fn stop_user(&self, user: u64) -> impl Future<Output = Result<()>>;
  /// Re-enable one previously disabled user.
  fn resume_user(&self, user: u64) -> impl Future<Output = Result<()>>;
  /// Grant one user admission to one database in the same organization.
  fn grant_db(&self, db: u64, user: u64) -> impl Future<Output = Result<()>>;
  /// Revoke one database admission grant, idempotently.
  fn revoke_db(&self, db: u64, user: u64) -> impl Future<Output = Result<()>>;
  /// One page of users admitted to `db`, in ascending user id order.
  fn db_user_page(&self, db: u64, cursor: u64) -> impl Future<Output = Result<(u64, Vec<DbUser>)>>;
  /// Read every user admitted to `db`, deduplicated by user id.
  fn db_user_li(&self, db: u64) -> impl Future<Output = Result<Vec<DbUser>>>;
  /// One page of databases admitted to `user`, in ascending database id order.
  fn user_db_page(
    &self,
    user: u64,
    cursor: u64,
  ) -> impl Future<Output = Result<(u64, Vec<UserDb>)>>;
  /// Read every database admitted to `user`, deduplicated by database id.
  fn user_db_li(&self, user: u64) -> impl Future<Output = Result<Vec<UserDb>>>;
  /// One page of users in the authenticated organization, in ascending user id order.
  fn org_user_page(&self, cursor: u64) -> impl Future<Output = Result<(u64, Vec<OrgUser>)>>;
  /// Read every user in the authenticated organization, deduplicated by user id.
  fn org_user_li(&self) -> impl Future<Output = Result<Vec<OrgUser>>>;
  /// One page of databases in the authenticated organization, in ascending database id order.
  fn org_db_page(&self, cursor: u64) -> impl Future<Output = Result<(u64, Vec<OrgDb>)>>;
  /// Read every database in the authenticated organization, deduplicated by database id.
  fn org_db_li(&self) -> impl Future<Output = Result<Vec<OrgDb>>>;
}

impl OrgUserExt for Client {
  async fn create_user(&self, name: &str, dedicated_db: Option<u64>) -> Result<u64> {
    user_name(name)?;
    let mut cmd = Cmd::new(USER_CREATE).arg(name);
    if let Some(db) = dedicated_db {
      positive(db)?;
      cmd = cmd.arg(db);
    }
    let id: u64 = self.exec(cmd).await?;
    positive(id).map_err(|_| Error::Row)
  }

  async fn bind_user_role(&self, user: u64, engine: &str, role: u64) -> Result<()> {
    positive(user)?;
    let engine = self::engine(engine)?;
    positive(role)?;
    let _: () = self
      .exec(Cmd::new(USER_BIND).arg(user).arg(engine).arg(role))
      .await?;
    Ok(())
  }

  async fn rotate_user_credential(&self, engine: &str, role: u64, verifier: &[u8]) -> Result<()> {
    let engine = self::engine(engine)?;
    positive(role)?;
    if verifier.is_empty() || verifier.len() > VERIFIER_MAX_BYTE {
      return Err(Error::Verifier);
    }
    let _: () = self
      .exec(Cmd::new(USER_ROTATE).arg(engine).arg(role).arg(verifier))
      .await?;
    Ok(())
  }

  async fn stop_user(&self, user: u64) -> Result<()> {
    let _: () = self.exec(Cmd::new(USER_STOP).arg(positive(user)?)).await?;
    Ok(())
  }

  async fn resume_user(&self, user: u64) -> Result<()> {
    let _: () = self
      .exec(Cmd::new(USER_RESUME).arg(positive(user)?))
      .await?;
    Ok(())
  }

  async fn grant_db(&self, db: u64, user: u64) -> Result<()> {
    let _: () = self
      .exec(Cmd::new(DB_GRANT).arg(positive(db)?).arg(positive(user)?))
      .await?;
    Ok(())
  }

  async fn revoke_db(&self, db: u64, user: u64) -> Result<()> {
    let _: () = self
      .exec(Cmd::new(DB_REVOKE).arg(positive(db)?).arg(positive(user)?))
      .await?;
    Ok(())
  }

  async fn db_user_page(&self, db: u64, cursor: u64) -> Result<(u64, Vec<DbUser>)> {
    let key = db_user_key(positive(db)?);
    let (next, row_li): RawPage = self
      .hscan(&key, cursor, ScanOpt::new().count(BATCH))
      .await?;
    Ok((next, parse_user_row_li(row_li)?))
  }

  async fn db_user_li(&self, db: u64) -> Result<Vec<DbUser>> {
    let db = positive(db)?;
    collect_pages(|cursor| self.db_user_page(db, cursor), |row| row.user).await
  }

  async fn user_db_page(&self, user: u64, cursor: u64) -> Result<(u64, Vec<UserDb>)> {
    let key = user_db_key(positive(user)?);
    let (next, row_li): RawPage = self
      .hscan(&key, cursor, ScanOpt::new().count(BATCH))
      .await?;
    Ok((next, parse_db_row_li(row_li)?))
  }

  async fn user_db_li(&self, user: u64) -> Result<Vec<UserDb>> {
    let user = positive(user)?;
    collect_pages(|cursor| self.user_db_page(user, cursor), |row| row.db).await
  }

  async fn org_user_page(&self, cursor: u64) -> Result<(u64, Vec<OrgUser>)> {
    let (next, row_li): RawPage = self
      .hscan("user", cursor, ScanOpt::new().count(BATCH))
      .await?;
    Ok((next, parse_user_row_li(row_li)?))
  }

  async fn org_user_li(&self) -> Result<Vec<OrgUser>> {
    collect_pages(|cursor| self.org_user_page(cursor), |row| row.user).await
  }

  async fn org_db_page(&self, cursor: u64) -> Result<(u64, Vec<OrgDb>)> {
    let (next, row_li): RawPage = self
      .hscan("db", cursor, ScanOpt::new().count(BATCH))
      .await?;
    Ok((next, parse_db_row_li(row_li)?))
  }

  async fn org_db_li(&self) -> Result<Vec<OrgDb>> {
    collect_pages(|cursor| self.org_db_page(cursor), |row| row.db).await
  }
}
