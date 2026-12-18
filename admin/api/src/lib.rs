//! Password-authenticated management of a dedicated AnyDB metadata Valkey.

use hivk::Error as HivkError;
pub mod error;
mod group;
pub use group::GroupExt;
pub mod bill;
pub mod usage;
pub mod user;
use std::{path::Path, str};

use anydb_admin_proto::{
  DB_CREATE, DB_GET, ORG_ENSURE, ORG_GET, ORG_RESUME, ORG_STOP, group::GROUP_KEY as GROUP,
};
use hio::buf::LocalBuf;
use hivk::{AclExec, AclUserInfo, AclUserSpec, Client, Cmd, Conf, Exec, FromVal, Json, Val};
use itoa::Buffer;
use serde::Deserialize;
use sha2::{Digest, Sha256};
pub use user::{DbStatus, DbUser, OrgDb, OrgUser, OrgUserExt, UserDb};

use crate::error::{Error, Result};

const POLICY_LOGIN: &str = "policy";
/// Durable management-account freeze markers keyed by login.
const FROZEN_KEY: &str = "account:frozen";
/// Read-only management view commands for an authenticated organization account.
const ORG_VIEW_CMD_LI: [&str; 3] = ["hget", "hmget", "hscan"];
/// Built-in logins that account lifecycle calls must never replace or remove.
pub(crate) const RESERVED_LOGIN_LI: [&str; 5] =
  ["default", "policy", "platform", "publisher", "biller"];
/// Read-only management view keys for an authenticated organization account.
const ORG_VIEW_KEY_LI: [&str; 9] = [
  "org",
  "db",
  "user",
  "db:*:user",
  "user:*:db",
  "usage:??????",
  "usage:??????:user:*",
  "bill:??????",
  "payment:??????",
];
/// Read-only policy keys used by the CPU group lookup script.
const POLICY_KEY_LI: [&str; 3] = [GROUP, "cpu:org:*", "cpu:user:*"];

/// Connect a worker to the read-only policy account.
pub async fn connect_policy(socket: &Path, password: &[u8]) -> Result<Client> {
  let mut conf = Conf::new();
  conf.unix(socket);
  connect(conf, POLICY_LOGIN, password).await
}

fn prefix(kind: &str, id: u64) -> String {
  [kind, Buffer::new().format(id)].concat()
}

pub async fn connect(mut conf: Conf, user: &str, password: &[u8]) -> Result<Client> {
  check_login(user)?;
  if password.is_empty() {
    return Err(Error::Credential);
  }
  Ok(conf.db(0).user(user).passwd(password).connect().await?)
}

fn check_login(user: &str) -> Result<()> {
  if user.is_empty() {
    return Err(Error::Credential);
  }
  if user.trim() != user || user.chars().any(|ch| ch.is_control() || ch.is_whitespace()) {
    return Err(Error::UserName);
  }
  Ok(())
}

/// Server-authenticated organization identity supplied by a trusted directory.
/// The organization number is never derived from the login name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrgIdentity {
  pub org: u64,
  pub login: String,
}

impl OrgIdentity {
  pub fn new(org: u64, login: impl Into<String>) -> Self {
    Self {
      org,
      login: login.into(),
    }
  }
}

/// Organization status read from the platform management view.
#[derive(Deserialize)]
struct OrgView {
  name: String,
  status: String,
}

/// All views reuse this authenticated connection and never change its database.
pub trait AdminExt {
  fn set_policy_password(&self, password: &[u8]) -> impl Future<Output = Result<()>>;
  /// Open the management account bound to one active organization identity.
  fn open_org_account(
    &self,
    identity: &OrgIdentity,
    password: &[u8],
  ) -> impl Future<Output = Result<()>>;
  /// Replace one existing management account credential and disconnect old sessions.
  fn rotate_org_account(
    &self,
    identity: &OrgIdentity,
    password: &[u8],
  ) -> impl Future<Output = Result<()>>;
  /// Revoke one management account credential and reject reconnects.
  fn revoke_org_account(&self, identity: &OrgIdentity) -> impl Future<Output = Result<()>>;
  /// Delete one management account without removing historical bills or usage.
  fn delete_org_account(&self, identity: &OrgIdentity) -> impl Future<Output = Result<()>>;
  /// Freeze one organization management account on organization stop.
  fn freeze_org_account(&self, identity: &OrgIdentity) -> impl Future<Output = Result<()>>;
  /// Restore one frozen account only while its organization is active.
  fn restore_org_account(&self, identity: &OrgIdentity) -> impl Future<Output = Result<()>>;
  /// Stop one bound organization and freeze its management account.
  fn stop_org_account(
    &self,
    source: u64,
    binding: u64,
    identity: &OrgIdentity,
  ) -> impl Future<Output = Result<u64>>;
  /// Resume one bound organization and restore only individually enabled accounts.
  fn resume_org_account(
    &self,
    source: u64,
    binding: u64,
    identity: &OrgIdentity,
  ) -> impl Future<Output = Result<u64>>;
}

impl AdminExt for Client {
  /// Rotate the daemon credential without granting access to usage or group writes.
  async fn set_policy_password(&self, password: &[u8]) -> Result<()> {
    let mut spec = account(password)?;
    for key in POLICY_KEY_LI {
      spec.key_read(key);
    }
    for cmd in ["hget", "eval_ro", "sinter"] {
      spec.allow_cmd(cmd);
    }
    install(self, String::from(POLICY_LOGIN), spec).await
  }

  /// Create or reset the read-only view account and disconnect old sessions.
  /// The organization binding stays in the server directory, not in the ACL name.
  async fn open_org_account(&self, identity: &OrgIdentity, password: &[u8]) -> Result<()> {
    let login = org_identity(identity)?;
    org_active(self, identity.org).await?;
    clear_frozen(self, login).await?;
    let hash = valkey_verifier(password)?;
    let spec = org_spec(true, &[hash]);
    install(self, login.to_owned(), spec).await
  }

  /// Rotate an existing account credential without changing its frozen state.
  async fn rotate_org_account(&self, identity: &OrgIdentity, password: &[u8]) -> Result<()> {
    let login = org_identity(identity)?;
    org_active(self, identity.org).await?;
    let info = self.acl_get_user(login).await?.ok_or(Error::Account)?;
    if info.passwd_li.is_empty() {
      return Err(Error::Account);
    }
    let marker = frozen_org(self, login).await?;
    let enabled = account_enabled(&info);
    if enabled || marker != Some(identity.org) {
      clear_frozen(self, login).await?;
    }
    let hash = valkey_verifier(password)?;
    let spec = org_spec(enabled, &[hash]);
    install(self, login.to_owned(), spec).await
  }

  /// Clear credentials and permissions, disable login and disconnect old sessions.
  async fn revoke_org_account(&self, identity: &OrgIdentity) -> Result<()> {
    let login = org_identity(identity)?;
    clear_frozen(self, login).await?;
    if self.acl_get_user(login).await?.is_none() {
      return Ok(());
    }
    let mut spec = AclUserSpec::new();
    spec.reset().off();
    install(self, login.to_owned(), spec).await
  }

  /// Remove the account record and disconnect old sessions. Usage and bills stay.
  async fn delete_org_account(&self, identity: &OrgIdentity) -> Result<()> {
    let login = org_identity(identity)?;
    clear_frozen(self, login).await?;
    if self.acl_get_user(login).await?.is_none() {
      return Ok(());
    }
    let _ = self.client_kill_user(login).await?;
    let _ = self.acl_del_user(&[login]).await?;
    let _ = self.client_kill_user(login).await;
    Ok(())
  }

  /// Disable login while preserving the stored verifier and read-only policy.
  async fn freeze_org_account(&self, identity: &OrgIdentity) -> Result<()> {
    let login = org_identity(identity)?;
    let Some(info) = self.acl_get_user(login).await? else {
      return Ok(());
    };
    let hash_li = account_hash_li(&info);
    if hash_li.is_empty() {
      clear_frozen(self, login).await?;
      let _ = self.client_kill_user(login).await?;
      return Ok(());
    }
    let marker = frozen_org(self, login).await?;
    if account_enabled(&info) {
      mark_frozen(self, login, identity.org).await?;
      let spec = org_spec(false, &hash_li);
      install(self, login.to_owned(), spec).await
    } else if marker == Some(identity.org) {
      let _ = self.client_kill_user(login).await?;
      Ok(())
    } else {
      clear_frozen(self, login).await?;
      let _ = self.client_kill_user(login).await?;
      Ok(())
    }
  }

  /// Recheck the active organization and re-enable only a frozen account.
  async fn restore_org_account(&self, identity: &OrgIdentity) -> Result<()> {
    let login = org_identity(identity)?;
    org_active(self, identity.org).await?;
    if frozen_org(self, login).await? != Some(identity.org) {
      return Ok(());
    }
    let Some(info) = self.acl_get_user(login).await? else {
      clear_frozen(self, login).await?;
      return Ok(());
    };
    let hash_li = account_hash_li(&info);
    if hash_li.is_empty() {
      clear_frozen(self, login).await?;
      return Ok(());
    }
    if account_enabled(&info) {
      clear_frozen(self, login).await?;
      return Ok(());
    }
    let spec = org_spec(true, &hash_li);
    install(self, login.to_owned(), spec).await?;
    clear_frozen(self, login).await
  }

  async fn stop_org_account(
    &self,
    source: u64,
    binding: u64,
    identity: &OrgIdentity,
  ) -> Result<u64> {
    org_identity(identity)?;
    check_org_pair(source, binding)?;
    if self.get_org(source, binding).await? != Some(identity.org) {
      return Err(Error::Org);
    }
    let org = self.stop_org(source, binding).await?;
    if org != identity.org {
      return Err(Error::Org);
    }
    self.freeze_org_account(identity).await?;
    Ok(org)
  }

  async fn resume_org_account(
    &self,
    source: u64,
    binding: u64,
    identity: &OrgIdentity,
  ) -> Result<u64> {
    org_identity(identity)?;
    check_org_pair(source, binding)?;
    if self.get_org(source, binding).await? != Some(identity.org) {
      return Err(Error::Org);
    }
    let org = self.resume_org(source, binding).await?;
    if org != identity.org {
      return Err(Error::Org);
    }
    self.restore_org_account(identity).await?;
    Ok(org)
  }
}

async fn org_active(client: &Client, org: u64) -> Result<()> {
  if org == 0 {
    return Err(Error::Id);
  }
  let mut buf = Buffer::new();
  let field = buf.format(org);
  let Some(raw) = client.hget::<LocalBuf>("org", field).await? else {
    return Err(Error::Org);
  };
  let record = Json::<OrgView>::from_val(Val::Bulk(raw))
    .map_err(|_| Error::Org)?
    .into_inner();
  if record.status != "active"
    || record.name.is_empty()
    || record.name.trim() != record.name
    || record.name.chars().any(char::is_control)
  {
    return Err(Error::Org);
  }
  Ok(())
}

fn org_identity(identity: &OrgIdentity) -> Result<&str> {
  if identity.org == 0 {
    return Err(Error::Id);
  }
  check_login(&identity.login)?;
  if RESERVED_LOGIN_LI.contains(&identity.login.as_str()) {
    return Err(Error::Account);
  }
  Ok(&identity.login)
}

fn check_org_pair(source: u64, binding: u64) -> Result<()> {
  if source == 0 || binding == 0 {
    return Err(Error::Id);
  }
  Ok(())
}

fn org_spec(enabled: bool, hash_li: &[String]) -> AclUserSpec {
  let mut spec = AclUserSpec::new();
  spec.reset();
  if enabled {
    spec.on();
  } else {
    spec.off();
  }
  for hash in hash_li {
    spec.passwd_hash(hash);
  }
  for key in ORG_VIEW_KEY_LI {
    spec.key_read(key);
  }
  for cmd in ORG_VIEW_CMD_LI {
    spec.allow_cmd(cmd);
  }
  spec
}

fn account_hash_li(info: &AclUserInfo) -> Vec<String> {
  info
    .passwd_li
    .iter()
    .map(|hash| hash.strip_prefix('#').unwrap_or(hash).to_owned())
    .collect()
}

fn account_enabled(info: &AclUserInfo) -> bool {
  info.flag_li.iter().any(|flag| flag == "on")
}

async fn mark_frozen(client: &Client, login: &str, org: u64) -> Result<()> {
  let _: u64 = client
    .exec(Cmd::new("HSET").arg(FROZEN_KEY).arg(login).arg(org))
    .await?;
  Ok(())
}

async fn clear_frozen(client: &Client, login: &str) -> Result<()> {
  let _: u64 = client
    .exec(Cmd::new("HDEL").arg(FROZEN_KEY).arg(login))
    .await?;
  Ok(())
}

async fn frozen_org(client: &Client, login: &str) -> Result<Option<u64>> {
  let raw: Option<LocalBuf> = client.hget(FROZEN_KEY, login).await?;
  let Some(raw) = raw else {
    return Ok(None);
  };
  let org = str::from_utf8(&raw)
    .map_err(|_| Error::Row)?
    .parse::<u64>()
    .map_err(|_| Error::Row)?;
  if org == 0 {
    return Err(Error::Row);
  }
  Ok(Some(org))
}

fn account(password: &[u8]) -> Result<AclUserSpec> {
  let mut spec = AclUserSpec::new();
  spec.reset().on().passwd_hash(&valkey_verifier(password)?);
  Ok(spec)
}

async fn install(client: &Client, name: String, spec: AclUserSpec) -> Result<()> {
  client.acl_set_user(&name, &spec).await?;
  client.client_kill_user(&name).await?;
  Ok(())
}

/// A stable upstream ticket and its immutable database parameters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DbRequest<'a> {
  pub source: u64,
  pub binding: u64,
  pub namespace: u64,
  pub ticket: u64,
  pub engine: &'a str,
  pub name: &'a str,
}

/// Database parameters an organization connection may name. The server fills
/// the source and binding from the authenticated organization's trusted binding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrgDbRequest<'a> {
  pub namespace: u64,
  pub ticket: u64,
  pub engine: &'a str,
  pub name: &'a str,
}

/// Resource identity returned only after the default login is published.
/// Use `login@org_name` to route a connection. Passwords stay with the caller.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DbReceipt {
  pub source: u64,
  pub binding: u64,
  pub namespace: u64,
  pub ticket: u64,
  pub org: u64,
  pub db: u64,
  pub user: u64,
  pub role: u64,
  pub engine: String,
  pub name: String,
  pub org_name: String,
  pub login: String,
}

impl FromVal for DbReceipt {
  fn from_val(val: Val) -> hivk::Result<Self> {
    let (source, binding, namespace, ticket, org, db, user, role, engine, name, org_name, login) =
      FromVal::from_val(val)?;
    let receipt = Self {
      source,
      binding,
      namespace,
      ticket,
      org,
      db,
      user,
      role,
      engine,
      name,
      org_name,
      login,
    };
    receipt.check().map_err(|_| HivkError::TypeMismatch {
      expect: "database receipt",
      got: "invalid receipt fields",
    })?;
    Ok(receipt)
  }
}

/// A trusted client derives the verifier locally. The directory never sees the password.
pub fn valkey_verifier(password: &[u8]) -> Result<String> {
  if password.is_empty() {
    return Err(Error::Credential);
  }
  Ok(hex::encode(Sha256::digest(password)))
}

impl DbReceipt {
  /// Validate the stable identities shared by directory and publisher.
  pub(crate) fn check(&self) -> Result<()> {
    if [
      self.source,
      self.binding,
      self.ticket,
      self.org,
      self.db,
      self.user,
      self.role,
    ]
    .contains(&0)
      || match self.engine.as_str() {
        "pg" => self.name.len() > 63,
        "valkey" => self.name.len() > 128,
        _ => true,
      }
      || [&self.name, &self.org_name, &self.login]
        .iter()
        .any(|value| {
          value.is_empty() || value.trim() != value.as_str() || value.chars().any(char::is_control)
        })
      || self.org_name.contains('@')
      || self.login != prefix("db_", self.db)
    {
      return Err(Error::Order);
    }
    Ok(())
  }

  /// Stable PostgreSQL catalog name; the display alias is not a routing key.
  pub fn pg_database(&self) -> Result<String> {
    if self.engine != "pg" {
      return Err(Error::Order);
    }
    Ok(prefix("db_", self.db))
  }

  /// Authenticate to the business listener. SELECT only changes the logical index.
  pub async fn connect_valkey(&self, conf: Conf, password: &[u8]) -> Result<Client> {
    if self.engine != "valkey" {
      return Err(Error::Order);
    }
    connect(conf, &format!("{}@{}", self.login, self.org_name), password).await
  }
}

/// Native registry on a trusted AnyDB system connection. A source is a
/// stable platform-assigned namespace, not an ID provided by a customer.
pub trait DirectoryExt {
  /// Provide a precomputed engine verifier. Retries must reuse its exact bytes.
  fn create_db(
    &self,
    request: DbRequest<'_>,
    verifier: &[u8],
  ) -> impl Future<Output = Result<DbReceipt>>;
  fn ensure_org(&self, source: u64, binding: u64) -> impl Future<Output = Result<u64>>;
  /// Stop organization access without rewriting roles or engine grants.
  fn stop_org(&self, source: u64, binding: u64) -> impl Future<Output = Result<u64>>;
  /// Resume organization access without resetting roles, grants or usage.
  fn resume_org(&self, source: u64, binding: u64) -> impl Future<Output = Result<u64>>;
  /// Read the nullable organization id bound to one source and binding.
  fn get_org(&self, source: u64, binding: u64) -> impl Future<Output = Result<Option<u64>>>;
  /// Read a published receipt, not a current authorization. Retry create_db before delivery.
  /// Missing tickets return None. Incomplete tickets are retryable.
  fn get_db(
    &self,
    source: u64,
    binding: u64,
    namespace: u64,
    ticket: u64,
  ) -> impl Future<Output = Result<Option<DbReceipt>>>;
}

impl DirectoryExt for Client {
  async fn create_db(&self, request: DbRequest<'_>, verifier: &[u8]) -> Result<DbReceipt> {
    let DbRequest {
      source,
      binding,
      namespace,
      ticket,
      engine,
      name,
    } = request;
    let row: DbReceipt = self
      .exec(
        Cmd::new(DB_CREATE)
          .arg(source)
          .arg(binding)
          .arg(namespace)
          .arg(ticket)
          .arg(engine)
          .arg(name)
          .arg(verifier),
      )
      .await?;
    if (row.source, row.binding, row.ticket) != (source, binding, ticket)
      || row.namespace != namespace
      || row.engine != engine
      || row.name != name
    {
      return Err(Error::Order);
    }
    Ok(row)
  }

  async fn ensure_org(&self, source: u64, binding: u64) -> Result<u64> {
    Ok(
      self
        .exec(Cmd::new(ORG_ENSURE).arg(source).arg(binding))
        .await?,
    )
  }

  async fn stop_org(&self, source: u64, binding: u64) -> Result<u64> {
    Ok(
      self
        .exec(Cmd::new(ORG_STOP).arg(source).arg(binding))
        .await?,
    )
  }

  async fn resume_org(&self, source: u64, binding: u64) -> Result<u64> {
    Ok(
      self
        .exec(Cmd::new(ORG_RESUME).arg(source).arg(binding))
        .await?,
    )
  }

  async fn get_org(&self, source: u64, binding: u64) -> Result<Option<u64>> {
    Ok(
      self
        .exec(Cmd::new(ORG_GET).arg(source).arg(binding))
        .await?,
    )
  }

  async fn get_db(
    &self,
    source: u64,
    binding: u64,
    namespace: u64,
    ticket: u64,
  ) -> Result<Option<DbReceipt>> {
    let row: Option<DbReceipt> = self
      .exec(
        Cmd::new(DB_GET)
          .arg(source)
          .arg(binding)
          .arg(namespace)
          .arg(ticket),
      )
      .await?;
    if row.as_ref().is_some_and(|r| {
      (r.source, r.binding, r.namespace, r.ticket) != (source, binding, namespace, ticket)
    }) {
      return Err(Error::Order);
    }
    Ok(row)
  }
}

/// Restricted directory methods for a connection authenticated as one organization.
/// Each organization keeps its own connection; no method changes its identity.
pub trait OrgDirectoryExt {
  /// Provision a database inside the authenticated organization. Retries must
  /// reuse the same ticket and engine verifier bytes.
  fn create_org_db(
    &self,
    request: OrgDbRequest<'_>,
    verifier: &[u8],
  ) -> impl Future<Output = Result<DbReceipt>>;
  /// Read one published receipt inside the authenticated organization.
  /// Missing tickets return `None`; unpublished tickets stay retryable.
  fn get_org_db(
    &self,
    namespace: u64,
    ticket: u64,
  ) -> impl Future<Output = Result<Option<DbReceipt>>>;
}

impl OrgDirectoryExt for Client {
  async fn create_org_db(&self, request: OrgDbRequest<'_>, verifier: &[u8]) -> Result<DbReceipt> {
    let OrgDbRequest {
      namespace,
      ticket,
      engine,
      name,
    } = request;
    let row: DbReceipt = self
      .exec(
        Cmd::new(DB_CREATE)
          .arg(namespace)
          .arg(ticket)
          .arg(engine)
          .arg(name)
          .arg(verifier),
      )
      .await?;
    if row.namespace != namespace
      || row.ticket != ticket
      || row.engine != engine
      || row.name != name
    {
      return Err(Error::Order);
    }
    Ok(row)
  }

  async fn get_org_db(&self, namespace: u64, ticket: u64) -> Result<Option<DbReceipt>> {
    let row: Option<DbReceipt> = self
      .exec(Cmd::new(DB_GET).arg(namespace).arg(ticket))
      .await?;
    if row
      .as_ref()
      .is_some_and(|receipt| receipt.namespace != namespace || receipt.ticket != ticket)
    {
      return Err(Error::Order);
    }
    Ok(row)
  }
}
