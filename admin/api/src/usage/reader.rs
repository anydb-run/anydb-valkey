use std::collections::BTreeMap;

use anydb_admin_proto::usage::{View, resolve_total, user_listed};
use hio::buf::LocalBuf;
use hivk::{Client, Conf, Exec, FromVal, Json, ScanOpt, Val};
use serde::Deserialize;

use super::{
  BATCH,
  model::{
    Database, Detail, Manifest, ManifestPage, Query, ResourceId, Scope, confirm_user_row,
    field_text, reader_key,
  },
};
use crate::{
  OrgIdentity, RESERVED_LOGIN_LI, connect,
  error::{Error, Result},
};

#[derive(Deserialize)]
struct OrgRecord {
  name: String,
  status: String,
}

struct ReadQuery {
  month: u32,
  user: Option<u64>,
  field: String,
  total_key: String,
  user_key: Option<String>,
}

pub struct Reader {
  pub(crate) client: Client,
  pub(crate) id: u64,
}

impl Reader {
  /// The upstream organization bound to this authenticated reader.
  pub const fn org_id(&self) -> u64 {
    self.id
  }

  /// Authenticate one login and verify its server-mapped organization binding.
  pub async fn connect(conf: Conf, identity: OrgIdentity, password: &[u8]) -> Result<Self> {
    let OrgIdentity { org, login } = identity;
    if org == 0 || RESERVED_LOGIN_LI.contains(&login.as_str()) {
      return Err(Error::Order);
    }
    let client = connect(conf, &login, password).await?;
    let field = org.to_string();
    let Some(raw) = client.hget::<LocalBuf>("org", &field).await? else {
      return Err(Error::Order);
    };
    let record = Json::<OrgRecord>::from_val(Val::Bulk(raw))?.into_inner();
    if record.status != "active"
      || record.name.is_empty()
      || record.name.trim() != record.name
      || record.name.chars().any(char::is_control)
    {
      return Err(Error::Order);
    }
    Ok(Self { client, id: org })
  }

  pub async fn usage(&self, query: Query<'_>) -> Result<Option<Database>> {
    match query.scope.user {
      None => self.read_total(query).await,
      Some(_) => self.read_user(query).await,
    }
  }

  /// For ledgers managed by publish_database, the total commits all user
  /// changes. Reject a newer detail when its batch has not been confirmed yet.
  pub async fn confirmed_user(&self, query: Query<'_>) -> Result<Option<Database>> {
    if query.scope.user.is_none() {
      return Err(Error::Snapshot);
    }
    self.usage(query).await
  }

  async fn read_total(&self, query: Query<'_>) -> Result<Option<Database>> {
    let total = Scope {
      user: None,
      ..query.scope
    }
    .query(query.engine, query.db);
    let key = reader_key(total.scope)?;
    let field = field_text(query.engine, query.db)?;
    let Some(raw) = self.client.hget::<LocalBuf>(&key, &field).await? else {
      return Ok(None);
    };
    let manifest = Manifest::decode(&raw)?;
    self.resolve_total_row(query.scope.month, manifest)
  }

  async fn read_user(&self, query: Query<'_>) -> Result<Option<Database>> {
    let user = query.scope.user.ok_or(Error::Snapshot)?;
    let total = Scope {
      user: None,
      ..query.scope
    }
    .query(query.engine, query.db);
    let key = reader_key(total.scope)?;
    let field = field_text(query.engine, query.db)?;
    let Some(raw) = self.client.hget::<LocalBuf>(&key, &field).await? else {
      return Ok(None);
    };
    let manifest = Manifest::decode(&raw)?;
    manifest.check(query.scope.month)?;
    match resolve_total(Some(manifest.view())) {
      View::Missing => return Ok(None),
      View::Invalid | View::Conflict => return Err(Error::Snapshot),
      View::Pending => {
        return Ok(Some(Database {
          name: manifest.name,
          usage: None,
        }));
      }
      View::Confirmed(_) => {}
    }
    if !user_listed(&manifest.view(), user) {
      return Ok(None);
    }
    let key = reader_key(query.scope)?;
    let field = field_text(query.engine, query.db)?;
    let Some(detail) = self.client.hget::<Detail>(&key, &field).await? else {
      return Err(Error::Conflict);
    };
    confirm_user_row(manifest, user, detail.usage)
  }

  fn resolve_total_row(&self, month: u32, manifest: Manifest) -> Result<Option<Database>> {
    manifest.check(month)?;
    match resolve_total(Some(manifest.view())) {
      View::Missing => Ok(None),
      View::Invalid | View::Conflict => Err(Error::Snapshot),
      View::Pending => Ok(Some(Database {
        name: manifest.name,
        usage: None,
      })),
      View::Confirmed(as_of) => {
        let usage = manifest.usage.ok_or(Error::Snapshot)?;
        if usage.as_of_ms != as_of {
          return Err(Error::Snapshot);
        }
        usage.check_month(month)?;
        Ok(Some(Database {
          name: manifest.name,
          usage: Some(usage),
        }))
      }
    }
  }

  fn prepare(&self, query: Query<'_>) -> Result<ReadQuery> {
    let total_key = reader_key(Scope {
      user: None,
      ..query.scope
    })?;
    let user_key = match query.scope.user {
      Some(_) => Some(reader_key(query.scope)?),
      None => None,
    };
    Ok(ReadQuery {
      month: query.scope.month,
      user: query.scope.user,
      field: field_text(query.engine, query.db)?,
      total_key,
      user_key,
    })
  }

  async fn read_prepared(&self, query_li: Vec<ReadQuery>) -> Result<Vec<Option<Database>>> {
    if query_li.is_empty() {
      return Ok(Vec::new());
    }
    let mut manifest_field: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for query in &query_li {
      let fields = manifest_field.entry(query.total_key.clone()).or_default();
      if !fields.contains(&query.field) {
        fields.push(query.field.clone());
      }
    }
    let mut manifest_map: BTreeMap<(String, String), Option<Manifest>> = BTreeMap::new();
    for (key, field_li) in &manifest_field {
      for chunk in field_li.chunks(BATCH) {
        let row_li: Vec<Option<LocalBuf>> = self.client.hmget::<LocalBuf, _>(key, chunk).await?;
        if row_li.len() != chunk.len() {
          return Err(Error::Snapshot);
        }
        for (field, row) in chunk.iter().zip(row_li) {
          let manifest = row.as_ref().map(Manifest::decode).transpose()?;
          manifest_map.insert((key.clone(), field.clone()), manifest);
        }
      }
    }
    let mut detail_field: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for query in &query_li {
      let Some(user) = query.user else {
        continue;
      };
      let Some(manifest) = manifest_map
        .get(&(query.total_key.clone(), query.field.clone()))
        .and_then(Option::as_ref)
      else {
        continue;
      };
      manifest.check(query.month)?;
      match resolve_total(Some(manifest.view())) {
        View::Invalid | View::Conflict => return Err(Error::Snapshot),
        View::Missing | View::Pending => {}
        View::Confirmed(_) => {
          if user_listed(&manifest.view(), user) {
            let user_key = query.user_key.clone().ok_or(Error::Snapshot)?;
            let fields = detail_field.entry(user_key).or_default();
            if !fields.contains(&query.field) {
              fields.push(query.field.clone());
            }
          }
        }
      }
    }
    let mut detail_map: BTreeMap<(String, String), Option<Detail>> = BTreeMap::new();
    for (key, field_li) in &detail_field {
      for chunk in field_li.chunks(BATCH) {
        let row_li: Vec<Option<Detail>> = self.client.hmget::<Detail, _>(key, chunk).await?;
        if row_li.len() != chunk.len() {
          return Err(Error::Snapshot);
        }
        for (field, row) in chunk.iter().zip(row_li) {
          detail_map.insert((key.clone(), field.clone()), row);
        }
      }
    }
    let mut out = Vec::with_capacity(query_li.len());
    for query in query_li {
      let manifest = manifest_map
        .get(&(query.total_key, query.field.clone()))
        .cloned()
        .flatten();
      match query.user {
        None => {
          let Some(manifest) = manifest else {
            out.push(None);
            continue;
          };
          out.push(self.resolve_total_row(query.month, manifest)?);
        }
        Some(user) => {
          let Some(manifest) = manifest else {
            out.push(None);
            continue;
          };
          manifest.check(query.month)?;
          match resolve_total(Some(manifest.view())) {
            View::Missing => out.push(None),
            View::Invalid | View::Conflict => return Err(Error::Snapshot),
            View::Pending => out.push(Some(Database {
              name: manifest.name,
              usage: None,
            })),
            View::Confirmed(_) => {
              if !user_listed(&manifest.view(), user) {
                out.push(None);
                continue;
              }
              let user_key = query.user_key.ok_or(Error::Snapshot)?;
              let detail = detail_map
                .get(&(user_key, query.field))
                .cloned()
                .flatten()
                .ok_or(Error::Conflict)?
                .usage;
              out.push(confirm_user_row(manifest, user, detail)?);
            }
          }
        }
      }
    }
    Ok(out)
  }

  /// Read only the requested databases from one scope. Each chunk is a single HMGET.
  /// The caller must reconcile timestamps across chunks before accepting a total.
  pub async fn database_li(
    &self,
    scope: Scope,
    db_li: &[(&str, u64)],
  ) -> Result<Vec<Option<Database>>> {
    let mut query_li = Vec::with_capacity(db_li.len());
    for &(engine, db) in db_li {
      query_li.push(self.prepare(scope.query(engine, db))?);
    }
    self.read_prepared(query_li).await
  }

  /// Read in order, including missing and repeated keys, with at most BATCH commands in flight.
  pub async fn usage_li<'a>(
    &self,
    query_li: impl IntoIterator<Item = Query<'a>>,
  ) -> Result<Vec<Option<Database>>> {
    let mut prepared = Vec::new();
    for query in query_li {
      prepared.push(self.prepare(query)?);
    }
    self.read_prepared(prepared).await
  }

  /// Start at zero and stop on a zero reply cursor. Fields are engine:database.
  pub async fn usage_page(
    &self,
    scope: Scope,
    cursor: u64,
  ) -> Result<(u64, Vec<(String, Database)>)> {
    let total_key = reader_key(Scope {
      user: None,
      ..scope
    })?;
    let (next, row_li): ManifestPage = self
      .client
      .hscan(total_key, cursor, ScanOpt::new().count(BATCH))
      .await?;
    let Some(user) = scope.user else {
      let mut out = Vec::with_capacity(row_li.len());
      for (field, manifest) in row_li {
        ResourceId::parse(&field)?;
        let row = self
          .resolve_total_row(scope.month, manifest)?
          .ok_or(Error::Snapshot)?;
        out.push((field, row));
      }
      return Ok((next, out));
    };
    let user_key = reader_key(scope)?;
    let mut slot_li: Vec<Option<(String, Database)>> = Vec::with_capacity(row_li.len());
    let mut detail_pos = Vec::new();
    let mut detail_field = Vec::new();
    let mut detail_manifest = Vec::new();
    for (field, manifest) in row_li {
      ResourceId::parse(&field)?;
      manifest.check(scope.month)?;
      match resolve_total(Some(manifest.view())) {
        View::Invalid | View::Conflict => return Err(Error::Snapshot),
        View::Missing => {}
        View::Pending => {
          slot_li.push(Some((
            field,
            Database {
              name: manifest.name,
              usage: None,
            },
          )));
        }
        View::Confirmed(_) => {
          if user_listed(&manifest.view(), user) {
            detail_pos.push(slot_li.len());
            detail_field.push(field.clone());
            detail_manifest.push(manifest);
            slot_li.push(None);
          }
        }
      }
    }
    if !detail_pos.is_empty() {
      let mut detail_row = Vec::with_capacity(detail_field.len());
      for chunk in detail_field.chunks(BATCH) {
        let row_li: Vec<Option<Detail>> = self.client.hmget::<Detail, _>(&user_key, chunk).await?;
        if row_li.len() != chunk.len() {
          return Err(Error::Snapshot);
        }
        detail_row.extend(row_li);
      }
      for (pos, &idx) in detail_pos.iter().enumerate() {
        let manifest = detail_manifest.get(pos).ok_or(Error::Snapshot)?;
        let detail = detail_row
          .get(pos)
          .cloned()
          .flatten()
          .ok_or(Error::Conflict)?
          .usage;
        let Some(row) = confirm_user_row(manifest.clone(), user, detail)? else {
          return Err(Error::Conflict);
        };
        slot_li[idx] = Some((detail_field[pos].clone(), row));
      }
    }
    let mut out = Vec::with_capacity(slot_li.len());
    for row in slot_li.into_iter().flatten() {
      out.push(row);
    }
    Ok((next, out))
  }
}
