use std::{slice::from_ref, sync::LazyLock};

use hio::buf::LocalBuf;
use hivk::{Client, Exec, FromVal, JsonVal, Pipe, Script, ToArg};

use super::{
  BATCH,
  model::{Detail, Manifest, Scope, Usage, detail_needs_update},
};
use crate::{
  DbReceipt, DirectoryExt,
  error::{Error, Result},
};

// Standard Valkey executes the comparison and replacement atomically.
// AnyDB commits script subcommands separately. Use one publisher per database.
static PUBLISH: LazyLock<Script> = LazyLock::new(|| {
  Script::new(
    r#"
local old = redis.call('HGET', KEYS[1], ARGV[1])
-- HGET returns false for a missing field. Empty bytes are not a valid snapshot.
local expected = ARGV[2] ~= '' and ARGV[2]
if old ~= expected then return 0 end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[3])
return 1
"#,
  )
});

/// A database receipt authenticated against the trusted resource directory.
/// Construct only through [`VerifiedDb::resolve`] so publishers cannot prove a
/// caller-provided receipt with other caller-provided fields.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedDb {
  receipt: DbReceipt,
}

impl VerifiedDb {
  /// Resolve the source binding and published receipt, then check the request.
  pub async fn resolve<D: DirectoryExt>(directory: &D, request: &DbReceipt) -> Result<Self> {
    if request.source == 0 {
      return Err(Error::Order);
    }
    request.check()?;
    let org = directory
      .get_org(request.source, request.binding)
      .await?
      .ok_or(Error::Order)?;
    let receipt = directory
      .get_db(
        request.source,
        request.binding,
        request.namespace,
        request.ticket,
      )
      .await?
      .ok_or(Error::Order)?;
    receipt.check()?;
    if org == 0
      || receipt.org != org
      || receipt.source != request.source
      || receipt.binding != request.binding
      || receipt.namespace != request.namespace
      || receipt.ticket != request.ticket
      || receipt.org != request.org
      || receipt.db != request.db
      || receipt.user != request.user
      || receipt.role != request.role
      || receipt.engine != request.engine
      || receipt.login != request.login
      || receipt.org_name != request.org_name
    {
      return Err(Error::Order);
    }
    Ok(Self { receipt })
  }

  pub const fn receipt(&self) -> &DbReceipt {
    &self.receipt
  }
}

pub trait UsageExt {
  /// Register a directory-verified database as pending with its explicit source.
  fn publish_pending(&self, db: &VerifiedDb, month: u32) -> impl Future<Output = Result<bool>>;
  /// Publish a sorted, complete set of user readings under one database watermark.
  /// One trusted publisher owns a database. Retry a failed batch before advancing.
  fn publish_database(
    &self,
    db: &VerifiedDb,
    month: u32,
    share_li: &[(u64, Usage)],
  ) -> impl Future<Output = Result<bool>>;
}

impl UsageExt for Client {
  /// Register a database as pending with None. Never overwrite published data.
  /// Returns false for duplicate snapshots with the same source.
  async fn publish_pending(&self, db: &VerifiedDb, month: u32) -> Result<bool> {
    let receipt = db.receipt();
    let scope = Scope { month, user: None };
    let query = scope.query(&receipt.engine, receipt.db);
    let (key, field) = query.address(receipt.org)?;
    let value = JsonVal::encode(&Manifest {
      name: receipt.name.clone(),
      usage: None,
      user_li: Vec::new(),
      source: receipt.source,
      revision: 0,
    })?;
    if let Some(raw) = self.hget::<LocalBuf>(&key, &field).await? {
      let prior = Manifest::decode(&raw)?;
      prior.check(month)?;
      if prior.source != receipt.source {
        return Err(Error::Conflict);
      }
      if prior.usage.is_none() && prior.name != receipt.name {
        let renamed = Manifest {
          name: receipt.name.clone(),
          usage: None,
          user_li: Vec::new(),
          source: receipt.source,
          revision: prior.revision + 1,
        };
        if !replace(self, &key, field, Some(raw), &JsonVal::encode(&renamed)?).await? {
          return Err(Error::Conflict);
        }
        return Ok(true);
      }
      return Ok(false);
    }
    Ok(self.hset_nx(key, field, value).await?)
  }

  async fn publish_database(
    &self,
    db: &VerifiedDb,
    month: u32,
    share_li: &[(u64, Usage)],
  ) -> Result<bool> {
    let receipt = db.receipt();
    if share_li.windows(2).any(|w| w[0].0 >= w[1].0)
      || share_li
        .binary_search_by_key(&receipt.user, |v| v.0)
        .is_err()
    {
      return Err(Error::Snapshot);
    }
    let total = Usage::from_shares(share_li.iter().map(|(_, u)| u))?;
    if total.gap.rejects_zero() && total.storage_byte == 0 && total.storage_byte_day == 0 {
      return Err(Error::Snapshot);
    }
    if share_li.iter().any(|(_, usage)| {
      usage.gap.rejects_zero() && usage.storage_byte == 0 && usage.storage_byte_day == 0
    }) {
      return Err(Error::Snapshot);
    }
    total.check_month(month)?;
    let scope = Scope { month, user: None };
    let query = scope.query(&receipt.engine, receipt.db);
    let (key, field) = query.address(receipt.org)?;
    let old = self.hget::<LocalBuf>(&key, &field).await?;
    let mut manifest = Manifest {
      name: receipt.name.clone(),
      usage: Some(total),
      user_li: share_li.iter().map(|v| v.0).collect(),
      source: receipt.source,
      revision: 0,
    };
    let mut sealed = false;
    if let Some(raw) = &old {
      let prior = Manifest::decode(raw)?;
      prior.check(month)?;
      if prior.source != receipt.source {
        return Err(Error::Conflict);
      }
      manifest.revision = prior.revision + 1;
      if let Some(prev) = prior.usage {
        if prev.as_of_ms > total.as_of_ms {
          return Ok(false);
        }
        // Monthly cumulative membership can only grow.
        let mut incoming = manifest.user_li.iter();
        if prior.user_li.is_empty()
          || !prior
            .user_li
            .iter()
            .all(|id| incoming.any(|next| next == id))
          || (prev.as_of_ms == total.as_of_ms && prior.user_li.len() != manifest.user_li.len())
        {
          return Err(Error::Conflict);
        }
        if prev.as_of_ms == total.as_of_ms {
          if total != prev {
            return Err(Error::Conflict);
          }
          if prior.name != receipt.name {
            // A month stamped at its closing boundary keeps the closing name.
            if prev.closes_month(month)? {
              return Ok(false);
            }
            // Pure rename: commit only the database manifest. Details carry
            // no display name and keep their readings and membership intact.
            let renamed = Manifest {
              name: receipt.name.clone(),
              usage: Some(total),
              user_li: prior.user_li.clone(),
              source: prior.source,
              revision: prior.revision + 1,
            };
            if !replace(self, &key, field, old.clone(), &JsonVal::encode(&renamed)?).await? {
              return Err(Error::Conflict);
            }
            return Ok(true);
          }
          manifest = prior.clone();
          sealed = true;
        } else if total.cpu_us < prev.cpu_us || total.storage_byte_day < prev.storage_byte_day {
          return Err(Error::Regression);
        }
      }
    }
    // Fetch prior bytes in bounded pipelines. Write only changed fields.
    let mut pending = Vec::new();
    for chunk in share_li.chunks(BATCH) {
      let mut pipe = Pipe::with_cap(chunk.len());
      let mut key_li = Vec::with_capacity(chunk.len());
      for &(id, _) in chunk {
        let user_key = Scope {
          user: Some(id),
          ..scope
        }
        .key(receipt.org)?;
        pipe.hget(&user_key, field);
        key_li.push(user_key);
      }
      let reply = pipe.raw(self).await?;
      if reply.len() != chunk.len() {
        return Err(Error::Snapshot);
      }
      for ((key, (_, usage)), value) in key_li.into_iter().zip(chunk).zip(reply) {
        let raw = Option::<LocalBuf>::from_val(value)?;
        if let Some(bytes) = &raw {
          let prior = Detail::decode(bytes)?.usage;
          if prior.as_of_ms > total.as_of_ms {
            return Err(Error::Conflict);
          }
          if !detail_needs_update(prior, *usage)? {
            continue;
          }
        }
        if sealed {
          return Err(Error::Conflict);
        }
        pending.push((key, raw, *usage));
      }
    }
    if sealed {
      return Ok(false);
    }
    for (key, expected, usage) in pending {
      let detail = Detail { usage };
      if !replace(self, &key, field, expected, &JsonVal::encode(&detail)?).await? {
        return Err(Error::Conflict);
      }
    }
    if !replace(self, &key, field, old, &JsonVal::encode(&manifest)?).await? {
      return Err(Error::Conflict);
    }
    Ok(true)
  }
}

pub(crate) async fn replace(
  client: &Client,
  key: &str,
  field: impl ToArg,
  old: Option<LocalBuf>,
  value: impl ToArg,
) -> Result<bool> {
  let changed: i64 = PUBLISH
    .exec(
      client,
      from_ref(&key),
      (field, old.unwrap_or_default(), value),
    )
    .await?;
  Ok(changed == 1)
}
