//! Named Valkey databases use a unique physical namespace. The authenticated
//! organization remains the authority for quota, login and billing.
use std::time::Instant;

use anydb_base::{AuthCredential, DatabaseId, EngineKind, KeyspaceId, OrgId, TimeoutBudget};
use anydb_catalog::commit_mutation_li_at;
use anydb_kv::{GetReq, KvClient, MutationEntry, ReadMode};
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_org::{DbEngine, DbInstall, Error, InstallFuture, Result, TiKvOrgStore};
use anydb_valkey_store::{DbMapEntry, db_dir_key, db_map_decode, db_map_encode, db_map_key};

use crate::{auth::clause::parse_hash, error};

/// The directory allocates database IDs from the cluster-wide TSO. Keep the
/// top bit disjoint from bootstrap scopes, without packing the SELECT index.
pub(crate) const NAMED: u64 = 1 << 63;

pub(crate) fn namespace(db: DatabaseId) -> OrgId {
  OrgId::new(NAMED | db.get())
}

fn descriptor_key(scope: OrgId) -> Vec<u8> {
  let mut key = db_dir_key(scope);
  key.push(b'D');
  key
}

fn descriptor(job: &DbInstall) -> Vec<u8> {
  let mut value = Vec::with_capacity(32);
  for id in [
    job.reservation.org_id.get(),
    job.reservation.token,
    job.user_id.get(),
    job.role_id.get(),
  ] {
    value.extend_from_slice(&id.to_be_bytes());
  }
  value
}

/// Valkey adapter for the trusted directory listener.
pub struct ValkeyProvision<B> {
  client: B,
  keyspace: KeyspaceId,
}

impl<B> ValkeyProvision<B> {
  pub fn new(client: B, keyspace: KeyspaceId) -> Self {
    Self { client, keyspace }
  }
}

impl<B: KvClient + 'static> DbEngine for ValkeyProvision<B> {
  fn kind(&self) -> EngineKind {
    EngineKind::Valkey
  }

  fn keyspace_id(&self) -> u32 {
    self.keyspace.get()
  }

  fn credential(&self, verifier: &[u8]) -> Result<AuthCredential> {
    parse_hash(verifier)
      .map(AuthCredential::ValkeySha256)
      .map_err(|_| Error::InvalidReservation)
  }

  fn install<'a>(&'a self, job: &'a DbInstall, budget: TimeoutBudget) -> InstallFuture<'a> {
    Box::pin(async move {
      if job.reservation.engine != EngineKind::Valkey || !(1..NAMED).contains(&job.db_id.get()) {
        return Err(Error::InvalidReservation);
      }
      let scope = namespace(job.db_id);
      let key = descriptor_key(scope);
      let zero = db_map_key(scope, 0);
      let value = descriptor(job);
      let ts = self.client.tso().await?;
      let row_li = self
        .client
        .get(GetReq {
          key_li: vec![key.clone(), zero.clone()],
          ts,
          mode: ReadMode::Leader,
          budget,
          now: Instant::now(),
          request_source: Some("internal_valkey_install".into()),
        })
        .await?;
      match row_li.as_slice() {
        [Some(stored), Some(raw)] if stored == &value => {
          db_map_decode(0, Some(raw)).map_err(|_| Error::CorruptValue)?;
          return Ok(());
        }
        [None, None] if !job.ready => {}
        _ => return Err(Error::Retired),
      }
      let mutation_li = vec![
        MutationEntry::put(&key, &value).with_assertion(Assertion::NotExist),
        MutationEntry::put(&zero, &db_map_encode(DbMapEntry::identity(0)))
          .with_assertion(Assertion::NotExist),
      ];
      // A concurrent installation is retried by the directory with the
      // original reservation and credentials.
      commit_mutation_li_at(
        &self.client,
        ts,
        mutation_li,
        &key,
        budget,
        "internal_valkey_install",
      )
      .await?;
      Ok(())
    })
  }
}

/// Match the durable owner before admitting a login to the data namespace.
pub(crate) async fn verify_login<B: KvClient>(
  client: &B,
  identity: &mut anydb_engine_spi::SessionIdentity,
  budget: TimeoutBudget,
) -> error::Result<bool> {
  let Some(user) = identity.user_id else {
    return Ok(false);
  };
  let ts = client.tso().await?;
  let row_li = client
    .get(GetReq {
      key_li: vec![descriptor_key(namespace(identity.db_id))],
      ts,
      mode: ReadMode::Leader,
      budget,
      now: Instant::now(),
      request_source: Some("internal_valkey_login".into()),
    })
    .await?;
  let [Some(raw)] = row_li.as_slice() else {
    return Ok(false);
  };
  if raw.len() != 32
    || raw.get(..8) != Some(identity.org_id.get().to_be_bytes().as_slice())
    || raw.get(16..24) != Some(user.get().to_be_bytes().as_slice())
    || raw.get(24..32) != Some(identity.role_id.get().to_be_bytes().as_slice())
  {
    return Ok(false);
  }
  identity.db_name = format!("db_{}", identity.db_id.get()).into();
  Ok(true)
}

/// Verifies one directory-bound login against its current data namespace.
///
/// A dedicated default login keeps the three-way owner check of
/// [`verify_login`]. An ordinary member proves its identity with an explicit
/// live grant and the current provision generation of the target resource, so
/// a grant of another user or a retired/recreated generation can never open
/// the data namespace.
pub(crate) async fn verify_bound_login<D: KvClient, C: KvClient>(
  client: &D,
  control: &TiKvOrgStore<C>,
  dedicated_db_id: Option<DatabaseId>,
  identity: &mut anydb_engine_spi::SessionIdentity,
  budget: TimeoutBudget,
) -> error::Result<bool> {
  if dedicated_db_id == Some(identity.db_id) {
    return verify_login(client, identity, budget).await;
  }
  verify_grant_login(client, control, identity, budget).await
}

/// Verifies an ordinary member against its explicit grant and live generation.
async fn verify_grant_login<D: KvClient, C: KvClient>(
  client: &D,
  control: &TiKvOrgStore<C>,
  identity: &mut anydb_engine_spi::SessionIdentity,
  budget: TimeoutBudget,
) -> error::Result<bool> {
  let Some(user) = identity.user_id else {
    return Ok(false);
  };
  if identity.engine != EngineKind::Valkey {
    return Ok(false);
  }
  let resource = control
    .get_db_resource(identity.org_id, identity.db_id, budget)
    .await
    .map_err(|err| error::Error::Base(err.to_base()))?;
  let Some(resource) = resource else {
    return Ok(false);
  };
  if resource.is_retired() || resource.engine != EngineKind::Valkey {
    return Ok(false);
  }
  let grant_li = control
    .list_user_grant_li(identity.org_id, user, budget)
    .await
    .map_err(|err| error::Error::Base(err.to_base()))?;
  if grant_li.binary_search(&identity.db_id).is_err() {
    return Ok(false);
  }
  let ts = client.tso().await?;
  let row_li = client
    .get(GetReq {
      key_li: vec![descriptor_key(namespace(identity.db_id))],
      ts,
      mode: ReadMode::Leader,
      budget,
      now: Instant::now(),
      request_source: Some("internal_valkey_login".into()),
    })
    .await?;
  let [Some(raw)] = row_li.as_slice() else {
    return Ok(false);
  };
  if raw.len() != 32
    || raw.get(..8) != Some(identity.org_id.get().to_be_bytes().as_slice())
    || raw.get(8..16) != Some(resource.generation.to_be_bytes().as_slice())
  {
    return Ok(false);
  }
  identity.db_name = format!("db_{}", identity.db_id.get()).into();
  Ok(true)
}
