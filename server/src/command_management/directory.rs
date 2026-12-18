use std::result::Result as StdResult;

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, UserId};
use anydb_kv::{GcPd, KvClient};
use anydb_org::{
  DbResourceEntry, DbResourceState, Error as OrgError, OrgRole, TiKvOrgStore, UserRecord,
};
use hio::r#trait::RemoteWake;
use itoa::Buffer;

use super::{BytePage, ManagementIdentity, role_live};
use crate::ValkeyServer;

pub(super) fn push_json_string(text: &str, out: &mut String) {
  out.push('"');
  for ch in text.chars() {
    match ch {
      '"' => out.push_str("\\\""),
      '\\' => out.push_str("\\\\"),
      '\n' => out.push_str("\\n"),
      '\r' => out.push_str("\\r"),
      '\t' => out.push_str("\\t"),
      ch if ch.is_control() => out.push_str(&format!("\\u{:04x}", u32::from(ch))),
      ch => out.push(ch),
    }
  }
  out.push('"');
}

pub(super) fn org_json(name: &str, suspended: bool) -> Vec<u8> {
  let mut out = String::from("{\"name\":");
  push_json_string(name, &mut out);
  out.push_str(if suspended {
    ",\"status\":\"suspended\"}"
  } else {
    ",\"status\":\"active\"}"
  });
  out.into_bytes()
}

pub(super) fn db_state_text(state: DbResourceState) -> &'static str {
  match state {
    DbResourceState::Unpublished => "unpublished",
    DbResourceState::Published => "published",
    DbResourceState::Unavailable => "unavailable",
    DbResourceState::Retired => "retired",
  }
}

pub(super) fn db_json(entry: &DbResourceEntry, default_user: Option<u64>) -> Vec<u8> {
  let resource = &entry.resource;
  let mut out = String::from("{\"namespace\":");
  out.push_str(Buffer::new().format(resource.namespace));
  out.push_str(",\"engine\":");
  push_json_string(resource.engine.as_str(), &mut out);
  out.push_str(",\"name\":");
  push_json_string(resource.name.as_str(), &mut out);
  out.push_str(",\"status\":");
  push_json_string(db_state_text(entry.state), &mut out);
  out.push_str(",\"default_user\":");
  match default_user {
    Some(id) => out.push_str(Buffer::new().format(id)),
    None => out.push_str("null"),
  }
  out.push('}');
  out.into_bytes()
}

pub(super) fn user_json(name: &str, enabled: bool, effective: bool) -> Vec<u8> {
  let mut out = String::from("{\"name\":");
  push_json_string(name, &mut out);
  out.push_str(if enabled {
    ",\"enabled\":true,\"effective\":"
  } else {
    ",\"enabled\":false,\"effective\":"
  });
  out.push_str(if effective { "true}" } else { "false}" });
  out.into_bytes()
}

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  pub(super) async fn find_db_view<S: KvClient + Clone + 'static>(
    &self,
    store: &TiKvOrgStore<S>,
    identity: &ManagementIdentity,
    db_id: u64,
    budget: TimeoutBudget,
  ) -> StdResult<Option<DbResourceEntry>, OrgError> {
    let db = DatabaseId::new(db_id);
    let org = if identity.platform {
      let Some(org) = store.org_of_db(db, budget).await? else {
        return Ok(None);
      };
      org
    } else {
      identity.org_id
    };
    store.get_db_resource_entry(org, db, budget).await
  }

  pub(super) async fn resolve_db_org<S: KvClient + Clone + 'static>(
    &self,
    store: &TiKvOrgStore<S>,
    identity: &ManagementIdentity,
    db_id: u64,
    budget: TimeoutBudget,
  ) -> StdResult<OrgId, OrgError> {
    let db = DatabaseId::new(db_id);
    if identity.platform {
      store
        .org_of_db(db, budget)
        .await?
        .ok_or(OrgError::UnknownOrg)
    } else if store
      .get_db_resource(identity.org_id, db, budget)
      .await?
      .is_some()
    {
      Ok(identity.org_id)
    } else {
      Err(OrgError::UnknownOrg)
    }
  }

  pub(super) async fn find_user_view<S: KvClient + Clone + 'static>(
    &self,
    store: &TiKvOrgStore<S>,
    identity: &ManagementIdentity,
    user_id: u64,
    budget: TimeoutBudget,
  ) -> StdResult<Option<Vec<u8>>, OrgError> {
    let uid = UserId::new(user_id);
    let org = if identity.platform {
      let Some(org) = store.org_of_user(uid, budget).await? else {
        return Ok(None);
      };
      org
    } else {
      identity.org_id
    };
    let Some(user) = store.get_user(org, uid, budget).await? else {
      return Ok(None);
    };
    let roles = store.list_role_li(org, budget).await?;
    let meta = store.get_org(org, budget).await?;
    let now_us = store.tso_us().await?;
    Ok(Some(user_json_from_record(
      &user,
      &roles,
      meta.as_ref(),
      now_us,
    )))
  }

  pub(super) async fn resolve_user_org<S: KvClient + Clone + 'static>(
    &self,
    store: &TiKvOrgStore<S>,
    identity: &ManagementIdentity,
    user_id: u64,
    budget: TimeoutBudget,
  ) -> StdResult<OrgId, OrgError> {
    let uid = UserId::new(user_id);
    if identity.platform {
      store
        .org_of_user(uid, budget)
        .await?
        .ok_or(OrgError::UnknownOrg)
    } else if store
      .get_user(identity.org_id, uid, budget)
      .await?
      .is_some()
    {
      Ok(identity.org_id)
    } else {
      Err(OrgError::UnknownOrg)
    }
  }
}

pub(super) fn default_user_of(users: &[UserRecord], db_id: u64) -> Option<u64> {
  users
    .iter()
    .find(|user| user.dedicated_db_id == Some(DatabaseId::new(db_id)))
    .map(|user| user.user_id.get())
}

pub(super) fn user_json_from_record(
  user: &UserRecord,
  roles: &[OrgRole],
  meta: Option<&anydb_org::OrgMeta>,
  now_us: u64,
) -> Vec<u8> {
  let own: Vec<&OrgRole> = roles
    .iter()
    .filter(|role| role.user_id == Some(user.user_id))
    .collect();
  let enabled = !user.disabled && own.iter().any(|role| role.can_login);
  let effective = !user.disabled && own.iter().any(|role| role_live(role, meta, now_us));
  user_json(user.name.as_str(), enabled, effective)
}

pub(super) fn page_rows(page: BytePage, no_value: bool) -> Vec<Vec<u8>> {
  let mut out = Vec::with_capacity(page.len() * if no_value { 1 } else { 2 });
  for (field, value) in page {
    out.push(field);
    if !no_value {
      out.push(value);
    }
  }
  out
}
