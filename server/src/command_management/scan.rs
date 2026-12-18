use std::result::Result as StdResult;

use anydb_admin_proto::{
  bill::{bill_key, payment_key},
  parse_nonzero_u64, usage_key,
};
use anydb_base::{DatabaseId, UserId};
use anydb_kv::{GcPd, KvClient};
use anydb_org::{DbResourceVisibility, Error as OrgError, TiKvOrgStore};
use anydb_valkey_proto::{put_err_code, put_err_msg};
use anydb_valkey_store::{HScanCfg, HScanCursor};
use hio::r#trait::RemoteWake;
use hio_buf::LocalBufMut;

use super::{
  BytePage, ManagementIdentity,
  bill::put_bill_error,
  cursor::{decode_cursor, encode_cursor},
  directory::{db_json, default_user_of, org_json, page_rows, user_json_from_record},
  usage::{UsageCtx, UsageScanReq, put_usage_error},
  view::ViewKey,
};
use crate::{ValkeyServer, ValkeySession, error::Result, reply::ReplySink};

fn parse_after_id(after: &[u8]) -> StdResult<u64, ()> {
  if after.is_empty() {
    Ok(0)
  } else {
    parse_nonzero_u64(after).ok_or(())
  }
}

pub(super) fn hscan_cursor(after: Vec<u8>) -> HScanCursor {
  if after.is_empty() {
    HScanCursor::start()
  } else {
    HScanCursor { field: Some(after) }
  }
}

pub(super) fn hscan_cfg(count: usize) -> HScanCfg {
  HScanCfg {
    count,
    ..HScanCfg::default()
  }
}

pub(super) fn next_hscan_cursor(
  identity: &ManagementIdentity,
  query: &str,
  next_field: Option<String>,
) -> Vec<u8> {
  match next_field {
    Some(field) => encode_cursor(identity, query, field.as_bytes()),
    None => b"0".to_vec(),
  }
}

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  pub(super) async fn serve_management_scan(
    &self,
    session: &mut ValkeySession,
    identity: &ManagementIdentity,
    view: &ViewKey,
    args: &[Vec<u8>],
    out: &mut LocalBufMut,
  ) -> Result<()> {
    let [_key, raw_cursor, option_li @ ..] = args else {
      put_err_msg(out, b"wrong number of arguments for 'hscan' command")?;
      return Ok(());
    };
    let mut count = 64_usize;
    let mut no_value = false;
    let mut idx = 0;
    while let Some(option) = option_li.get(idx) {
      if option.eq_ignore_ascii_case(b"COUNT") {
        let Some(value) = option_li
          .get(idx + 1)
          .and_then(|raw| parse_nonzero_u64(raw))
          .and_then(|value| usize::try_from(value).ok())
        else {
          put_err_msg(out, b"invalid scan count")?;
          return Ok(());
        };
        count = value.min(1024);
        idx += 2;
      } else if option.eq_ignore_ascii_case(b"NOVALUES") {
        no_value = true;
        idx += 1;
      } else {
        put_err_code(
          out,
          b"NOPERM",
          b"management scans do not accept wildcard options",
        )?;
        return Ok(());
      }
    }
    let store = TiKvOrgStore::new(self.control_client().clone());
    let budget = Self::statement_budget(session);
    let (next, rows) = match view {
      ViewKey::Usage { org, month, user } => {
        let Some(physical) = usage_key(*org, *month, *user) else {
          put_err_msg(out, b"invalid usage query")?;
          return Ok(());
        };
        let query = format!("usage:{physical}");
        let after = match decode_cursor(raw_cursor, identity, &query) {
          Some(after) => after,
          None => {
            put_err_msg(out, b"invalid or stale management cursor")?;
            return Ok(());
          }
        };
        let ctx = UsageCtx { org: *org };
        let cursor = hscan_cursor(after);
        let cfg = hscan_cfg(count);
        match self
          .scan_usage_fields(UsageScanReq {
            ctx,
            key: physical.as_bytes(),
            cursor: &cursor,
            cfg: &cfg,
            no_value,
            user_view: user.is_some(),
          })
          .await
        {
          Ok((next_field, value_li)) => (next_hscan_cursor(identity, &query, next_field), value_li),
          Err(err) => {
            put_usage_error(out, err)?;
            return Ok(());
          }
        }
      }
      ViewKey::Bill { org, month } => {
        let Some(physical) = bill_key(*org, *month) else {
          put_err_msg(out, b"invalid bill query")?;
          return Ok(());
        };
        let query = format!("bill:{physical}");
        let after = match decode_cursor(raw_cursor, identity, &query) {
          Some(after) => after,
          None => {
            put_err_msg(out, b"invalid or stale management cursor")?;
            return Ok(());
          }
        };
        let ctx = UsageCtx { org: *org };
        let cursor = hscan_cursor(after);
        let cfg = hscan_cfg(count);
        match self
          .scan_bill_fields(ctx, physical.as_bytes(), &cursor, &cfg, no_value)
          .await
        {
          Ok((next_field, value_li)) => (next_hscan_cursor(identity, &query, next_field), value_li),
          Err(err) => {
            put_bill_error(out, err)?;
            return Ok(());
          }
        }
      }
      ViewKey::Payment { org, month } => {
        let Some(physical) = payment_key(*org, *month) else {
          put_err_msg(out, b"invalid payment query")?;
          return Ok(());
        };
        let query = format!("payment:{physical}");
        let after = match decode_cursor(raw_cursor, identity, &query) {
          Some(after) => after,
          None => {
            put_err_msg(out, b"invalid or stale management cursor")?;
            return Ok(());
          }
        };
        let ctx = UsageCtx { org: *org };
        let cursor = hscan_cursor(after);
        let cfg = hscan_cfg(count);
        match self
          .scan_payment_fields(ctx, physical.as_bytes(), &cursor, &cfg, no_value)
          .await
        {
          Ok((next_field, value_li)) => (next_hscan_cursor(identity, &query, next_field), value_li),
          Err(err) => {
            put_bill_error(out, err)?;
            return Ok(());
          }
        }
      }
      ViewKey::Org => {
        let query = "org";
        let after = match decode_cursor(raw_cursor, identity, query) {
          Some(after) => after,
          None => {
            put_err_msg(out, b"invalid or stale management cursor")?;
            return Ok(());
          }
        };
        let Ok(after_id) = parse_after_id(&after) else {
          put_err_msg(out, b"invalid or stale management cursor")?;
          return Ok(());
        };
        let mut org_li = if identity.platform {
          match store.list_org_li(budget).await {
            Ok(list) => list,
            Err(_) => {
              put_err_msg(out, b"organization directory unavailable")?;
              return Ok(());
            }
          }
        } else {
          match store.get_org(identity.org_id, budget).await {
            Ok(meta) => meta.into_iter().collect(),
            Err(_) => {
              put_err_msg(out, b"organization directory unavailable")?;
              return Ok(());
            }
          }
        };
        org_li.sort_unstable_by_key(|meta| meta.org_id.get());
        let mut page: BytePage = Vec::new();
        let mut next = Vec::new();
        for meta in org_li {
          if meta.org_id.get() <= after_id {
            continue;
          }
          if page.len() >= count {
            next = page
              .last()
              .map(|(field, _)| field.clone())
              .unwrap_or_default();
            break;
          }
          page.push((
            meta.org_id.get().to_string().into_bytes(),
            org_json(meta.name.as_str(), meta.suspended),
          ));
        }
        let next = if next.is_empty() {
          b"0".to_vec()
        } else {
          encode_cursor(identity, query, &next)
        };
        let value_li = page_rows(page, no_value);
        (next, value_li)
      }
      ViewKey::DbUser(db_id) => {
        let query = format!("db:{db_id}:user");
        let after = match decode_cursor(raw_cursor, identity, &query) {
          Some(after) => after,
          None => {
            put_err_msg(out, b"invalid or stale management cursor")?;
            return Ok(());
          }
        };
        let Ok(after_id) = parse_after_id(&after) else {
          put_err_msg(out, b"invalid or stale management cursor")?;
          return Ok(());
        };
        let org = match self.resolve_db_org(&store, identity, *db_id, budget).await {
          Ok(org) => org,
          Err(OrgError::UnknownOrg) => {
            put_err_code(out, b"NOPERM", b"database view is outside this login")?;
            return Ok(());
          }
          Err(_) => {
            put_err_msg(out, b"database directory unavailable")?;
            return Ok(());
          }
        };
        let Ok(roles) = store.list_role_li(org, budget).await else {
          put_err_msg(out, b"user directory unavailable")?;
          return Ok(());
        };
        let Ok(users) = store.list_user_li(org, budget).await else {
          put_err_msg(out, b"user directory unavailable")?;
          return Ok(());
        };
        let Ok(meta) = store.get_org(org, budget).await else {
          put_err_msg(out, b"organization directory unavailable")?;
          return Ok(());
        };
        let Ok(now_us) = store.tso_us().await else {
          put_err_msg(out, b"user directory unavailable")?;
          return Ok(());
        };
        let Ok(grant_li) = store
          .list_db_grant_li(org, DatabaseId::new(*db_id), budget)
          .await
        else {
          put_err_msg(out, b"database directory unavailable")?;
          return Ok(());
        };
        let mut user_li: Vec<u64> = grant_li.into_iter().map(|id| id.get()).collect();
        user_li.extend(
          users
            .iter()
            .filter(|user| user.dedicated_db_id == Some(DatabaseId::new(*db_id)))
            .map(|user| user.user_id.get()),
        );
        user_li.sort_unstable();
        user_li.dedup();
        let mut page: BytePage = Vec::new();
        let mut next = Vec::new();
        for uid in user_li {
          if uid <= after_id {
            continue;
          }
          if page.len() >= count {
            next = page
              .last()
              .map(|(field, _)| field.clone())
              .unwrap_or_default();
            break;
          }
          let Some(user) = users.iter().find(|user| user.user_id.get() == uid) else {
            continue;
          };
          let row = user_json_from_record(user, &roles, meta.as_ref(), now_us);
          page.push((uid.to_string().into_bytes(), row));
        }
        let next = if next.is_empty() {
          b"0".to_vec()
        } else {
          encode_cursor(identity, &query, &next)
        };
        (next, page_rows(page, no_value))
      }
      ViewKey::UserDb(user_id) => {
        let query = format!("user:{user_id}:db");
        let after = match decode_cursor(raw_cursor, identity, &query) {
          Some(after) => after,
          None => {
            put_err_msg(out, b"invalid or stale management cursor")?;
            return Ok(());
          }
        };
        let Ok(after_id) = parse_after_id(&after) else {
          put_err_msg(out, b"invalid or stale management cursor")?;
          return Ok(());
        };
        let org = match self
          .resolve_user_org(&store, identity, *user_id, budget)
          .await
        {
          Ok(org) => org,
          Err(OrgError::UnknownOrg) => {
            put_err_code(out, b"NOPERM", b"user view is outside this login")?;
            return Ok(());
          }
          Err(_) => {
            put_err_msg(out, b"user directory unavailable")?;
            return Ok(());
          }
        };
        let Ok(users) = store.list_user_li(org, budget).await else {
          put_err_msg(out, b"user directory unavailable")?;
          return Ok(());
        };
        let user = match store.get_user(org, UserId::new(*user_id), budget).await {
          Ok(Some(user)) => user,
          Ok(None) => {
            put_err_code(out, b"NOPERM", b"user view is outside this login")?;
            return Ok(());
          }
          Err(_) => {
            put_err_msg(out, b"user directory unavailable")?;
            return Ok(());
          }
        };
        let Ok(grant_li) = store
          .list_user_grant_li(org, UserId::new(*user_id), budget)
          .await
        else {
          put_err_msg(out, b"database directory unavailable")?;
          return Ok(());
        };
        let mut db_li: Vec<u64> = grant_li.into_iter().map(|id| id.get()).collect();
        if let Some(db_id) = user.dedicated_db_id {
          db_li.push(db_id.get());
        }
        db_li.sort_unstable();
        db_li.dedup();
        let mut page: BytePage = Vec::new();
        let mut next = Vec::new();
        for db_id in db_li {
          if db_id <= after_id {
            continue;
          }
          if page.len() >= count {
            next = page
              .last()
              .map(|(field, _)| field.clone())
              .unwrap_or_default();
            break;
          }
          let entry = match store
            .get_db_resource_entry(org, DatabaseId::new(db_id), budget)
            .await
          {
            Ok(Some(entry)) => entry,
            Ok(None) => continue,
            Err(_) => {
              put_err_msg(out, b"database directory unavailable")?;
              return Ok(());
            }
          };
          let default_user = default_user_of(&users, db_id);
          page.push((
            db_id.to_string().into_bytes(),
            db_json(&entry, default_user),
          ));
        }
        let next = if next.is_empty() {
          b"0".to_vec()
        } else {
          encode_cursor(identity, &query, &next)
        };
        (next, page_rows(page, no_value))
      }
      ViewKey::User(_) => {
        let query = "user";
        let after = match decode_cursor(raw_cursor, identity, query) {
          Some(after) => after,
          None => {
            put_err_msg(out, b"invalid or stale management cursor")?;
            return Ok(());
          }
        };
        let Ok(after_id) = parse_after_id(&after) else {
          put_err_msg(out, b"invalid or stale management cursor")?;
          return Ok(());
        };
        let org = identity.org_id;
        let users = match store.list_user_li(org, budget).await {
          Ok(users) => users,
          Err(_) => {
            put_err_msg(out, b"user directory unavailable")?;
            return Ok(());
          }
        };
        let roles = match store.list_role_li(org, budget).await {
          Ok(roles) => roles,
          Err(_) => {
            put_err_msg(out, b"user directory unavailable")?;
            return Ok(());
          }
        };
        let Ok(meta) = store.get_org(org, budget).await else {
          put_err_msg(out, b"organization directory unavailable")?;
          return Ok(());
        };
        let now_us = match store.tso_us().await {
          Ok(ts) => ts,
          Err(_) => {
            put_err_msg(out, b"user directory unavailable")?;
            return Ok(());
          }
        };
        let mut page: BytePage = Vec::new();
        let mut next = Vec::new();
        for user in users {
          if user.user_id.get() <= after_id {
            continue;
          }
          if page.len() >= count {
            next = page
              .last()
              .map(|(field, _)| field.clone())
              .unwrap_or_default();
            break;
          }
          let row = user_json_from_record(&user, &roles, meta.as_ref(), now_us);
          page.push((user.user_id.get().to_string().into_bytes(), row));
        }
        let next = if next.is_empty() {
          b"0".to_vec()
        } else {
          encode_cursor(identity, query, &next)
        };
        (next, page_rows(page, no_value))
      }
      ViewKey::Db(_) => {
        let query = "db";
        let after = match decode_cursor(raw_cursor, identity, query) {
          Some(after) => after,
          None => {
            put_err_msg(out, b"invalid or stale management cursor")?;
            return Ok(());
          }
        };
        let org = identity.org_id;
        let mut cursor = if after.is_empty() {
          None
        } else {
          match parse_nonzero_u64(&after) {
            Some(id) => Some(DatabaseId::new(id)),
            None => {
              put_err_msg(out, b"invalid or stale management cursor")?;
              return Ok(());
            }
          }
        };
        let want = count.saturating_add(1);
        let mut entries = Vec::new();
        loop {
          let remaining = want - entries.len();
          let limit = u32::try_from(remaining).unwrap_or(u32::MAX);
          let page = match store
            .list_db_resource_li(org, cursor, limit, DbResourceVisibility::All, budget)
            .await
          {
            Ok(page) => page,
            Err(_) => {
              put_err_msg(out, b"database directory unavailable")?;
              return Ok(());
            }
          };
          let returned = page.entry_li.len();
          entries.extend(page.entry_li);
          if entries.len() >= want {
            break;
          }
          let Some(next_after) = page.next_after else {
            break;
          };
          if returned == 0 || Some(next_after) == cursor {
            break;
          }
          cursor = Some(next_after);
        }
        let users = match store.list_user_li(org, budget).await {
          Ok(users) => users,
          Err(_) => {
            put_err_msg(out, b"user directory unavailable")?;
            return Ok(());
          }
        };
        let has_more = entries.len() > count;
        if has_more {
          entries.truncate(count);
        }
        let mut page: BytePage = Vec::with_capacity(entries.len());
        let mut next = Vec::new();
        for entry in &entries {
          let db_id = entry.resource.db_id.get();
          let default_user = default_user_of(&users, db_id);
          page.push((db_id.to_string().into_bytes(), db_json(entry, default_user)));
        }
        if has_more && let Some((field, _)) = page.last() {
          next = encode_cursor(identity, query, field);
        }
        let next = if next.is_empty() { b"0".to_vec() } else { next };
        (next, page_rows(page, no_value))
      }
    };
    let mut sink = ReplySink::wire(out, session.version);
    sink.array_len(2)?;
    sink.bulk(Some(&next))?;
    sink.array_len(rows.len())?;
    for row in &rows {
      sink.bulk(Some(row))?;
    }
    sink.end()?;
    sink.end()?;
    Ok(())
  }
}
