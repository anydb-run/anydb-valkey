use std::{result::Result as StdResult, slice::from_ref, str::from_utf8};

use anydb_admin_proto::{
  bill::{bill_key, parse_view_key as parse_bill_view_key, payment_key},
  parse_nonzero_u32, parse_nonzero_u64, parse_u64,
  usage::UsageAddr,
  usage_key,
};
use anydb_base::OrgId;
use anydb_kv::{GcPd, KvClient};
use anydb_org::TiKvOrgStore;
use anydb_valkey_proto::{put_err_code, put_err_msg};
use hio::r#trait::RemoteWake;
use hio_buf::LocalBufMut;

use super::{
  ManagementIdentity,
  bill::put_bill_error,
  directory::{db_json, default_user_of, org_json},
  usage::{UsageCtx, put_usage_error, valid_field},
};
use crate::{ValkeyServer, ValkeySession, error::Result, reply::ReplySink};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum ViewKey {
  Org,
  Db(u64),
  User(u64),
  DbUser(u64),
  UserDb(u64),
  Usage {
    org: u64,
    month: u32,
    user: Option<u64>,
  },
  Bill {
    org: u64,
    month: u32,
  },
  Payment {
    org: u64,
    month: u32,
  },
}

pub(super) fn parse_view_key(
  raw: &[u8],
  identity: &ManagementIdentity,
  for_scan: bool,
) -> StdResult<ViewKey, ()> {
  let Ok(key) = from_utf8(raw) else {
    return Err(());
  };
  if key == "org" {
    return Ok(ViewKey::Org);
  }
  if key == "db" || key == "user" {
    return Ok(if key == "db" {
      ViewKey::Db(0)
    } else {
      ViewKey::User(0)
    });
  }
  if let Some(rest) = key.strip_prefix("db:") {
    let mut parts = rest.split(':');
    match (parts.next(), parts.next(), parts.next(), parts.next()) {
      (Some(id), Some("user"), None, None) if for_scan => {
        return parse_nonzero_u64(id.as_bytes())
          .map(ViewKey::DbUser)
          .ok_or(());
      }
      _ => return Err(()),
    }
  }
  if let Some(rest) = key.strip_prefix("user:") {
    let mut parts = rest.split(':');
    match (parts.next(), parts.next(), parts.next(), parts.next()) {
      (Some(id), Some("db"), None, None) if for_scan => {
        return parse_nonzero_u64(id.as_bytes())
          .map(ViewKey::UserDb)
          .ok_or(());
      }
      _ => return Err(()),
    }
  }
  if let Some(rest) = key.strip_prefix("usage:") {
    let parts: Vec<&str> = rest.split(':').collect();
    let addr = match parts.as_slice() {
      [month] if !identity.platform => {
        let month = parse_nonzero_u32(month.as_bytes()).ok_or(())?;
        UsageAddr {
          org: identity.org_id.get(),
          month,
          user: None,
        }
      }
      [org, month] if identity.platform => UsageAddr {
        org: parse_u64(org.as_bytes()).ok_or(())?,
        month: parse_nonzero_u32(month.as_bytes()).ok_or(())?,
        user: None,
      },
      [month, "user", user] if !identity.platform => UsageAddr {
        org: identity.org_id.get(),
        month: parse_nonzero_u32(month.as_bytes()).ok_or(())?,
        user: Some(parse_u64(user.as_bytes()).ok_or(())?),
      },
      [org, month, "user", user] if identity.platform => UsageAddr {
        org: parse_u64(org.as_bytes()).ok_or(())?,
        month: parse_nonzero_u32(month.as_bytes()).ok_or(())?,
        user: Some(parse_u64(user.as_bytes()).ok_or(())?),
      },
      _ => return Err(()),
    };
    let physical = usage_key(addr.org, addr.month, addr.user).ok_or(())?;
    let canonical = if identity.platform {
      physical
    } else {
      match addr.user {
        Some(user) => format!("usage:{:06}:user:{user}", addr.month),
        None => format!("usage:{:06}", addr.month),
      }
    };
    if canonical != key {
      return Err(());
    }
    return Ok(ViewKey::Usage {
      org: addr.org,
      month: addr.month,
      user: addr.user,
    });
  }
  let org = (!identity.platform).then(|| identity.org_id.get());
  if let Some(addr) = parse_bill_view_key("bill", key, org) {
    return Ok(ViewKey::Bill {
      org: addr.org,
      month: addr.month,
    });
  }
  if let Some(addr) = parse_bill_view_key("payment", key, org) {
    return Ok(ViewKey::Payment {
      org: addr.org,
      month: addr.month,
    });
  }
  Err(())
}

/// Request parts of one management `HGET`/`HMGET` view read.
pub(super) struct ManagementGetReq<'a> {
  pub(super) session: &'a mut ValkeySession,
  pub(super) identity: &'a ManagementIdentity,
  pub(super) view: &'a ViewKey,
  pub(super) name: &'a [u8],
  pub(super) args: &'a [Vec<u8>],
  pub(super) out: &'a mut LocalBufMut,
}

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  pub(super) async fn serve_management_get(&self, req: ManagementGetReq<'_>) -> Result<()> {
    let ManagementGetReq {
      session,
      identity,
      view,
      name,
      args,
      out,
    } = req;
    let fields = if name.eq_ignore_ascii_case(b"HGET") {
      let [_, field] = args else {
        put_err_msg(out, b"wrong number of arguments for 'hget' command")?;
        return Ok(());
      };
      from_ref(field)
    } else {
      let Some((_, fields)) = args.split_first() else {
        put_err_msg(out, b"wrong number of arguments for 'hmget' command")?;
        return Ok(());
      };
      if fields.is_empty() {
        put_err_msg(out, b"wrong number of arguments for 'hmget' command")?;
        return Ok(());
      }
      fields
    };
    let store = TiKvOrgStore::new(self.control_client().clone());
    let budget = Self::statement_budget(session);
    let mut rows = Vec::with_capacity(fields.len());
    for field in fields {
      let row = match view {
        ViewKey::Usage { org, month, user } => {
          let Some(physical) = usage_key(*org, *month, *user) else {
            put_err_msg(out, b"invalid usage query")?;
            return Ok(());
          };
          let field_li = from_ref(field);
          if !valid_field(field) {
            put_err_code(out, b"NOPERM", b"invalid usage field")?;
            return Ok(());
          }
          let ctx = UsageCtx { org: *org };
          match self
            .read_usage_fields(ctx, physical.as_bytes(), field_li)
            .await
          {
            Ok(mut row_li) => row_li.pop().flatten(),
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
          let ctx = UsageCtx { org: *org };
          match self
            .read_bill_fields(ctx, physical.as_bytes(), from_ref(field))
            .await
          {
            Ok(mut row_li) => row_li.pop().flatten(),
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
          let ctx = UsageCtx { org: *org };
          match self
            .read_payment_fields(ctx, physical.as_bytes(), from_ref(field))
            .await
          {
            Ok(mut row_li) => row_li.pop().flatten(),
            Err(err) => {
              put_bill_error(out, err)?;
              return Ok(());
            }
          }
        }
        ViewKey::Org => {
          let Some(org_id) = parse_nonzero_u64(field) else {
            put_err_msg(out, b"invalid organization id")?;
            return Ok(());
          };
          if !identity.platform && org_id != identity.org_id.get() {
            put_err_code(out, b"NOPERM", b"organization view is outside this login")?;
            return Ok(());
          }
          match store.get_org(OrgId::new(org_id), budget).await {
            Ok(Some(meta)) => Some(org_json(meta.name.as_str(), meta.suspended)),
            Ok(None) if identity.platform => None,
            Ok(None) => {
              put_err_code(out, b"NOPERM", b"organization view is outside this login")?;
              return Ok(());
            }
            Err(_) => {
              put_err_msg(out, b"organization directory unavailable")?;
              return Ok(());
            }
          }
        }
        ViewKey::Db(_) => {
          let Some(db_id) = parse_nonzero_u64(field) else {
            put_err_msg(out, b"invalid database id")?;
            return Ok(());
          };
          match self.find_db_view(&store, identity, db_id, budget).await {
            Ok(Some(entry)) => {
              let Ok(users) = store.list_user_li(entry.resource.org_id, budget).await else {
                put_err_msg(out, b"user directory unavailable")?;
                return Ok(());
              };
              let default_user = default_user_of(&users, db_id);
              Some(db_json(&entry, default_user))
            }
            Ok(None) if identity.platform => None,
            Ok(None) => {
              put_err_code(out, b"NOPERM", b"database view is outside this login")?;
              return Ok(());
            }
            Err(_) => {
              put_err_msg(out, b"database directory unavailable")?;
              return Ok(());
            }
          }
        }
        ViewKey::User(_) => {
          let Some(user_id) = parse_nonzero_u64(field) else {
            put_err_msg(out, b"invalid user id")?;
            return Ok(());
          };
          match self.find_user_view(&store, identity, user_id, budget).await {
            Ok(Some(row)) => Some(row),
            Ok(None) if identity.platform => None,
            Ok(None) => {
              put_err_code(out, b"NOPERM", b"user view is outside this login")?;
              return Ok(());
            }
            Err(_) => {
              put_err_msg(out, b"user directory unavailable")?;
              return Ok(());
            }
          }
        }
        ViewKey::DbUser(_) | ViewKey::UserDb(_) => {
          put_err_code(out, b"NOPERM", b"grant index requires HSCAN")?;
          return Ok(());
        }
      };
      rows.push(row);
    }
    let mut sink = ReplySink::wire(out, session.version);
    if name.eq_ignore_ascii_case(b"HGET") {
      sink.bulk(rows.first().and_then(|row| row.as_deref()))?;
    } else {
      sink.array_len(rows.len())?;
      for row in &rows {
        sink.bulk(row.as_deref())?;
      }
    }
    sink.end()?;
    Ok(())
  }
}
