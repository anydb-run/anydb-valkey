use std::sync::LazyLock;

use anydb_admin_proto::group::{
  ADD_MEMBER_SCRIPT, DEFAULT_GROUP, GROUP_KEY as GROUP, grant_key, user_key,
};
use hivk::{Client, Cmd, Exec, Pipe, Script};

use crate::error::{Error, Result};

const DEFAULT: [(u32, u32); 2] = [(DEFAULT_GROUP, 1_000), (2, 30_000)];

// Standard Valkey executes the authorization check and membership write in
// one atomic script. AnyDB's own management entry implements the same
// check-then-write transition inside a single store transaction.
static ADD_MEMBER: LazyLock<Script> = LazyLock::new(|| Script::new(ADD_MEMBER_SCRIPT));

// Read grants, selections and limits in one snapshot, even during revocation.
// Return raw strings to enforce the same integer rules as a direct HGET.
const POLICY: &str = r"
local groups = redis.call('SINTER', KEYS[2], KEYS[3])
if #groups == 0 then groups = {ARGV[1]} end
local limits = {}
for i, group in ipairs(groups) do
  if not string.match(group, '^[1-9][0-9]*$') or #group > 10 or tonumber(group) > 4294967295 then
    return redis.error_reply('invalid group ID')
  end
  limits[i] = redis.call('HGET', KEYS[1], group)
end
return limits
";

async fn group_cpu_ms(client: &Client, group: u32) -> Result<u32> {
  if group == 0 {
    return Err(Error::Group);
  }
  max_limit([client.hget::<u32>(GROUP, group).await?])
}

fn max_limit(values: impl IntoIterator<Item = Option<u32>>) -> Result<u32> {
  let mut max = 0;
  for value in values {
    let ms = value.ok_or(Error::Group)?;
    if ms == 0 {
      return Err(Error::Budget);
    }
    max = max.max(ms);
  }
  if max == 0 {
    return Err(Error::Group);
  }
  Ok(max)
}

pub trait GroupExt {
  fn init(&self) -> impl Future<Output = Result<()>>;
  fn set_group(&self, group: u32, cpu_ms: u32) -> impl Future<Output = Result<()>>;
  fn grant_group(&self, id: u64, group: u32) -> impl Future<Output = Result<bool>>;
  fn revoke_group(&self, id: u64, group: u32) -> impl Future<Output = Result<bool>>;
  fn add_user_group(&self, id: u64, user: u64, group: u32) -> impl Future<Output = Result<bool>>;
  fn remove_user_group(&self, id: u64, user: u64, group: u32)
  -> impl Future<Output = Result<bool>>;
  fn cpu_ms(&self, owner: Option<(u64, u64)>) -> impl Future<Output = Result<u32>>;
}

impl GroupExt for Client {
  async fn cpu_ms(&self, owner: Option<(u64, u64)>) -> Result<u32> {
    let Some((org, user)) = owner else {
      return group_cpu_ms(self, DEFAULT_GROUP).await;
    };
    let cmd = Cmd::new("EVAL_RO")
      .arg(POLICY)
      .arg(3)
      .key(GROUP)
      .key(grant_key(org))
      .key(user_key(org, user))
      .arg(DEFAULT_GROUP);
    max_limit(self.exec::<Vec<Option<u32>>>(cmd).await?)
  }

  /// Seed missing groups without resetting operator changes.
  async fn init(&self) -> Result<()> {
    let mut pipe = Pipe::with_cap(DEFAULT.len());
    for (group, ms) in DEFAULT {
      pipe.cmd(Cmd::new("HSETNX").key(GROUP).arg(group).arg(ms));
    }
    pipe.exec(self).await?;
    Ok(())
  }

  async fn set_group(&self, group: u32, cpu_ms: u32) -> Result<()> {
    if group == 0 {
      return Err(Error::Group);
    }
    if cpu_ms == 0 {
      return Err(Error::Budget);
    }
    self.hset(GROUP, group, cpu_ms).await?;
    Ok(())
  }

  async fn grant_group(&self, id: u64, group: u32) -> Result<bool> {
    if id == 0 {
      return Err(Error::Group);
    }
    group_cpu_ms(self, group).await?;
    Ok(self.sadd(grant_key(id), group).await? != 0)
  }

  /// Suspend the group for every user without rewriting individual selections.
  async fn revoke_group(&self, id: u64, group: u32) -> Result<bool> {
    if group == 0 || id == 0 {
      return Err(Error::Group);
    }
    Ok(self.srem(grant_key(id), group).await? != 0)
  }

  async fn add_user_group(&self, id: u64, user: u64, group: u32) -> Result<bool> {
    if group == 0 || id == 0 || user == 0 {
      return Err(Error::Group);
    }
    let grant = grant_key(id);
    let member = user_key(id, user);
    let changed: i64 = ADD_MEMBER
      .exec(self, &[grant.as_str(), member.as_str()], (group,))
      .await?;
    match changed {
      -1 => Err(Error::NotGranted),
      0 => Ok(false),
      1 => Ok(true),
      _ => Err(Error::Group),
    }
  }

  async fn remove_user_group(&self, id: u64, user: u64, group: u32) -> Result<bool> {
    if group == 0 || id == 0 || user == 0 {
      return Err(Error::Group);
    }
    Ok(self.srem(user_key(id, user), group).await? != 0)
  }
}
