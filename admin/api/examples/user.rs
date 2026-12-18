use std::{
  env,
  io::{Write, stdout},
};

use anydb_admin::{
  OrgUserExt, connect,
  error::{Error, Result},
  valkey_verifier,
};
use hivk::Conf;

const USER_NAME: &str = "member";
const DEDICATED_USER: &str = "owner";
const ENGINE: &str = "valkey";
const ROLE_ID: u64 = 200;
const DB_ID: u64 = 3;

#[hio::main]
async fn main() -> Result<()> {
  let login = env::var("ORG_ADMIN_LOGIN").map_err(|_| Error::Credential)?;
  let admin_password = env::var("ORG_ADMIN_PASSWORD").map_err(|_| Error::Credential)?;
  let role_password = env::var("ROLE_PASSWORD").map_err(|_| Error::Credential)?;
  let mut conf = Conf::new();
  conf.addr("127.0.0.1", 6380);
  let admin = connect(conf, &login, admin_password.as_bytes()).await?;

  let user = admin.create_user(USER_NAME, None).await?;
  let owner = admin.create_user(DEDICATED_USER, Some(DB_ID)).await?;
  admin.bind_user_role(user, ENGINE, ROLE_ID).await?;
  let verifier = valkey_verifier(role_password.as_bytes())?;
  admin
    .rotate_user_credential(ENGINE, ROLE_ID, verifier.as_bytes())
    .await?;
  admin.grant_db(DB_ID, user).await?;

  let mut cursor = 0;
  loop {
    let (next, page) = admin.db_user_page(DB_ID, cursor).await?;
    for row in page {
      writeln!(
        stdout(),
        "db user {} {} {}",
        row.user,
        row.name,
        row.enabled
      )?;
    }
    if next == 0 {
      break;
    }
    cursor = next;
  }

  let mut cursor = 0;
  loop {
    let (next, page) = admin.org_user_page(cursor).await?;
    for row in page {
      writeln!(stdout(), "org user {} {}", row.user, row.name)?;
    }
    if next == 0 {
      break;
    }
    cursor = next;
  }
  let user_db_li = admin.user_db_li(user).await?;
  let org_db_li = admin.org_db_li().await?;
  writeln!(
    stdout(),
    "dedicated {owner} user dbs {user_db_li:?} org dbs {org_db_li:?}"
  )?;

  admin.revoke_db(DB_ID, user).await?;
  admin.stop_user(user).await?;
  admin.resume_user(user).await?;
  Ok(())
}
