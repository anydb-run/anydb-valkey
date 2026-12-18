use std::{
  env,
  io::{Write, stdout},
};

use anydb_admin::{
  OrgIdentity,
  error::{Error, Result},
  usage::{Reader, Scope},
};
use hivk::Conf;

#[hio::main]
async fn main() -> Result<()> {
  let org_id = env::var("ANYDB_ORG_ID")
    .map_err(|_| Error::Id)?
    .parse::<u64>()
    .map_err(|_| Error::Id)?;
  let login = env::var("ANYDB_ORG_LOGIN").map_err(|_| Error::Credential)?;
  let password = env::var("ANYDB_ORG_PASSWORD").map_err(|_| Error::Credential)?;
  let mut conf = Conf::new();
  conf.addr("127.0.0.1", 6379);
  let org = Reader::connect(conf, OrgIdentity::new(org_id, login), password.as_bytes()).await?;

  let scope = Scope {
    month: 202612,
    user: None,
  };
  let mut cursor = 0;
  loop {
    let (next, page) = org.usage_page(scope, cursor).await?;
    for (db, usage) in page {
      writeln!(stdout(), "{db} {usage:?}")?;
    }
    if next == 0 {
      break;
    }
    cursor = next;
  }
  Ok(())
}
