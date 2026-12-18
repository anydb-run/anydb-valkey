use std::env;

use anydb_admin::{
  DbRequest, DirectoryExt, connect,
  error::{Error, Result},
  valkey_verifier,
};
use hivk::Conf;

#[hio::main]
async fn main() -> Result<()> {
  let sys_password = env::var("SYS_PASSWORD").map_err(|_| Error::Credential)?;
  let password = env::var("DB_PASSWORD").map_err(|_| Error::Credential)?;
  let mut sys = Conf::new();
  sys.addr("127.0.0.1", 6380);
  let client = connect(sys, "default", sys_password.as_bytes()).await?;
  let org = client.ensure_org(17, 42).await?;
  let request = DbRequest {
    source: 17,
    namespace: 0,
    binding: 42,
    ticket: 8,
    engine: "valkey",
    name: "orders",
  };
  let verifier = valkey_verifier(password.as_bytes())?;
  let receipt = client.create_db(request, verifier.as_bytes()).await?;
  if receipt.org != org {
    return Err(Error::Order);
  }
  let mut business = Conf::new();
  business.addr("127.0.0.1", 6379);
  let db = receipt
    .connect_valkey(business, password.as_bytes())
    .await?;
  db.select_db(7).await?;
  Ok(())
}
