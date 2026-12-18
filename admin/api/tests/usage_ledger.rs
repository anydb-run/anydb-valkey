use std::{
  cell::RefCell,
  collections::BTreeMap,
  env, fs,
  path::{Path, PathBuf},
  rc::Rc,
  str,
  time::Duration,
};

use anydb_admin::{
  DbReceipt, DbRequest, DirectoryExt, OrgIdentity, connect,
  error::{Error, Result as AdminResult},
  usage::{BATCH, Reader, Scope, Usage, UsageExt, VerifiedDb},
};
use hio::{
  JoinHandle,
  buf::{AsyncReadRent, AsyncWriteRent, ReadRentExt, WriteRentExt},
  current_driver, current_net_core,
  proc::{ProcSignal, ProcSpawnDriver, SpawnOpt, StdioMode},
  spawn_local,
  time::sleep,
  uds::{UnixListener, UnixStream},
};
use hio_trait::PathView;
use hivk::{Conf, Exec, ScanOpt};
use rustix::process::{Pid, WaitOptions, waitpid};
use tempfile::tempdir_in;

async fn read_exact_async<S: AsyncReadRent>(stream: &mut S, len: usize) -> Option<Vec<u8>> {
  let (res, buf) = stream.read_exact(vec![0_u8; len]).await;
  res.ok()?;
  Some(buf)
}

async fn read_line<S: AsyncReadRent>(stream: &mut S) -> Option<Vec<u8>> {
  let mut line = Vec::new();
  loop {
    let byte = read_exact_async(stream, 1).await?;
    if byte[0] == b'\n' {
      break;
    }
    line.push(byte[0]);
  }
  while matches!(line.last(), Some(b'\r')) {
    line.pop();
  }
  Some(line)
}

async fn read_request<S: AsyncReadRent>(stream: &mut S) -> Option<Vec<Vec<u8>>> {
  let first = read_exact_async(stream, 1).await?;
  if first[0] != b'*' {
    let mut line = first;
    let rest = read_line(stream).await?;
    line.extend_from_slice(&rest);
    let text = String::from_utf8(line).ok()?;
    return Some(
      text
        .split_whitespace()
        .map(|part| part.as_bytes().to_vec())
        .collect(),
    );
  }
  let cnt = String::from_utf8(read_line(stream).await?)
    .ok()?
    .parse::<usize>()
    .ok()?;
  let mut args = Vec::with_capacity(cnt);
  for _ in 0..cnt {
    let dollar = read_exact_async(stream, 1).await?;
    if dollar[0] != b'$' {
      return None;
    }
    let len = String::from_utf8(read_line(stream).await?)
      .ok()?
      .parse::<usize>()
      .ok()?;
    let mut buf = read_exact_async(stream, len + 2).await?;
    buf.truncate(len);
    args.push(buf);
  }
  Some(args)
}

fn encode_request(args: &[Vec<u8>]) -> Vec<u8> {
  let mut out = format!("*{}\r\n", args.len()).into_bytes();
  for arg in args {
    out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
    out.extend_from_slice(arg);
    out.extend_from_slice(b"\r\n");
  }
  out
}

async fn write_bytes<S: AsyncWriteRent>(writer: &mut S, bytes: Vec<u8>) -> bool {
  let (res, _) = writer.write_all(bytes).await;
  res.is_ok()
}

async fn write_request<S: AsyncWriteRent>(writer: &mut S, args: &[Vec<u8>]) -> bool {
  write_bytes(writer, encode_request(args)).await
}

async fn read_reply<S: AsyncReadRent>(reader: &mut S) -> Option<Vec<u8>> {
  let head = read_exact_async(reader, 1).await?;
  let mut out = vec![head[0]];
  match head[0] {
    b'+' | b'-' | b':' | b'_' | b'#' | b',' | b'(' => {
      let line = read_line(reader).await?;
      out.extend_from_slice(&line);
      out.extend_from_slice(b"\r\n");
    }
    b'$' | b'=' | b'!' => {
      let line = read_line(reader).await?;
      let len = str::from_utf8(&line).ok()?.parse::<i64>().ok()?;
      out.extend_from_slice(&line);
      out.extend_from_slice(b"\r\n");
      if len >= 0 {
        let body = read_exact_async(reader, usize::try_from(len).ok()? + 2).await?;
        out.extend_from_slice(&body);
      }
    }
    b'*' | b'~' | b'>' | b'%' => {
      let line = read_line(reader).await?;
      let cnt = str::from_utf8(&line).ok()?.parse::<i64>().ok()?;
      out.extend_from_slice(&line);
      out.extend_from_slice(b"\r\n");
      if cnt >= 0 {
        let n = if head[0] == b'%' {
          usize::try_from(cnt).ok()?.checked_mul(2)?
        } else {
          usize::try_from(cnt).ok()?
        };
        for _ in 0..n {
          out.extend_from_slice(&Box::pin(read_reply(reader)).await?);
        }
      }
    }
    _ => return None,
  }
  Some(out)
}

fn valid_usage_month(month: &str) -> bool {
  month
    .parse::<u32>()
    .is_ok_and(|month| (100001..=999912).contains(&month) && (1..=12).contains(&(month % 100)))
}

fn usage_view_key(key: &[u8], org: u64) -> Option<String> {
  let rest = str::from_utf8(key).ok()?.strip_prefix("usage:")?;
  let parts: Vec<&str> = rest.split(':').collect();
  match parts.as_slice() {
    [month] if valid_usage_month(month) => Some(format!("usage:{org}:{month}")),
    [month, "user", user]
      if valid_usage_month(month)
        && user.parse::<u64>().is_ok_and(|id| id.to_string() == *user) =>
    {
      Some(format!("usage:{org}:{month}:user:{user}"))
    }
    _ => None,
  }
}

async fn write_error<S: AsyncWriteRent>(writer: &mut S, code: &str, msg: &str) -> bool {
  write_bytes(writer, format!("-{code} {msg}\r\n").into_bytes()).await
}

const ORG_LOGIN: &str = "tenant-a";

fn org_json() -> &'static [u8] {
  br#"{"name":"org","status":"active"}"#
}

fn bulk_reply(value: &[u8]) -> Vec<u8> {
  let mut out = format!("${}\r\n", value.len()).into_bytes();
  out.extend_from_slice(value);
  out.extend_from_slice(b"\r\n");
  out
}

fn org_field_matches(field: &[u8], org: u64) -> bool {
  str::from_utf8(field).ok() == Some(org.to_string().as_str())
}

async fn org_view_reply<S: AsyncWriteRent>(
  writer: &mut S,
  name: &str,
  args: &[Vec<u8>],
  org: u64,
) -> bool {
  match name {
    "HGET" => {
      let Some(field) = args.get(2) else {
        return write_error(
          writer,
          "ERR",
          "wrong number of arguments for 'hget' command",
        )
        .await;
      };
      if !org_field_matches(field, org) {
        return write_error(writer, "NOPERM", "organization view is outside this login").await;
      }
      write_bytes(writer, bulk_reply(org_json())).await
    }
    "HMGET" => {
      let Some(fields) = args.get(2..) else {
        return write_error(
          writer,
          "ERR",
          "wrong number of arguments for 'hmget' command",
        )
        .await;
      };
      if fields.is_empty() {
        return write_error(
          writer,
          "ERR",
          "wrong number of arguments for 'hmget' command",
        )
        .await;
      }
      if !fields.iter().all(|field| org_field_matches(field, org)) {
        return write_error(writer, "NOPERM", "organization view is outside this login").await;
      }
      let mut out = format!("*{}\r\n", fields.len()).into_bytes();
      for _ in fields {
        out.extend_from_slice(&bulk_reply(org_json()));
      }
      write_bytes(writer, out).await
    }
    "HSCAN" => {
      let field = org.to_string();
      let value = str::from_utf8(org_json()).unwrap();
      let reply = if args.get(2).is_some_and(|cursor| cursor == b"0") {
        format!(
          "*2\r\n$1\r\n0\r\n*2\r\n${}\r\n{field}\r\n${}\r\n{value}\r\n",
          field.len(),
          value.len()
        )
        .into_bytes()
      } else {
        b"*2\r\n$1\r\n0\r\n*0\r\n".to_vec()
      };
      write_bytes(writer, reply).await
    }
    _ => false,
  }
}

struct PlatformConn {
  stream: UnixStream,
}

impl PlatformConn {
  async fn open(upstream: &Path) -> Option<Self> {
    let mut stream = UnixStream::connect(current_net_core(), upstream)
      .await
      .ok()?;
    let auth = vec![b"AUTH".to_vec(), b"platform".to_vec(), b"platform".to_vec()];
    if !write_request(&mut stream, &auth).await {
      return None;
    }
    if !read_reply(&mut stream).await?.starts_with(b"+OK") {
      return None;
    }
    Some(Self { stream })
  }
}

type BindingMap = Rc<RefCell<BTreeMap<String, u64>>>;

async fn proxy_connection(mut client: UnixStream, upstream: PathBuf, binding: BindingMap) {
  let Ok(mut server) = UnixStream::connect(current_net_core(), &upstream).await else {
    return;
  };
  let mut user = String::new();
  let mut platform: Option<PlatformConn> = None;
  while let Some(mut args) = read_request(&mut client).await {
    if args.is_empty() {
      continue;
    }
    let name = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
    if name == "AUTH" || name == "HELLO" {
      let candidate = if name == "AUTH" && args.len() >= 3 {
        Some(String::from_utf8_lossy(&args[1]).into_owned())
      } else if name == "HELLO" {
        args
          .iter()
          .position(|arg| arg.eq_ignore_ascii_case(b"auth"))
          .and_then(|pos| args.get(pos + 1))
          .map(|raw| String::from_utf8_lossy(raw).into_owned())
      } else {
        None
      };
      user.clear();
      if !write_request(&mut server, &args).await {
        break;
      }
      let Some(reply) = read_reply(&mut server).await else {
        break;
      };
      let accepted = if name == "AUTH" {
        reply.starts_with(b"+OK")
      } else {
        !reply.starts_with(b"-")
      };
      if accepted && let Some(candidate) = candidate {
        user = candidate;
      }
      if !write_bytes(&mut client, reply).await {
        break;
      }
      continue;
    }
    let bound = {
      let map = binding.borrow();
      map.get(&user).copied()
    };
    if let Some(org) = bound
      && matches!(name.as_str(), "HGET" | "HMGET" | "HSCAN")
      && let Some(key) = args.get(1)
    {
      if key.as_slice() == b"org" {
        if !org_view_reply(&mut client, &name, &args, org).await {
          break;
        }
        continue;
      }
      if key.starts_with(b"usage:") {
        let Some(physical) = usage_view_key(key, org) else {
          if !write_error(
            &mut client,
            "NOPERM",
            "usage key is outside the authenticated organization view",
          )
          .await
          {
            break;
          }
          continue;
        };
        args[1] = physical.into_bytes();
        if platform.is_none() {
          platform = PlatformConn::open(&upstream).await;
        }
        let Some(view) = platform.as_mut() else {
          break;
        };
        if !write_request(&mut view.stream, &args).await {
          break;
        }
        let Some(reply) = read_reply(&mut view.stream).await else {
          break;
        };
        if !write_bytes(&mut client, reply).await {
          break;
        }
        continue;
      }
    }
    if !write_request(&mut server, &args).await {
      break;
    }
    let Some(reply) = read_reply(&mut server).await else {
      break;
    };
    if !write_bytes(&mut client, reply).await {
      break;
    }
  }
}

fn start_proxy(upstream: PathBuf, path: PathBuf, binding: BindingMap) -> JoinHandle<()> {
  let listener = UnixListener::bind(current_net_core(), &path).expect("bind proxy");
  spawn_local(async move {
    loop {
      let Ok(client) = listener.accept().await else {
        continue;
      };
      let upstream = upstream.clone();
      let binding = Rc::clone(&binding);
      spawn_local(async move {
        proxy_connection(client, upstream, binding).await;
      });
    }
  })
}

struct Server {
  pid: u32,
  dir: tempfile::TempDir,
  proxy: Option<JoinHandle<()>>,
}

impl Server {
  async fn start() -> Self {
    let dir = tempdir_in("/tmp").unwrap();
    fs::write(
      dir.path().join("acl"),
      "user default off\n\
       user platform on >platform ~* +@all\n\
       user tenant-a on >org-pass %R~org %R~db %R~user %R~db:*:user %R~user:*:db %R~usage:?????? %R~usage:??????:user:* %R~bill:?????? %R~payment:?????? +hget +hmget +hscan\n\
       user publisher on >publish ~usage:* +eval +evalsha +hget +hset +hsetnx\n\
       user publisher_ro on >publisher_ro ~usage:* +hget +hmget +hset +hsetnx\n",
    )
    .unwrap();
    let bin = env::var_os("VALKEY_SERVER").unwrap_or_else(|| "valkey-server".into());
    let arg_li = [
      "--port",
      "0",
      "--unixsocket",
      "vk.sock",
      "--save",
      "",
      "--aclfile",
      "acl",
    ]
    .map(|arg| PathView::from(Path::new(arg)));
    let opt = SpawnOpt::new()
      .with_arg_li(&arg_li)
      .with_cwd(Some(PathView::from(dir.path())))
      .with_stdout(StdioMode::Null);
    let child = current_driver()
      .proc_spawn(PathView::from(Path::new(&bin)), &opt, &[])
      .expect("set VALKEY_SERVER to the valkey-server executable");
    let upstream = dir.path().join("vk.sock");
    for _ in 0..200 {
      if UnixStream::connect(current_net_core(), &upstream)
        .await
        .is_ok()
      {
        let socket = dir.path().join("proxy.sock");
        let binding = Rc::new(RefCell::new(BTreeMap::from([(ORG_LOGIN.to_owned(), 42)])));
        let proxy = start_proxy(upstream, socket.clone(), binding);
        for _ in 0..200 {
          if UnixStream::connect(current_net_core(), &socket)
            .await
            .is_ok()
          {
            return Self {
              pid: child.pid,
              dir,
              proxy: Some(proxy),
            };
          }
          sleep(Duration::from_millis(10)).await;
        }
        panic!("proxy startup timed out");
      }
      sleep(Duration::from_millis(10)).await;
    }
    panic!("Valkey startup timed out");
  }

  fn conf(&self) -> Conf {
    let mut conf = Conf::new();
    conf.unix(self.dir.path().join("proxy.sock"));
    conf
  }
}

impl Drop for Server {
  fn drop(&mut self) {
    if let Some(proxy) = self.proxy.take() {
      proxy.abort();
    }
    let _ = current_driver().proc_kill(self.pid, ProcSignal::Kill);
    if let Some(pid) = i32::try_from(self.pid).ok().and_then(Pid::from_raw) {
      let _ = waitpid(Some(pid), WaitOptions::empty());
    }
  }
}

fn assert_order<T>(result: Result<T, Error>) {
  assert!(matches!(result, Err(Error::Order)));
}

#[hio::test]
async fn reader_requires_authenticated_org_binding() {
  let server = Server::start().await;
  assert_order(Reader::connect(server.conf(), OrgIdentity::new(0, ORG_LOGIN), b"org-pass").await);
  assert!(
    Reader::connect(server.conf(), OrgIdentity::new(42, "unbound"), b"org-pass")
      .await
      .is_err()
  );
  assert!(
    Reader::connect(server.conf(), OrgIdentity::new(43, ORG_LOGIN), b"org-pass")
      .await
      .is_err()
  );
  assert!(
    Reader::connect(server.conf(), OrgIdentity::new(42, ORG_LOGIN), b"wrong")
      .await
      .is_err()
  );
  assert_order(Reader::connect(server.conf(), OrgIdentity::new(42, "platform"), b"platform").await);
  let reader = Reader::connect(server.conf(), OrgIdentity::new(42, ORG_LOGIN), b"org-pass")
    .await
    .unwrap();
  assert_eq!(reader.org_id(), 42);
}

type OrgMap = BTreeMap<(u64, u64), u64>;
type DbMap = BTreeMap<(u64, u64, u64, u64), DbReceipt>;
type HashPage = (u64, Vec<(String, String)>);

#[derive(Default)]
struct Directory {
  org: RefCell<OrgMap>,
  db: RefCell<DbMap>,
}

impl Directory {
  fn put(&self, receipt: &DbReceipt) {
    self
      .org
      .borrow_mut()
      .insert((receipt.source, receipt.binding), receipt.org);
    self.db.borrow_mut().insert(
      (
        receipt.source,
        receipt.binding,
        receipt.namespace,
        receipt.ticket,
      ),
      receipt.clone(),
    );
  }
}

impl DirectoryExt for Directory {
  async fn create_db(&self, _: DbRequest<'_>, _: &[u8]) -> AdminResult<DbReceipt> {
    Err(Error::Order)
  }

  async fn ensure_org(&self, _: u64, _: u64) -> AdminResult<u64> {
    Err(Error::Order)
  }

  async fn stop_org(&self, _: u64, _: u64) -> AdminResult<u64> {
    Err(Error::Order)
  }

  async fn resume_org(&self, _: u64, _: u64) -> AdminResult<u64> {
    Err(Error::Order)
  }

  async fn get_org(&self, source: u64, binding: u64) -> AdminResult<Option<u64>> {
    Ok(self.org.borrow().get(&(source, binding)).copied())
  }

  async fn get_db(
    &self,
    source: u64,
    binding: u64,
    namespace: u64,
    ticket: u64,
  ) -> AdminResult<Option<DbReceipt>> {
    Ok(
      self
        .db
        .borrow()
        .get(&(source, binding, namespace, ticket))
        .cloned(),
    )
  }
}

fn receipt(org: u64, engine: &str, db: u64, name: &str) -> DbReceipt {
  DbReceipt {
    source: 1,
    namespace: 0,
    binding: 2,
    ticket: db * 2 + u64::from(engine == "valkey"),
    org,
    db,
    user: 7,
    role: 1,
    engine: engine.into(),
    name: name.into(),
    org_name: "org".into(),
    login: format!("db_{db}"),
  }
}

async fn publish(
  publisher: &hivk::Client,
  directory: &Directory,
  receipt: &DbReceipt,
  month: u32,
  share_li: &[(u64, Usage)],
) -> AdminResult<bool> {
  directory.put(receipt);
  let db = VerifiedDb::resolve(directory, receipt).await?;
  publisher.publish_database(&db, month, share_li).await
}

async fn try_publish(
  publisher: &hivk::Client,
  directory: &Directory,
  receipt: &DbReceipt,
  month: u32,
  share_li: &[(u64, Usage)],
) -> AdminResult<bool> {
  let db = VerifiedDb::resolve(directory, receipt).await?;
  publisher.publish_database(&db, month, share_li).await
}

async fn hash_dump(client: &hivk::Client, key: &str) -> Vec<(String, String)> {
  let mut out = Vec::new();
  let mut cursor = 0u64;
  loop {
    let (next, row_li): HashPage = client
      .hscan(key, cursor, ScanOpt::new().count(BATCH))
      .await
      .unwrap();
    out.extend(row_li);
    if next == 0 {
      break;
    }
    cursor = next;
  }
  out.sort();
  out
}

async fn all_dump(
  client: &hivk::Client,
  month: u32,
  user_li: &[u64],
) -> BTreeMap<String, Vec<(String, String)>> {
  let mut keys = vec![format!("usage:42:{month}")];
  for &user in user_li {
    keys.push(format!("usage:42:{month}:user:{user}"));
  }
  let mut out = BTreeMap::new();
  for key in keys {
    out.insert(key.clone(), hash_dump(client, &key).await);
  }
  out
}

#[path = "usage_ledger/gap.rs"]
mod gap;
#[path = "usage_ledger/rename.rs"]
mod rename;
