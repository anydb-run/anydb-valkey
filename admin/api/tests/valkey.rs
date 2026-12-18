use std::{
  cell::RefCell,
  collections::{BTreeMap, VecDeque},
  env, fs,
  fs::File,
  io::Read,
  iter::from_fn,
  os::fd::FromRawFd,
  path::{Path, PathBuf},
  rc::Rc,
  str,
  time::Duration,
};

use anydb_admin::{
  AdminExt, DbReceipt, DbRequest, DbStatus, DbUser, DirectoryExt, GroupExt, OrgDbRequest,
  OrgDirectoryExt, OrgIdentity, OrgUserExt, UserDb,
  bill::{Bill, BillExt, BillStatus, Decimal, Money, Payment, UserBill, total_by_currency},
  connect,
  error::{Error, Result as AdminResult},
  usage::{
    BATCH, Database, ListingSource, Reader, ResourceId, Scope, Status, Usage, UsageExt, VerifiedDb,
    Version,
  },
  valkey_verifier,
};
use hio::{
  JoinHandle,
  buf::{AsyncReadRent, AsyncWriteRent, LocalBuf, ReadRentExt, WriteRentExt},
  current_driver, current_net_core,
  proc::{ProcSignal, ProcSpawnDriver, SpawnOpt, StdioMode},
  spawn_blocking, spawn_local,
  time::sleep,
  uds::{UnixListener, UnixStream},
};
use hio_trait::PathView;
use hivk::{
  AclDryRun, AclExec, Client, Cmd, Conf, ErrKind, Error as ValkeyError, Exec, FromVal, JsonVal,
  ScanOpt, Val,
};
use itoa::Buffer;
use rustix::process::{Pid, WaitOptions, waitpid};
use serde::Serialize;
use tempfile::{Builder, TempDir, tempdir_in};

#[derive(Clone)]
struct OrgRecord {
  name: String,
  suspended: bool,
}

#[derive(Default)]
struct ProxyState {
  binding: BTreeMap<String, u64>,
  org: BTreeMap<u64, OrgRecord>,
  dir: BTreeMap<(u64, u64), u64>,
}

type BindingMap = Rc<RefCell<ProxyState>>;

struct Server {
  pid: u32,
  dir: TempDir,
  proxy: Option<JoinHandle<()>>,
  binding: BindingMap,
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

impl Server {
  async fn start() -> Self {
    Self::start_with_race(false).await
  }

  async fn start_with_race(race: bool) -> Self {
    let dir = tempdir_in("/tmp").unwrap();
    fs::write(
      dir.path().join("acl"),
      "user default off\nuser platform on >local-only ~* +@all\nuser publisher on >publish ~usage:* +eval +evalsha +hget +hset +hsetnx
user biller on >bill %R~usage:* ~bill:* ~payment:* +eval +evalsha +hget +hset +hsetnx
",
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
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    let proxy_path = dir.path().join("proxy.sock");
    let binding = Rc::new(RefCell::new(ProxyState::default()));
    let proxy = start_proxy(upstream, proxy_path.clone(), race, Rc::clone(&binding));
    let server = Self {
      pid: child.pid,
      dir,
      proxy: Some(proxy),
      binding,
    };
    for _ in 0..200 {
      if UnixStream::connect(current_net_core(), &proxy_path)
        .await
        .is_ok()
      {
        return server;
      }
      sleep(Duration::from_millis(10)).await;
    }
    panic!("Valkey proxy startup timed out");
  }

  fn socket(&self) -> PathBuf {
    self.dir.path().join("proxy.sock")
  }

  fn conf(&self) -> Conf {
    let mut conf = Conf::new();
    conf.unix(self.socket());
    conf
  }

  fn bind(&self, login: &str, org: u64) {
    let mut map = self.binding.borrow_mut();
    if let Some(prior) = map.binding.get(login) {
      assert_eq!(*prior, org, "login {login} is already bound");
      return;
    }
    let _ = map.binding.insert(login.to_owned(), org);
    map.org.entry(org).or_insert_with(|| OrgRecord {
      name: format!("org-{org}"),
      suspended: false,
    });
  }

  fn rebind(&self, login: &str, org: u64) {
    let mut map = self.binding.borrow_mut();
    let _ = map.binding.insert(login.to_owned(), org);
    map.org.entry(org).or_insert_with(|| OrgRecord {
      name: format!("org-{org}"),
      suspended: false,
    });
  }

  fn register_org(&self, org: u64, name: &str) {
    let _ = self.binding.borrow_mut().org.insert(
      org,
      OrgRecord {
        name: name.to_owned(),
        suspended: false,
      },
    );
  }

  fn bind_dir(&self, source: u64, binding: u64, org: u64) {
    let mut map = self.binding.borrow_mut();
    let _ = map.dir.insert((source, binding), org);
    map.org.entry(org).or_insert_with(|| OrgRecord {
      name: format!("org-{org}"),
      suspended: false,
    });
  }

  async fn admin(&self) -> Client {
    let admin = connect(self.conf(), "platform", b"local-only")
      .await
      .unwrap();
    admin.init().await.unwrap();
    bind_org(self, &admin, ORG_LOGIN, 42, b"only-42").await;
    admin
  }
}

const ORG_LOGIN: &str = "tenant-a";
const ORG_B_LOGIN: &str = "tenant-b";
const ORG_C_LOGIN: &str = "tenant-c";

async fn bind_org(server: &Server, admin: &Client, login: &str, org: u64, password: &[u8]) {
  server.bind(login, org);
  admin
    .open_org_account(&OrgIdentity::new(org, login), password)
    .await
    .unwrap();
}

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

/// Resolve an organization usage view key to its physical key, as the
/// management server does before touching storage.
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

fn bill_view_key(key: &[u8], org: u64) -> Option<String> {
  let text = str::from_utf8(key).ok()?;
  let (kind, month) = if let Some(month) = text.strip_prefix("bill:") {
    ("bill", month)
  } else {
    ("payment", text.strip_prefix("payment:")?)
  };
  valid_usage_month(month).then(|| format!("{kind}:{org}:{month}"))
}

fn org_json() -> &'static [u8] {
  br#"{"name":"org","status":"active"}"#
}

fn bulk_reply(value: &[u8]) -> Vec<u8> {
  let mut out = format!("${}\r\n", value.len()).into_bytes();
  out.extend_from_slice(value);
  out.extend_from_slice(b"\r\n");
  out
}

fn org_scan_reply(org: u64) -> Vec<u8> {
  let field = org.to_string();
  let value = org_json();
  format!(
    "*2\r\n$1\r\n0\r\n*2\r\n${}\r\n{field}\r\n${}\r\n{}\r\n",
    field.len(),
    value.len(),
    str::from_utf8(value).unwrap()
  )
  .into_bytes()
}

fn org_record_json(record: &OrgRecord) -> Vec<u8> {
  format!(
    "{{\"name\":\"{}\",\"status\":\"{}\"}}",
    record.name,
    if record.suspended {
      "suspended"
    } else {
      "active"
    }
  )
  .into_bytes()
}

fn org_field_matches(field: &[u8], org: u64) -> bool {
  str::from_utf8(field).ok() == Some(org.to_string().as_str())
}

async fn write_error<S: AsyncWriteRent>(writer: &mut S, code: &str, msg: &str) -> bool {
  write_bytes(writer, format!("-{code} {msg}\r\n").into_bytes()).await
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
      let cursor = args.get(2).map(Vec::as_slice).unwrap_or_default();
      let reply = if cursor == b"0" {
        org_scan_reply(org)
      } else {
        b"*2\r\n$1\r\n0\r\n*0\r\n".to_vec()
      };
      write_bytes(writer, reply).await
    }
    _ => false,
  }
}

async fn session_alive(server: &mut UnixStream, org: u64) -> bool {
  let probe = vec![
    b"HGET".to_vec(),
    b"org".to_vec(),
    org.to_string().into_bytes(),
  ];
  if !write_request(server, &probe).await {
    return false;
  }
  read_reply(server)
    .await
    .is_some_and(|reply| !reply.starts_with(b"-"))
}

fn platform_org_reply(name: &str, args: &[Vec<u8>], state: &ProxyState) -> Option<Vec<u8>> {
  let field = match name {
    "HGET" | "HMGET" => args.get(2..),
    _ => None,
  };
  let field_li = field?;
  if name == "HGET" && field_li.len() != 1 {
    return Some(b"-ERR wrong number of arguments for 'hget' command\r\n".to_vec());
  }
  if field_li.is_empty() {
    return Some(b"-ERR wrong number of arguments for 'hmget' command\r\n".to_vec());
  }
  let reply = |raw: &[u8]| -> Vec<u8> {
    let text = String::from_utf8_lossy(raw);
    if let Ok(org) = text.parse::<u64>()
      && let Some(record) = state.org.get(&org)
    {
      return bulk_reply(&org_record_json(record));
    }
    b"$-1\r\n".to_vec()
  };
  if name == "HGET" {
    return Some(reply(&field_li[0]));
  }
  let mut out = format!("*{}\r\n", field_li.len()).into_bytes();
  for field in field_li {
    out.extend_from_slice(&reply(field));
  }
  Some(out)
}

fn parse_pair(args: &[Vec<u8>], offset: usize) -> Option<(u64, u64)> {
  let source = str::from_utf8(args.get(offset)?)
    .ok()?
    .parse::<u64>()
    .ok()?;
  let binding = str::from_utf8(args.get(offset + 1)?)
    .ok()?
    .parse::<u64>()
    .ok()?;
  (source != 0 && binding != 0).then_some((source, binding))
}

fn directory_reply(name: &str, args: &[Vec<u8>], state: &mut ProxyState) -> Vec<u8> {
  let Some((source, binding)) = parse_pair(args, 1) else {
    return b"-ERR expected positive source and binding IDs\r\n".to_vec();
  };
  let key = (source, binding);
  match name {
    "ANYDB.ORG.GET" => match state.dir.get(&key) {
      Some(org) => bulk_reply(org.to_string().as_bytes()),
      None => b"$-1\r\n".to_vec(),
    },
    "ANYDB.ORG.STOP" | "ANYDB.ORG.RESUME" => {
      let Some(org) = state.dir.get(&key).copied() else {
        return b"-NOORG unknown organization binding\r\n".to_vec();
      };
      let suspended = name == "ANYDB.ORG.STOP";
      if let Some(record) = state.org.get_mut(&org) {
        record.suspended = suspended;
      }
      bulk_reply(org.to_string().as_bytes())
    }
    _ => b"-ERR unsupported organization command\r\n".to_vec(),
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
    let auth = vec![
      b"AUTH".to_vec(),
      b"platform".to_vec(),
      b"local-only".to_vec(),
    ];
    if !write_request(&mut stream, &auth).await {
      return None;
    }
    if !read_reply(&mut stream).await?.starts_with(b"+OK") {
      return None;
    }
    Some(Self { stream })
  }
}

async fn revoke_race_grant(upstream: &Path) {
  let Ok(mut stream) = UnixStream::connect(current_net_core(), upstream).await else {
    return;
  };
  let auth = vec![
    b"AUTH".to_vec(),
    b"platform".to_vec(),
    b"local-only".to_vec(),
  ];
  if !write_request(&mut stream, &auth).await || read_reply(&mut stream).await.is_none() {
    return;
  }
  let srem = vec![b"SREM".to_vec(), b"cpu:org:42".to_vec(), b"2".to_vec()];
  if write_request(&mut stream, &srem).await {
    let _ = read_reply(&mut stream).await;
  }
}

fn valid_positive(raw: &str) -> bool {
  !raw.is_empty()
    && raw.len() <= 20
    && !raw.starts_with('0')
    && raw.bytes().all(|byte| byte.is_ascii_digit())
}

fn is_grant_view_key(key: &[u8]) -> bool {
  let Ok(text) = str::from_utf8(key) else {
    return false;
  };
  if let Some(rest) = text.strip_prefix("db:") {
    return rest.strip_suffix(":user").is_some_and(valid_positive);
  }
  if let Some(rest) = text.strip_prefix("user:") {
    return rest.strip_suffix(":db").is_some_and(valid_positive);
  }
  false
}

async fn relay_platform(
  client: &mut UnixStream,
  upstream: &Path,
  platform: &mut Option<PlatformConn>,
  args: &[Vec<u8>],
) -> bool {
  if platform.is_none() {
    *platform = PlatformConn::open(upstream).await;
  }
  let Some(view) = platform.as_mut() else {
    return false;
  };
  if !write_request(&mut view.stream, args).await {
    return false;
  }
  let Some(reply) = read_reply(&mut view.stream).await else {
    return false;
  };
  write_bytes(client, reply).await
}

async fn proxy_connection(
  mut client: UnixStream,
  upstream: PathBuf,
  race: bool,
  binding: BindingMap,
) {
  let Ok(mut server) = UnixStream::connect(current_net_core(), &upstream).await else {
    return;
  };
  let mut race_done = false;
  let mut user = String::new();
  let mut platform: Option<PlatformConn> = None;
  while let Some(mut args) = read_request(&mut client).await {
    if args.is_empty() {
      continue;
    }
    let name = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
    if race && !race_done && matches!(name.as_str(), "SISMEMBER" | "EVAL" | "EVALSHA") {
      race_done = true;
      if name == "SISMEMBER" {
        if !write_request(&mut server, &args).await {
          break;
        }
        let Some(reply) = read_reply(&mut server).await else {
          break;
        };
        // The old client saw a live grant; revoke before it sends SADD.
        revoke_race_grant(&upstream).await;
        if !write_bytes(&mut client, reply).await {
          break;
        }
        continue;
      }
      // A revocation committed before the atomic add must win.
      revoke_race_grant(&upstream).await;
    }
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
    if user == "platform" {
      if name.starts_with("ANYDB.ORG.") {
        let reply = {
          let mut state = binding.borrow_mut();
          directory_reply(&name, &args, &mut state)
        };
        if !write_bytes(&mut client, reply).await {
          break;
        }
        continue;
      }
      if matches!(name.as_str(), "HGET" | "HMGET")
        && args.get(1).is_some_and(|key| key.as_slice() == b"org")
      {
        let reply = platform_org_reply(&name, &args, &binding.borrow());
        if let Some(reply) = reply {
          if !write_bytes(&mut client, reply).await {
            break;
          }
          continue;
        }
      }
    }
    let bound = {
      let map = binding.borrow();
      map.binding.get(&user).copied()
    };
    if let Some(org) = bound {
      let suspended = binding
        .borrow()
        .org
        .get(&org)
        .is_some_and(|record| record.suspended);
      if suspended {
        let _ = write_error(&mut client, "NOPERM", "organization is suspended").await;
        break;
      }
    }
    if let Some(org) = bound
      && matches!(name.as_str(), "HGET" | "HMGET" | "HSCAN")
      && let Some(key) = args.get(1)
    {
      let is_org = key.as_slice() == b"org";
      let is_usage = key.starts_with(b"usage:");
      let is_bill = key.starts_with(b"bill:") || key.starts_with(b"payment:");
      let is_directory =
        key.as_slice() == b"db" || key.as_slice() == b"user" || is_grant_view_key(key);
      if is_org || is_usage || is_bill || is_directory {
        // A rotated or killed account must also drop this relayed session.
        if !session_alive(&mut server, org).await {
          break;
        }
        if is_org {
          if !org_view_reply(&mut client, &name, &args, org).await {
            break;
          }
          continue;
        }
        if is_usage {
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
        } else if is_bill {
          let Some(physical) = bill_view_key(key, org) else {
            if !write_error(
              &mut client,
              "NOPERM",
              "billing key is outside the authenticated organization view",
            )
            .await
            {
              break;
            }
            continue;
          };
          args[1] = physical.into_bytes();
        }
        if !relay_platform(&mut client, &upstream, &mut platform, &args).await {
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

fn start_proxy(
  upstream: PathBuf,
  path: PathBuf,
  race: bool,
  binding: BindingMap,
) -> JoinHandle<()> {
  let listener = UnixListener::bind(current_net_core(), &path).expect("bind proxy");
  spawn_local(async move {
    loop {
      let Ok(client) = listener.accept().await else {
        continue;
      };
      let upstream = upstream.clone();
      let binding = Rc::clone(&binding);
      spawn_local(async move {
        proxy_connection(client, upstream, race, binding).await;
      });
    }
  })
}

async fn org_connect(conf: Conf, login: &str, org: u64, password: &[u8]) -> Result<Reader, Error> {
  Reader::connect(conf, OrgIdentity::new(org, login), password).await
}

#[derive(Serialize)]
struct DetailRow<'a> {
  usage: &'a Usage,
}

async fn put_detail(client: &Client, key: &str, field: &str, usage: &Usage) -> Result<(), Error> {
  let value = JsonVal::encode(&DetailRow { usage }).unwrap();
  client.hset(key, field, value).await?;
  Ok(())
}

type UsageDump = Vec<(String, Vec<(String, String)>)>;
type HscanPage = (u64, Vec<(String, String)>);
type OrgMap = BTreeMap<(u64, u64), u64>;
type DbMap = BTreeMap<(u64, u64, u64, u64), DbReceipt>;

async fn usage_dump(client: &Client, org: u64, month: u32, user_li: &[u64]) -> UsageDump {
  let mut keys = vec![format!("usage:{org}:{month}")];
  for &user in user_li {
    keys.push(format!("usage:{org}:{month}:user:{user}"));
  }
  let mut out = Vec::new();
  for key in keys {
    let mut fields = Vec::new();
    let mut cursor = 0u64;
    loop {
      let (next, row_li): HscanPage = client
        .hscan(&key, cursor, ScanOpt::new().count(BATCH))
        .await
        .unwrap();
      fields.extend(row_li);
      if next == 0 {
        break;
      }
      cursor = next;
    }
    fields.sort();
    out.push((key, fields));
  }
  out
}

fn rewrite_source(raw: &str, value: u64) -> String {
  let marker = "\"source\":";
  let start = raw.find(marker).expect("manifest source") + marker.len();
  let len = raw[start..].bytes().take_while(u8::is_ascii_digit).count();
  format!("{}{value}{}", &raw[..start], &raw[start + len..])
}

fn strip_source(raw: &str) -> String {
  let marker = ",\"source\":";
  let start = raw.find(marker).expect("manifest source");
  let after = start + marker.len();
  let len = raw[after..].bytes().take_while(u8::is_ascii_digit).count();
  let end = after + len;
  format!("{}{}", &raw[..start], &raw[end..])
}

/// In-memory trusted directory used by tests backed by standard Valkey.
#[derive(Default)]
struct TestDirectory {
  org: RefCell<OrgMap>,
  db: RefCell<DbMap>,
}

impl TestDirectory {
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

  fn remove_db(&self, receipt: &DbReceipt) {
    self.db.borrow_mut().remove(&(
      receipt.source,
      receipt.binding,
      receipt.namespace,
      receipt.ticket,
    ));
  }

  fn remove_org(&self, source: u64, binding: u64) {
    self.org.borrow_mut().remove(&(source, binding));
  }
}

impl DirectoryExt for TestDirectory {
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

async fn try_publish(
  publisher: &Client,
  directory: &impl DirectoryExt,
  receipt: &DbReceipt,
  month: u32,
  share_li: &[(u64, Usage)],
) -> Result<bool, Error> {
  let db = VerifiedDb::resolve(directory, receipt).await?;
  publisher.publish_database(&db, month, share_li).await
}

async fn publish(
  publisher: &Client,
  directory: &TestDirectory,
  receipt: &DbReceipt,
  month: u32,
  share_li: &[(u64, Usage)],
) -> Result<bool, Error> {
  directory.put(receipt);
  try_publish(publisher, directory, receipt, month, share_li).await
}

async fn try_pending(
  publisher: &Client,
  directory: &impl DirectoryExt,
  receipt: &DbReceipt,
  month: u32,
) -> Result<bool, Error> {
  let db = VerifiedDb::resolve(directory, receipt).await?;
  publisher.publish_pending(&db, month).await
}

async fn pending(
  publisher: &Client,
  directory: &TestDirectory,
  receipt: &DbReceipt,
  month: u32,
) -> Result<bool, Error> {
  directory.put(receipt);
  try_pending(publisher, directory, receipt, month).await
}

fn usage_receipt(org: u64, engine: &str, db: u64, name: &str) -> DbReceipt {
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

async fn valkey_cli_run(port: u16, user: &str, password: &str, args: &[&str]) -> (i32, String) {
  let bin = env::var_os("VALKEY_CLI").unwrap_or_else(|| "valkey-cli".into());
  let mut buf = Buffer::new();
  let arg_li = [
    "--raw",
    "-e",
    "-h",
    "127.0.0.1",
    "-p",
    buf.format(port),
    "--user",
    user,
  ]
  .into_iter()
  .chain(args.iter().copied())
  .map(|arg| PathView::from(Path::new(arg)))
  .collect::<Vec<_>>();
  let vars = [(
    PathView::from(Path::new("VALKEYCLI_AUTH")),
    PathView::from(Path::new(password)),
  )];
  let opt = SpawnOpt::new()
    .with_arg_li(&arg_li)
    .with_env_li(&vars)
    .with_stdout(StdioMode::Pipe)
    .with_stderr(StdioMode::Pipe);
  let child = current_driver()
    .proc_spawn(PathView::from(Path::new(&bin)), &opt, &[])
    .expect("set VALKEY_CLI to the valkey-cli executable");
  let pid = child.pid;
  let stdout = child.stdout;
  let stderr = child.stderr;
  spawn_blocking(move || {
    // SAFETY: proc_spawn transfers the only parent read handle to the caller.
    let mut stdout = unsafe { File::from_raw_fd(stdout.unwrap()) };
    // SAFETY: proc_spawn transfers the only parent read handle to the caller.
    let mut stderr = stderr.map(|fd| unsafe { File::from_raw_fd(fd) });
    let mut text = String::new();
    let read = stdout.read_to_string(&mut text);
    if let Some(file) = stderr.as_mut() {
      let _ = file.read_to_string(&mut text);
    }
    let pid = Pid::from_raw(i32::try_from(pid).unwrap()).unwrap();
    let (_, status) = waitpid(Some(pid), WaitOptions::empty()).unwrap().unwrap();
    read.unwrap();
    (
      status.exit_status().unwrap_or(-1),
      text.trim_end().to_owned(),
    )
  })
  .await
  .expect("valkey-cli task")
}

async fn valkey_cli(port: u16, user: &str, password: &str, args: &[&str]) -> String {
  let (code, text) = valkey_cli_run(port, user, password, args).await;
  assert_eq!(code, 0, "{text}");
  text
}

#[path = "valkey/account.rs"]
mod account;
#[path = "valkey/bill.rs"]
mod bill;
#[path = "valkey/directory.rs"]
mod directory;
#[path = "valkey/group.rs"]
mod group;
#[path = "valkey/listing.rs"]
mod listing;
#[path = "valkey/publish.rs"]
mod publish;
#[path = "valkey/tikv.rs"]
mod tikv;
#[path = "valkey/usage.rs"]
mod usage;
#[path = "valkey/user.rs"]
mod user;
