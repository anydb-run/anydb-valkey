use std::io::Write;

use hio::tcp::TcpListener;

use super::*;

fn receipt_reply(fields: &[&str]) -> Vec<u8> {
  let mut out = format!("*{}\r\n", fields.len()).into_bytes();
  for field in fields {
    out.extend_from_slice(format!("${}\r\n{}\r\n", field.len(), field).as_bytes());
  }
  out
}

fn org_receipt(namespace: &str, ticket: &str, db: &str) -> Vec<u8> {
  let login = format!("db_{db}");
  let user = db.parse::<u64>().unwrap() + 1;
  let role = db.parse::<u64>().unwrap() + 2;
  receipt_reply(&[
    "1",
    "42",
    namespace,
    ticket,
    "100",
    db,
    &user.to_string(),
    &role.to_string(),
    "valkey",
    "orders",
    "org-100",
    &login,
  ])
}

fn append_command(path: &Path, args: &[Vec<u8>]) {
  let mut log = fs::OpenOptions::new()
    .create(true)
    .append(true)
    .open(path)
    .expect("open command log");
  for (idx, arg) in args.iter().enumerate() {
    if idx > 0 {
      log.write_all(b"\x1f").unwrap();
    }
    log.write_all(arg).unwrap();
  }
  log.write_all(b"\n").unwrap();
  log.flush().unwrap();
}

pub(super) fn command_li(path: &Path) -> Vec<Vec<String>> {
  fs::read_to_string(path)
    .unwrap_or_default()
    .lines()
    .map(|line| line.split('\x1f').map(ToOwned::to_owned).collect())
    .collect()
}

pub(super) fn start_fake_valkey(
  scripted: Vec<Vec<u8>>,
) -> (TempDir, PathBuf, PathBuf, JoinHandle<()>) {
  let dir = tempdir_in("/tmp").unwrap();
  let path = dir.path().join("fake.sock");
  let seen = dir.path().join("seen.log");
  fs::write(&seen, b"").unwrap();
  let listener = UnixListener::bind(current_net_core(), &path).expect("bind fake valkey");
  let seen_path = seen.clone();
  let server = spawn_local(async move {
    let mut script = VecDeque::from(scripted);
    loop {
      let Ok(mut stream) = listener.accept().await else {
        continue;
      };
      while let Some(args) = read_request(&mut stream).await {
        if args.is_empty() {
          continue;
        }
        let name = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
        let reply = if name == "HELLO" {
          b"%0\r\n".to_vec()
        } else {
          append_command(&seen_path, &args);
          script
            .pop_front()
            .unwrap_or_else(|| b"-ERR unexpected\r\n".to_vec())
        };
        if !write_bytes(&mut stream, reply).await {
          break;
        }
      }
      if script.is_empty() {
        break;
      }
    }
  });
  (dir, path, seen, server)
}

#[hio::test]
async fn org_directory_methods_use_restricted_command_forms() {
  let (_dir, path, seen, _server) = start_fake_valkey(vec![
    org_receipt("5", "7", "9"),
    org_receipt("5", "7", "9"),
    b"_\r\n".to_vec(),
  ]);
  let mut conf = Conf::new();
  conf.unix(&path);
  let org = connect(conf, "admin@org-100", b"pw").await.unwrap();
  let created = org
    .create_org_db(
      OrgDbRequest {
        namespace: 5,
        ticket: 7,
        engine: "valkey",
        name: "orders",
      },
      b"verifier",
    )
    .await
    .unwrap();
  assert_eq!(created.source, 1);
  assert_eq!(created.binding, 42);
  assert_eq!(created.namespace, 5);
  assert_eq!(created.ticket, 7);
  assert_eq!(created.org, 100);
  assert_eq!(created.db, 9);
  assert_eq!(created.login, "db_9");
  assert_eq!(org.get_org_db(5, 7).await.unwrap(), Some(created));
  assert_eq!(org.get_org_db(5, 8).await.unwrap(), None);
  let sent = command_li(&seen);
  assert_eq!(
    sent[0],
    ["ANYDB.DB.CREATE", "5", "7", "valkey", "orders", "verifier"]
  );
  assert_eq!(sent[1], ["ANYDB.DB.GET", "5", "7"]);
  assert_eq!(sent[2], ["ANYDB.DB.GET", "5", "8"]);
}

#[hio::test]
async fn org_directory_methods_reject_forged_or_mismatched_receipts() {
  let (_dir, path, _, _server) = start_fake_valkey(vec![
    org_receipt("6", "7", "9"),
    org_receipt("5", "8", "9"),
    receipt_reply(&[
      "1", "42", "5", "7", "100", "9", "10", "11", "valkey", "orders", "org-100", "db_8",
    ]),
  ]);
  let mut conf = Conf::new();
  conf.unix(&path);
  let org = connect(conf, "admin@org-100", b"pw").await.unwrap();
  let mismatch = org
    .create_org_db(
      OrgDbRequest {
        namespace: 5,
        ticket: 7,
        engine: "valkey",
        name: "orders",
      },
      b"verifier",
    )
    .await
    .unwrap_err();
  assert!(matches!(mismatch, Error::Order), "{mismatch:?}");
  let mismatch = org.get_org_db(5, 7).await.unwrap_err();
  assert!(matches!(mismatch, Error::Order), "{mismatch:?}");
  assert!(
    org.get_org_db(5, 7).await.is_err(),
    "receipt fields that fail internal validation must be rejected"
  );
}

fn start_fake_tcp_valkey(scripted: Vec<Vec<u8>>) -> (TempDir, u16, PathBuf, JoinHandle<()>) {
  let dir = tempdir_in("/tmp").unwrap();
  let seen = dir.path().join("seen.log");
  fs::write(&seen, b"").unwrap();
  let listener =
    TcpListener::bind(current_net_core(), "127.0.0.1:0").expect("bind fake tcp valkey");
  let port = listener.local_addr().expect("addr").port();
  let seen_path = seen.clone();
  let server = spawn_local(async move {
    let mut script = VecDeque::from(scripted);
    loop {
      let Ok((mut stream, _)) = listener.accept().await else {
        continue;
      };
      while let Some(args) = read_request(&mut stream).await {
        if args.is_empty() {
          continue;
        }
        append_command(&seen_path, &args);
        let name = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
        let reply = if name == "AUTH" || name == "HELLO" || name == "PING" {
          b"+OK\r\n".to_vec()
        } else {
          script
            .pop_front()
            .unwrap_or_else(|| b"-ERR unexpected\r\n".to_vec())
        };
        if !write_bytes(&mut stream, reply).await {
          break;
        }
      }
      if script.is_empty() {
        break;
      }
    }
  });
  (dir, port, seen, server)
}

#[hio::test]
async fn org_management_valkey_cli_uses_restricted_arguments() {
  let (_dir, port, seen, _server) = start_fake_tcp_valkey(vec![
    org_receipt("5", "7", "9"),
    org_receipt("5", "7", "9"),
    b"_\r\n".to_vec(),
  ]);
  let created = valkey_cli(
    port,
    "admin@org-100",
    "pw",
    &["ANYDB.DB.CREATE", "5", "7", "valkey", "orders", "verifier"],
  )
  .await;
  let lines: Vec<&str> = created.lines().collect();
  assert_eq!(lines.len(), 12, "{created}");
  assert_eq!(lines[0], "1");
  assert_eq!(lines[1], "42");
  assert_eq!(lines[2], "5");
  assert_eq!(lines[3], "7");
  assert_eq!(lines[8], "valkey");
  assert_eq!(lines[9], "orders");
  assert_eq!(lines[11], "db_9");
  let fetched = valkey_cli(port, "admin@org-100", "pw", &["ANYDB.DB.GET", "5", "7"]).await;
  assert_eq!(fetched, created);
  let missing = valkey_cli(port, "admin@org-100", "pw", &["ANYDB.DB.GET", "5", "8"]).await;
  assert!(missing.is_empty(), "{missing:?}");
  let sent = command_li(&seen);
  assert_eq!(sent[0], ["AUTH", "admin@org-100", "pw"]);
  assert_eq!(
    sent[1],
    ["ANYDB.DB.CREATE", "5", "7", "valkey", "orders", "verifier"]
  );
  assert_eq!(sent[3], ["ANYDB.DB.GET", "5", "7"]);
  assert_eq!(sent[5], ["ANYDB.DB.GET", "5", "8"]);
}
