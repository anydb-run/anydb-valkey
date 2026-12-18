use core::future::{Future, ready};
use std::mem::take;

type CallLog = (Vec<u8>, Vec<LuaValue>);

use anydb_valkey_lua::{Error, LuaHost, LuaKey, LuaValue, LuaVm, Result, ScriptStore};
use hio_sync::AbortSource;

use crate::support::{array, block_on};

#[derive(Clone, Copy)]
enum Kind {
  Counts,
  ExtendLock,
  AddLog,
  Asynq,
  Redisson,
}

impl Default for EcoHost {
  fn default() -> Self {
    Self::new(Kind::Counts)
  }
}

struct EcoHost {
  kind: Kind,
  log: Vec<CallLog>,
}

impl EcoHost {
  fn new(kind: Kind) -> Self {
    Self {
      kind,
      log: Vec::new(),
    }
  }

  fn reply(&self, cmd: &[u8], arg_li: &[LuaValue]) -> Result<LuaValue> {
    let out = match (self.kind, cmd) {
      (Kind::Counts, b"LINDEX") => LuaValue::Bool(false),
      (Kind::Counts, b"LLEN") => {
        let key = arg_li
          .first()
          .and_then(LuaValue::as_bytes)
          .unwrap_or_default();
        LuaValue::Number(if key.ends_with(b"active") { 4.0 } else { 5.0 })
      }
      (Kind::Counts, b"ZCOUNT") => LuaValue::Number(7.0),
      (Kind::Counts, b"ZCARD") => LuaValue::Number(3.0),
      (Kind::Counts, b"RPOP") => LuaValue::text("0:marker"),
      (Kind::ExtendLock, b"GET") => LuaValue::text("token"),
      (Kind::ExtendLock, b"SET") => LuaValue::Number(1.0),
      (Kind::ExtendLock, b"SREM") => LuaValue::Number(1.0),
      (Kind::AddLog, b"EXISTS") => LuaValue::Number(1.0),
      (Kind::AddLog, b"RPUSH") => LuaValue::Number(5.0),
      (Kind::AddLog, b"LTRIM") => LuaValue::Number(1.0),
      (Kind::Asynq, b"LLEN") => LuaValue::Number(3.0),
      (Kind::Asynq, b"ZCARD") => LuaValue::Number(2.0),
      (Kind::Asynq, b"GET") => LuaValue::Bool(false),
      (Kind::Asynq, b"EXISTS") => LuaValue::Number(0.0),
      (Kind::Asynq, b"LRANGE") => array(vec![LuaValue::text("id1")]),
      (Kind::Asynq, b"HGET") => LuaValue::text("123"),
      (Kind::Asynq, b"SMEMBERS") => array(vec![LuaValue::text("g1")]),
      (Kind::Redisson, b"HGET") => match arg_li.get(1).and_then(LuaValue::as_bytes) {
        Some(b"rate") => LuaValue::text("10"),
        Some(b"interval") => LuaValue::text("1000"),
        Some(b"type") => LuaValue::text("1"),
        _ => LuaValue::Bool(false),
      },
      (Kind::Redisson, b"ZRANGE") => array(vec![
        LuaValue::bytes(&rate_limiter_blob()),
        LuaValue::text("1"),
      ]),
      (Kind::Redisson, b"ZREM") => LuaValue::Number(1.0),
      (Kind::Redisson, b"ZADD") => LuaValue::Number(1.0),
      (Kind::Redisson, b"GET") => LuaValue::Bool(false),
      (Kind::Redisson, b"SET") => LuaValue::Bool(true),
      (Kind::Redisson, b"PTTL") => LuaValue::Number(0.0),
      (Kind::Redisson, b"PEXPIRE") => LuaValue::Number(1.0),
      _ => return Err(Error::Runtime("unexpected command")),
    };
    Ok(out)
  }
}

impl LuaHost for EcoHost {
  fn call(
    &mut self,
    cmd: &[u8],
    arg_li: &[LuaValue],
  ) -> impl Future<Output = Result<LuaValue>> + '_ {
    self.log.push((cmd.to_vec(), arg_li.to_vec()));
    ready(self.reply(cmd, arg_li))
  }

  fn pcall(
    &mut self,
    cmd: &[u8],
    arg_li: &[LuaValue],
  ) -> impl Future<Output = Result<LuaValue>> + '_ {
    self.call(cmd, arg_li)
  }

  fn log(&mut self, _level: i32, _msg: &[u8]) {}
}

fn rate_limiter_blob() -> Vec<u8> {
  let mut out = vec![3u8];
  out.extend_from_slice(b"abc");
  out.extend_from_slice(&4u32.to_le_bytes());
  out
}

fn item(value: &LuaValue, idx: f64) -> LuaValue {
  match value {
    LuaValue::Table(table) => table
      .get_key(&LuaKey::number(idx))
      .cloned()
      .unwrap_or_default(),
    _ => LuaValue::Nil,
  }
}

fn run(kind: Kind, src: &str, keys: &[&str], args: &[&str]) -> (LuaValue, EcoHost) {
  let source = AbortSource::new();
  let abort = source.token();
  let mut vm = LuaVm::with_host(EcoHost::new(kind));
  let mut store = ScriptStore::new();
  let key_li: Vec<Vec<u8>> = keys.iter().map(|raw| raw.as_bytes().to_vec()).collect();
  let arg_li: Vec<Vec<u8>> = args.iter().map(|raw| raw.as_bytes().to_vec()).collect();
  let out = block_on(store.eval(&mut vm, src.as_bytes(), &key_li, &arg_li, &abort))
    .unwrap_or_else(|err| panic!("script failed: {err}"));
  (out, take(vm.host_mut()))
}

#[test]
fn bullmq_get_counts_runs_unmodified() {
  let src = include_str!("../scripts/getCounts-1.lua");
  let (out, host) = run(
    Kind::Counts,
    src,
    &["bull:q:"],
    &["1", "wait", "delayed", "active"],
  );
  assert_eq!(item(&out, 1.0), LuaValue::Number(5.0));
  assert_eq!(item(&out, 2.0), LuaValue::Number(7.0));
  assert_eq!(item(&out, 3.0), LuaValue::Number(4.0));
  assert!(host.log.iter().any(|(cmd, _)| cmd == b"ZCOUNT"));
}

#[test]
fn bullmq_extend_lock_runs_unmodified() {
  let src = include_str!("../scripts/extendLock-2.lua");
  let (out, host) = run(
    Kind::ExtendLock,
    src,
    &["bull:q:lock", "bull:q:stalled"],
    &["token", "1000", "job1"],
  );
  assert_eq!(out, LuaValue::Number(1.0));
  assert!(host.log.iter().any(|(cmd, _)| cmd == b"SREM"));
}

#[test]
fn bullmq_add_log_runs_unmodified() {
  let src = include_str!("../scripts/addLog-2.lua");
  let (out, host) = run(
    Kind::AddLog,
    src,
    &["bull:q:job", "bull:q:logs"],
    &["job1", "hello", "10"],
  );
  assert_eq!(out, LuaValue::Number(5.0));
  assert!(host.log.iter().any(|(cmd, _)| cmd == b"LTRIM"));
}

#[test]
fn asynq_current_stats_runs_unmodified() {
  let src = include_str!("../scripts/asynq_current_stats.lua");
  let keys = [
    "asynq:q:pending",
    "asynq:q:active",
    "asynq:q:scheduled",
    "asynq:q:retry",
    "asynq:q:archived",
    "asynq:q:completed",
    "asynq:q:processed",
    "asynq:q:failed",
    "asynq:q:processed_total",
    "asynq:q:failed_total",
    "asynq:q:paused",
    "asynq:q:groups",
  ];
  let (out, _) = run(Kind::Asynq, src, &keys, &["asynq:task:", "asynq:group:"]);
  assert_eq!(item(&out, 4.0), LuaValue::Number(3.0));
  assert_eq!(item(&out, 6.0), LuaValue::Number(2.0));
  assert_eq!(item(&out, 24.0), LuaValue::text("123"));
  assert_eq!(item(&out, 26.0), LuaValue::Number(1.0));
  assert_eq!(item(&out, 28.0), LuaValue::Number(2.0));
}

#[test]
fn redisson_rate_limiter_release_runs_unmodified() {
  let src = include_str!("../scripts/redisson_rate_limiter_release.lua");
  let keys = [
    "rate:raw",
    "rate:value",
    "rate:client_value",
    "rate:permits",
    "rate:client_permits",
  ];
  let (_, host) = run(Kind::Redisson, src, &keys, &["2"]);
  let zadd = host
    .log
    .iter()
    .rev()
    .find(|(cmd, _)| cmd == b"ZADD")
    .expect("zadd");
  let payload = zadd.1.get(2).and_then(LuaValue::as_bytes).expect("payload");
  assert_eq!(payload.first(), Some(&3));
  assert_eq!(payload.get(1..4), Some(b"abc".as_slice()));
  assert_eq!(payload.get(4..8), Some(2u32.to_le_bytes().as_slice()));
  let set = host.log.iter().find(|(cmd, _)| cmd == b"SET").expect("set");
  assert_eq!(set.1.get(1), Some(&LuaValue::Number(10.0)));
}
