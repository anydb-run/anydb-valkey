use std::rc::Rc;

use anydb_valkey_lua::{Error, Instr, LuaKey, LuaProto, LuaTable, LuaValue, LuaVm, ScriptReply};
use anydb_valkey_proto::RespVersion;
use hio_sync::AbortSource;

use crate::support::{NullHost, block_on, new_vm};

fn arithmetic_proto() -> Rc<LuaProto> {
  Rc::new(LuaProto::new(
    vec![
      Instr::LoadInt(0, 2),
      Instr::LoadInt(1, 3),
      Instr::Add(2, 0, 1),
      Instr::Mul(2, 2, 0),
      Instr::Return(2),
    ],
    Vec::new(),
    4,
  ))
}

#[test]
fn executes_arithmetic_bytecode() {
  let source = AbortSource::new();
  let abort = source.token();
  let mut vm = new_vm();
  let result = block_on(vm.execute(&arithmetic_proto(), &abort)).unwrap();
  assert_eq!(result, LuaValue::Number(10.0));
}

#[test]
fn out_of_range_jump_targets_are_rejected() {
  let source = AbortSource::new();
  let abort = source.token();
  let proto = Rc::new(LuaProto::new(vec![Instr::Jump(9)], Vec::new(), 1));
  let mut vm = new_vm();
  assert!(matches!(
    block_on(vm.execute(&proto, &abort)),
    Err(Error::Runtime("bytecode jump target is out of range"))
  ));
}

#[test]
fn instruction_budget_stops_runaway_chunk() {
  let source = AbortSource::new();
  let abort = source.token();
  let mut vm = LuaVm::with_host_budget(NullHost, 2);
  assert!(matches!(
    block_on(vm.execute(&arithmetic_proto(), &abort)),
    Err(Error::BudgetExhausted)
  ));
}

#[test]
fn abort_token_cancels_execution() {
  let source = AbortSource::new();
  source.abort();
  let abort = source.token();
  let mut vm = new_vm();
  assert!(matches!(
    block_on(vm.execute(&arithmetic_proto(), &abort)),
    Err(Error::Base(_))
  ));
}

#[test]
fn globals_round_trip_through_the_vm() {
  let source = AbortSource::new();
  let abort = source.token();
  let proto = Rc::new(LuaProto::new(
    vec![
      Instr::GetGlobal(0, 0),
      Instr::SetGlobal(0, 0),
      Instr::Return(0),
    ],
    vec![LuaValue::text("counter")],
    2,
  ));
  let mut vm = new_vm();
  vm.set_global("counter", LuaValue::Number(7.0));
  assert_eq!(
    block_on(vm.execute(&proto, &abort)).unwrap(),
    LuaValue::Number(7.0)
  );
  assert_eq!(vm.global().get("counter"), Some(&LuaValue::Number(7.0)));
}

#[test]
fn table_and_reply_projection() {
  let mut table = LuaTable::new();
  table.set_key(LuaKey::number(1.0), LuaValue::Number(1.0));
  table.set_key(LuaKey::number(2.0), LuaValue::text("two"));
  assert_eq!(table.len(), 2);
  assert_eq!(table.array_len(), 2);
  assert!(table.get("missing").is_none());
  let value = LuaValue::Table(Box::new(table));
  let ScriptReply::Array(item_li) = value.reply(RespVersion::Resp2) else {
    panic!("table should project to an array");
  };
  assert_eq!(item_li.len(), 2);
  assert!(item_li.contains(&ScriptReply::Integer(1)));
  assert!(item_li.contains(&ScriptReply::Bulk(b"two".to_vec())));
  assert_eq!(
    LuaValue::text("x").reply(RespVersion::Resp2),
    ScriptReply::Bulk(b"x".to_vec())
  );
}

#[test]
fn truthiness_matches_lua_rules() {
  assert!(!LuaValue::Nil.truthy());
  assert!(!LuaValue::Bool(false).truthy());
  assert!(LuaValue::Bool(true).truthy());
  assert!(LuaValue::Number(0.0).truthy());
  assert!(LuaValue::text("").truthy());
}
