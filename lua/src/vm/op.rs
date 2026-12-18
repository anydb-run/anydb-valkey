//! Instruction dispatch and call/return machinery.

use core::mem::take;
use std::rc::Rc;

use super::{
  CallSpec, Ctx, ExecState, deliver, drive_until, frame, frame_mut,
  meta::{
    ArithOp, CmpOp, MAX_META_DEPTH, arith, compare, concat, get_table, len_value, metamethod,
    set_table, unary_minus,
  },
  native::invoke_native,
  protect::{catch_error, prefix_return},
  reg, set_reg, value_public,
};
use crate::{
  Error, Result,
  builtin::Native,
  host::{HostCall, LuaHost},
  proto::{Instr, MAX_CALL_DEPTH, MAX_STACK, UpDesc, is_multi, multi_fixed},
  rt::{Closure, Frame, Key, Protect, ResumeSlot, RetTarget, Table, Thread, ThreadStatus, Value},
};

/// How one call instruction resolved.
enum CallFlow {
  /// The call completed synchronously.
  Continue,
  /// The coroutine yielded at a native `coroutine.yield`.
  Yielded,
  /// An async host command is now pending.
  HostCall,
}

/// Destination of one protected call plus the protections stacked outside it.
struct ProtectSpec {
  dst: u32,
  retc: u32,
  guard_li: Vec<Protect>,
}

pub(super) fn step<H: LuaHost>(thread: &mut Thread, ctx: &mut Ctx<'_, H>) -> Result<ExecState> {
  if thread.status == ThreadStatus::Dead {
    return Ok(ExecState::Done);
  }
  if thread.frame_li.is_empty() {
    thread.status = ThreadStatus::Dead;
    return Ok(ExecState::Done);
  }
  ctx.charge()?;
  let fetched = {
    let Some(current) = thread.frame_li.last_mut() else {
      return Ok(ExecState::Done);
    };
    match current.proto.code.get(current.pc).copied() {
      Some(instr) => {
        current.pc += 1;
        Some((instr, Rc::clone(&current.proto), current.pc - 1))
      }
      None => None,
    }
  };
  let Some((instr, proto, old_pc)) = fetched else {
    return finish_return(thread, Vec::new());
  };
  match instr {
    Instr::LoadNil(dst) => set_reg(thread, dst, Value::Nil)?,
    Instr::LoadBool(dst, raw) => set_reg(thread, dst, Value::Bool(raw))?,
    Instr::LoadInt(dst, raw) => set_reg(thread, dst, Value::Number(raw as f64))?,
    Instr::LoadConst(dst, kidx) => {
      let value = proto
        .const_li
        .get(kidx as usize)
        .ok_or(Error::Constant(kidx as usize))?;
      set_reg(thread, dst, Value::from_public(value))?;
    }
    Instr::Move(dst, src) => {
      let value = reg(thread, src)?;
      set_reg(thread, dst, value)?;
    }
    Instr::Add(dst, lhs, rhs) => {
      let (left, right) = (reg(thread, lhs)?, reg(thread, rhs)?);
      let value = arith(thread, ctx, ArithOp::Add, left, right)?;
      set_reg(thread, dst, value)?;
    }
    Instr::Sub(dst, lhs, rhs) => {
      let (left, right) = (reg(thread, lhs)?, reg(thread, rhs)?);
      let value = arith(thread, ctx, ArithOp::Sub, left, right)?;
      set_reg(thread, dst, value)?;
    }
    Instr::Mul(dst, lhs, rhs) => {
      let (left, right) = (reg(thread, lhs)?, reg(thread, rhs)?);
      let value = arith(thread, ctx, ArithOp::Mul, left, right)?;
      set_reg(thread, dst, value)?;
    }
    Instr::Div(dst, lhs, rhs) => {
      let (left, right) = (reg(thread, lhs)?, reg(thread, rhs)?);
      let value = arith(thread, ctx, ArithOp::Div, left, right)?;
      set_reg(thread, dst, value)?;
    }
    Instr::Mod(dst, lhs, rhs) => {
      let (left, right) = (reg(thread, lhs)?, reg(thread, rhs)?);
      let value = arith(thread, ctx, ArithOp::Mod, left, right)?;
      set_reg(thread, dst, value)?;
    }
    Instr::Pow(dst, lhs, rhs) => {
      let (left, right) = (reg(thread, lhs)?, reg(thread, rhs)?);
      let value = arith(thread, ctx, ArithOp::Pow, left, right)?;
      set_reg(thread, dst, value)?;
    }
    Instr::Eq(dst, lhs, rhs) => {
      let (left, right) = (reg(thread, lhs)?, reg(thread, rhs)?);
      let value = compare(thread, ctx, CmpOp::Eq, left, right)?;
      set_reg(thread, dst, Value::Bool(value))?;
    }
    Instr::Lt(dst, lhs, rhs) => {
      let (left, right) = (reg(thread, lhs)?, reg(thread, rhs)?);
      let value = compare(thread, ctx, CmpOp::Lt, left, right)?;
      set_reg(thread, dst, Value::Bool(value))?;
    }
    Instr::Le(dst, lhs, rhs) => {
      let (left, right) = (reg(thread, lhs)?, reg(thread, rhs)?);
      let value = compare(thread, ctx, CmpOp::Le, left, right)?;
      set_reg(thread, dst, Value::Bool(value))?;
    }
    Instr::Not(dst, src) => {
      let value = reg(thread, src)?;
      set_reg(thread, dst, Value::Bool(!value.truthy()))?;
    }
    Instr::Unm(dst, src) => {
      let value = reg(thread, src)?;
      let value = unary_minus(thread, ctx, value)?;
      set_reg(thread, dst, value)?;
    }
    Instr::Len(dst, src) => {
      let value = reg(thread, src)?;
      let value = len_value(thread, ctx, value)?;
      set_reg(thread, dst, value)?;
    }
    Instr::Concat(dst, lhs, rhs) => {
      let (left, right) = (reg(thread, lhs)?, reg(thread, rhs)?);
      let value = concat(thread, ctx, left, right)?;
      set_reg(thread, dst, value)?;
    }
    Instr::GetGlobal(dst, kidx) => {
      let value = proto
        .const_li
        .get(kidx as usize)
        .ok_or(Error::Constant(kidx as usize))?;
      let key = Key::from_value(&Value::from_public(value))
        .ok_or(Error::Runtime("global name must be a string"))?;
      let global = ctx.global();
      let value = get_table(thread, ctx, Value::Table(global), key.to_value())?;
      set_reg(thread, dst, value)?;
    }
    Instr::SetGlobal(kidx, src) => {
      let name = proto
        .const_li
        .get(kidx as usize)
        .ok_or(Error::Constant(kidx as usize))?;
      let key = Value::from_public(name);
      let value = reg(thread, src)?;
      let global = ctx.global();
      set_table(thread, ctx, Value::Table(global), key, value)?;
    }
    Instr::GetTable(dst, table, key) => {
      let (table, key) = (reg(thread, table)?, reg(thread, key)?);
      let value = get_table(thread, ctx, table, key)?;
      set_reg(thread, dst, value)?;
    }
    Instr::SetTable(table, key, value) => {
      let (table, key, value) = (reg(thread, table)?, reg(thread, key)?, reg(thread, value)?);
      set_table(thread, ctx, table, key, value)?;
    }
    Instr::GetUpval(dst, idx) => {
      let value = frame(thread)?
        .up_li
        .get(idx as usize)
        .map(|cell| cell.borrow().clone())
        .ok_or(Error::Runtime("upvalue index is out of range"))?;
      set_reg(thread, dst, value)?;
    }
    Instr::SetUpval(idx, src) => {
      let value = reg(thread, src)?;
      let cell = frame(thread)?
        .up_li
        .get(idx as usize)
        .cloned()
        .ok_or(Error::Runtime("upvalue index is out of range"))?;
      *cell.borrow_mut() = value;
    }
    Instr::NewTable(dst) => set_reg(thread, dst, Value::Table(Table::new_shared()))?,
    Instr::TableAppend(dst, start, cnt) => {
      let table = reg(thread, dst)?;
      let Value::Table(table) = table else {
        return Err(Error::Runtime("table append on a non-table"));
      };
      if table.borrow().is_readonly() {
        return Err(Error::Runtime("attempt to modify a read-only table"));
      }
      let total = if is_multi(cnt) {
        multi_fixed(cnt) + thread.multi_cnt
      } else {
        cnt
      }
      .min(MAX_STACK as u32);
      let mut item_li = Vec::with_capacity(total as usize);
      for idx in 0..total {
        item_li.push(reg(thread, start + idx)?);
      }
      let mut table = table.borrow_mut();
      let first = table.length() + 1;
      for (offset, item) in item_li.into_iter().enumerate() {
        table.raw_set(
          Key::Number(f64::from(first + offset as u32).to_bits()),
          item,
        );
      }
    }
    Instr::SetList(dst, start, cnt, base) => {
      let table = reg(thread, dst)?;
      let Value::Table(table) = table else {
        return Err(Error::Runtime("list store on a non-table"));
      };
      if table.borrow().is_readonly() {
        return Err(Error::Runtime("attempt to modify a read-only table"));
      }
      let total = if is_multi(cnt) {
        multi_fixed(cnt) + thread.multi_cnt
      } else {
        cnt
      }
      .min(MAX_STACK as u32);
      let mut item_li = Vec::with_capacity(total as usize);
      for idx in 0..total {
        item_li.push(reg(thread, start + idx)?);
      }
      let mut table = table.borrow_mut();
      for (offset, item) in item_li.into_iter().enumerate() {
        table.raw_set(Key::Number(f64::from(base + offset as u32).to_bits()), item);
      }
    }
    Instr::Closure(dst, child_idx) => {
      let child = proto
        .child_li
        .get(child_idx as usize)
        .cloned()
        .ok_or(Error::Runtime("child prototype index is out of range"))?;
      let mut up_li = Vec::with_capacity(child.up_desc_li.len());
      for desc in &child.up_desc_li {
        match desc {
          UpDesc::Local(idx) => {
            let cell = frame_mut(thread)?.capture(*idx)?;
            up_li.push(cell);
          }
          UpDesc::Upval(idx) => {
            let cell = frame(thread)?
              .up_li
              .get(*idx as usize)
              .cloned()
              .ok_or(Error::Runtime("upvalue index is out of range"))?;
            up_li.push(cell);
          }
        }
      }
      let closure = Closure {
        proto: child,
        up_li,
      };
      set_reg(thread, dst, Value::Func(Rc::new(closure)))?;
    }
    Instr::Call(dst, func, base, argc, retc) => {
      let spec = CallSpec {
        dst,
        func,
        base,
        argc,
        retc,
      };
      match do_call(thread, ctx, spec)? {
        CallFlow::Continue => {}
        CallFlow::Yielded => return Ok(ExecState::Yielded),
        CallFlow::HostCall => return Ok(ExecState::HostCall),
      }
    }
    Instr::Vararg(dst, cnt) => {
      let var_arg_li = frame(thread)?.var_arg_li.clone();
      let total = if is_multi(cnt) {
        thread.multi_cnt = var_arg_li.len() as u32;
        var_arg_li.len()
      } else {
        cnt as usize
      };
      for idx in 0..total {
        let value = var_arg_li.get(idx).cloned().unwrap_or_default();
        frame_mut(thread)?.set_reg_grow(dst + idx as u32, value)?;
      }
    }
    Instr::Pick(dst, start, idx) => {
      let value = if idx < thread.multi_cnt {
        reg(thread, start + idx)?
      } else {
        Value::Nil
      };
      set_reg(thread, dst, value)?;
    }
    Instr::Return(src) => {
      let value = reg(thread, src)?;
      return finish_return(thread, vec![value]);
    }
    Instr::ReturnRange(start, cnt) => {
      let total = if is_multi(cnt) {
        multi_fixed(cnt) + thread.multi_cnt
      } else {
        cnt
      }
      .min(MAX_STACK as u32);
      let mut value_li = Vec::with_capacity(total as usize);
      for idx in 0..total {
        value_li.push(reg(thread, start + idx)?);
      }
      return finish_return(thread, value_li);
    }
    Instr::Jump(target) => {
      let target = check_jump(proto.code.len(), target)?;
      frame_mut(thread)?.pc = target;
      if target <= old_pc {
        ctx.back_edge()?;
      }
    }
    Instr::JumpIfFalse(cond, target) => {
      if !reg(thread, cond)?.truthy() {
        let target = check_jump(proto.code.len(), target)?;
        frame_mut(thread)?.pc = target;
        if target <= old_pc {
          ctx.back_edge()?;
        }
      }
    }
    Instr::JumpIfTrue(cond, target) => {
      if reg(thread, cond)?.truthy() {
        let target = check_jump(proto.code.len(), target)?;
        frame_mut(thread)?.pc = target;
        if target <= old_pc {
          ctx.back_edge()?;
        }
      }
    }
    Instr::JumpIfNil(cond, target) => {
      if matches!(reg(thread, cond)?, Value::Nil) {
        let target = check_jump(proto.code.len(), target)?;
        frame_mut(thread)?.pc = target;
        if target <= old_pc {
          ctx.back_edge()?;
        }
      }
    }
    Instr::Close(from) => frame_mut(thread)?.close(from),
  }
  Ok(ExecState::Running)
}

fn check_jump(code_len: usize, target: u32) -> Result<usize> {
  let target = target as usize;
  if target >= code_len {
    return Err(Error::Runtime("bytecode jump target is out of range"));
  }
  Ok(target)
}

pub(super) fn write_result(
  target: &mut Frame,
  dst: u32,
  cnt: u32,
  value_li: &[Value],
  multi_cnt: &mut u32,
) -> Result<()> {
  if cnt == 0 {
    *multi_cnt = 0;
    return Ok(());
  }
  if is_multi(cnt) {
    *multi_cnt = value_li.len() as u32;
    if value_li.is_empty() {
      target.set_reg_grow(dst, Value::Nil)?;
    }
    for (idx, value) in value_li.iter().enumerate() {
      target.set_reg_grow(dst + idx as u32, value.clone())?;
    }
    return Ok(());
  }
  *multi_cnt = 0;
  for idx in 0..cnt {
    let value = value_li.get(idx as usize).cloned().unwrap_or_default();
    target.set_reg_grow(dst + idx, value)?;
  }
  Ok(())
}

fn finish_return(thread: &mut Thread, mut value_li: Vec<Value>) -> Result<ExecState> {
  let Some(callee) = thread.frame_li.pop() else {
    thread.status = ThreadStatus::Dead;
    return Ok(ExecState::Done);
  };
  prefix_return(&mut value_li, &callee.protect_li);
  if let RetTarget::Capture(slot) = callee.ret {
    if let Some(entry) = thread.capture_li.get_mut(slot) {
      *entry = value_li;
    }
    return Ok(ExecState::Running);
  }
  let RetTarget::Register { dst, cnt } = callee.ret else {
    return Ok(ExecState::Running);
  };
  let Thread {
    frame_li,
    multi_cnt,
    ret_li,
    status,
    ..
  } = thread;
  let Some(caller) = frame_li.last_mut() else {
    *ret_li = value_li;
    *status = ThreadStatus::Dead;
    return Ok(ExecState::Done);
  };
  write_result(caller, dst, cnt, &value_li, multi_cnt)?;
  Ok(ExecState::Running)
}

fn arg_count(thread: &Thread, argc: u32) -> u32 {
  if is_multi(argc) {
    multi_fixed(argc) + thread.multi_cnt
  } else {
    argc
  }
}

fn do_call<H: LuaHost>(
  thread: &mut Thread,
  ctx: &mut Ctx<'_, H>,
  spec: CallSpec,
) -> Result<CallFlow> {
  let CallSpec {
    dst,
    func: func_reg,
    base,
    argc,
    retc,
  } = spec;
  let func = reg(thread, func_reg)?;
  let total = arg_count(thread, argc).min(MAX_STACK as u32);
  let mut arg_li = Vec::with_capacity(total as usize);
  for idx in 0..total {
    arg_li.push(reg(thread, base + idx)?);
  }
  if matches!(func, Value::Native(Native::CoroutineYield)) {
    if thread
      .frame_li
      .iter()
      .any(|item| !item.protect_li.is_empty())
    {
      return Err(Error::Runtime("attempt to yield across a C-call boundary"));
    }
    let frame_idx = thread.frame_li.len() - 1;
    thread.yield_li = arg_li;
    thread.resume = Some(ResumeSlot {
      frame: frame_idx,
      dst,
      cnt: retc,
    });
    thread.status = ThreadStatus::Suspended;
    return Ok(CallFlow::Yielded);
  }
  if let Value::Native(native @ (Native::PCall | Native::Xpcall)) = func {
    return begin_protect(thread, ctx, native, arg_li, dst, retc);
  }
  if let Value::Native(native @ (Native::RedisCall | Native::RedisPCall)) = func {
    let cmd = arg_li.first().cloned().unwrap_or_default();
    let Some(mut cmd) = cmd.to_bytes() else {
      return Err(Error::Runtime("redis command name must be a string"));
    };
    cmd.make_ascii_uppercase();
    let host_arg_li = arg_li.iter().skip(1).map(value_public).collect();
    thread.pending = Some(HostCall {
      cmd,
      arg_li: host_arg_li,
      is_pcall: native == Native::RedisPCall,
      dst,
      retc,
    });
    return Ok(CallFlow::HostCall);
  }
  match func.clone() {
    Value::Native(native) => {
      let value_li = invoke_native(thread, ctx, native, &arg_li)?;
      let Thread {
        frame_li,
        multi_cnt,
        ..
      } = thread;
      let Some(caller) = frame_li.last_mut() else {
        return Err(Error::Runtime("lua frame stack is empty"));
      };
      write_result(caller, dst, retc, &value_li, multi_cnt)?;
      Ok(CallFlow::Continue)
    }
    Value::Func(closure) => {
      if thread.frame_li.len() >= MAX_CALL_DEPTH {
        return Err(Error::StackOverflow);
      }
      let frame = Frame::new(
        Rc::clone(&closure.proto),
        arg_li,
        closure.up_li.clone(),
        RetTarget::Register { dst, cnt: retc },
      )?;
      thread.frame_li.push(frame);
      Ok(CallFlow::Continue)
    }
    Value::Table(_) => {
      let value_li = call_sync(thread, ctx, func, arg_li)?;
      let Thread {
        frame_li,
        multi_cnt,
        ..
      } = thread;
      let Some(caller) = frame_li.last_mut() else {
        return Err(Error::Runtime("lua frame stack is empty"));
      };
      write_result(caller, dst, retc, &value_li, multi_cnt)?;
      Ok(CallFlow::Continue)
    }
    Value::Nil | Value::Bool(_) | Value::Number(_) | Value::Str(_) | Value::Thread(_) => {
      Err(Error::Runtime("attempt to call a non-function value"))
    }
  }
}

/// Starts one protected `pcall`/`xpcall` call on the main frame stack.
fn begin_protect<H: LuaHost>(
  thread: &mut Thread,
  ctx: &mut Ctx<'_, H>,
  native: Native,
  arg_li: Vec<Value>,
  dst: u32,
  retc: u32,
) -> Result<CallFlow> {
  protect_call(
    thread,
    ctx,
    native,
    arg_li,
    ProtectSpec {
      dst,
      retc,
      guard_li: Vec::new(),
    },
  )
}

/// Starts one protected call, stacking the spec's protections outermost first.
///
/// The target may itself be a native `pcall`/`xpcall`; the recursion stacks a
/// second protection on the same frame so `pcall(pcall, ...)` keeps both
/// result prefixes. A direct `redis.call` target parks its reply together with
/// the whole protection stack, which keeps nesting asynchronous.
fn protect_call<H: LuaHost>(
  thread: &mut Thread,
  ctx: &mut Ctx<'_, H>,
  native: Native,
  arg_li: Vec<Value>,
  spec: ProtectSpec,
) -> Result<CallFlow> {
  let ProtectSpec {
    dst,
    retc,
    mut guard_li,
  } = spec;
  let is_pcall = native == Native::PCall;
  let mut target = arg_li.first().cloned().unwrap_or_default();
  let start = if is_pcall { 1 } else { 2 };
  let mut args = arg_li.get(start..).unwrap_or_default().to_vec();
  guard_li.push(if is_pcall {
    Protect::PCall
  } else {
    Protect::Xpcall(arg_li.get(1).cloned().unwrap_or_default())
  });
  let ret = RetTarget::Register { dst, cnt: retc };
  for _ in 0..MAX_META_DEPTH {
    match target {
      Value::Func(closure) => {
        if thread.frame_li.len() >= MAX_CALL_DEPTH {
          return protect_error(thread, ctx, guard_li, Error::StackOverflow, ret);
        }
        let mut frame = match Frame::new(
          Rc::clone(&closure.proto),
          take(&mut args),
          closure.up_li.clone(),
          ret,
        ) {
          Ok(frame) => frame,
          Err(err) => return protect_error(thread, ctx, guard_li, err, ret),
        };
        frame.protect_li = guard_li;
        thread.frame_li.push(frame);
        return Ok(CallFlow::Continue);
      }
      Value::Native(item @ (Native::PCall | Native::Xpcall)) => {
        return protect_call(
          thread,
          ctx,
          item,
          args,
          ProtectSpec {
            dst,
            retc,
            guard_li,
          },
        );
      }
      Value::Native(item) => {
        if matches!(item, Native::RedisCall | Native::RedisPCall) {
          let cmd = args.first().cloned().unwrap_or_default();
          let Some(mut cmd) = cmd.to_bytes() else {
            return protect_error(
              thread,
              ctx,
              guard_li,
              Error::Runtime("redis command name must be a string"),
              ret,
            );
          };
          cmd.make_ascii_uppercase();
          let host_arg_li = args.iter().skip(1).map(value_public).collect();
          thread.pending = Some(HostCall {
            cmd,
            arg_li: host_arg_li,
            is_pcall: item == Native::RedisPCall,
            dst,
            retc,
          });
          thread.pending_protect_li = guard_li;
          return Ok(CallFlow::HostCall);
        }
        return match invoke_native(thread, ctx, item, &args) {
          Ok(mut value_li) => {
            prefix_return(&mut value_li, &guard_li);
            deliver(thread, ret, value_li)?;
            Ok(CallFlow::Continue)
          }
          Err(err) => protect_error(thread, ctx, guard_li, err, ret),
        };
      }
      Value::Table(_) => {
        ctx.charge()?;
        let Some(meta) = metamethod(ctx, &target, "__call") else {
          return protect_error(
            thread,
            ctx,
            guard_li,
            Error::Runtime("attempt to call a table value"),
            ret,
          );
        };
        let mut call_arg = Vec::with_capacity(args.len() + 1);
        call_arg.push(target.clone());
        call_arg.append(&mut args);
        args = call_arg;
        target = meta;
      }
      Value::Nil | Value::Bool(_) | Value::Number(_) | Value::Str(_) | Value::Thread(_) => {
        return protect_error(
          thread,
          ctx,
          guard_li,
          Error::Runtime("attempt to call a non-function value"),
          ret,
        );
      }
    }
  }
  protect_error(
    thread,
    ctx,
    guard_li,
    Error::Runtime("metamethod chain is too deep"),
    ret,
  )
}

/// Routes one protected-call setup error through the protection stack.
fn protect_error<H: LuaHost>(
  thread: &mut Thread,
  ctx: &mut Ctx<'_, H>,
  guard_li: Vec<Protect>,
  err: Error,
  ret: RetTarget,
) -> Result<CallFlow> {
  catch_error(thread, ctx, guard_li, err, ret)?;
  Ok(CallFlow::Continue)
}

pub(super) fn call_sync<H: LuaHost>(
  thread: &mut Thread,
  ctx: &mut Ctx<'_, H>,
  mut func: Value,
  mut arg_li: Vec<Value>,
) -> Result<Vec<Value>> {
  let saved = thread.multi_cnt;
  let out = call_sync_inner(thread, ctx, &mut func, &mut arg_li);
  thread.multi_cnt = saved;
  out
}

fn call_sync_inner<H: LuaHost>(
  thread: &mut Thread,
  ctx: &mut Ctx<'_, H>,
  func: &mut Value,
  arg_li: &mut Vec<Value>,
) -> Result<Vec<Value>> {
  for _ in 0..MAX_META_DEPTH {
    match func {
      Value::Native(native) => return invoke_native(thread, ctx, *native, arg_li),
      Value::Func(closure) => {
        if thread.frame_li.len() >= MAX_CALL_DEPTH {
          return Err(Error::StackOverflow);
        }
        let depth = thread.frame_li.len();
        let slot = thread.capture_li.len();
        thread.capture_li.push(Vec::new());
        let frame = Frame::new(
          Rc::clone(&closure.proto),
          take(arg_li),
          closure.up_li.clone(),
          RetTarget::Capture(slot),
        )?;
        thread.frame_li.push(frame);
        return match drive_until(thread, ctx, depth) {
          Ok(ExecState::Yielded) => {
            thread.frame_li.truncate(depth);
            thread.capture_li.truncate(slot);
            thread.status = ThreadStatus::Running;
            thread.resume = None;
            thread.yield_li.clear();
            Err(Error::Runtime("attempt to yield across a C-call boundary"))
          }
          Ok(ExecState::HostCall) => {
            thread.frame_li.truncate(depth);
            thread.capture_li.truncate(slot);
            thread.pending = None;
            Err(Error::Runtime(
              "attempt to suspend on a host call across a C-call boundary",
            ))
          }
          Ok(_) => {
            let out = thread.capture_li.get(slot).cloned().unwrap_or_default();
            thread.capture_li.truncate(slot);
            Ok(out)
          }
          Err(err) => {
            thread.frame_li.truncate(depth);
            thread.capture_li.truncate(slot);
            Err(err)
          }
        };
      }
      Value::Table(_) => {
        ctx.charge()?;
        let meta =
          metamethod(ctx, func, "__call").ok_or(Error::Runtime("attempt to call a table value"))?;
        let mut call_arg = Vec::with_capacity(arg_li.len() + 1);
        call_arg.push(func.clone());
        call_arg.append(arg_li);
        *arg_li = call_arg;
        *func = meta;
      }
      Value::Nil | Value::Bool(_) | Value::Number(_) | Value::Str(_) | Value::Thread(_) => {
        return Err(Error::Runtime("attempt to call a non-function value"));
      }
    }
  }
  Err(Error::Runtime("metamethod chain is too deep"))
}
