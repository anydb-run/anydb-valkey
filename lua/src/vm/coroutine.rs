//! Coroutine state machine and its builtins.

use core::mem::take;
use std::{cell::RefCell, rc::Rc};

use super::{
  Ctx, ExecState, drive, fatal_error,
  native::{error_value, invoke_native},
};
use crate::{
  Error, Result,
  builtin::Native,
  host::LuaHost,
  proto::{is_multi, multi},
  rt::{Frame, RetTarget, Thread, ThreadStatus, Value},
};

fn arg(arg_li: &[Value], idx: usize) -> Value {
  arg_li.get(idx).cloned().unwrap_or_default()
}

/// Dispatches one coroutine builtin; `None` means the native is unrelated.
pub(super) fn invoke<H: LuaHost>(
  _thread: &mut Thread,
  ctx: &mut Ctx<'_, H>,
  native: Native,
  arg_li: &[Value],
) -> Result<Option<Vec<Value>>> {
  match native {
    Native::CoroutineCreate => {
      let entry = arg(arg_li, 0);
      if !matches!(entry, Value::Func(_) | Value::Native(_)) {
        return Err(Error::Runtime("coroutine.create expects a function"));
      }
      let co = Rc::new(RefCell::new(Thread::suspended(entry)));
      Ok(Some(vec![Value::Thread(co)]))
    }
    Native::CoroutineResume => {
      let Value::Thread(co) = arg(arg_li, 0) else {
        return Err(Error::Runtime("coroutine.resume expects a coroutine"));
      };
      let rest = arg_li.get(1..).unwrap_or_default().to_vec();
      Ok(Some(resume(ctx, &co, rest)?))
    }
    Native::CoroutineStatus => {
      let Value::Thread(co) = arg(arg_li, 0) else {
        return Err(Error::Runtime("coroutine.status expects a coroutine"));
      };
      let is_running = ctx
        .running
        .as_ref()
        .is_some_and(|item| Rc::ptr_eq(item, &co));
      let status = match co.try_borrow() {
        Ok(thread) => match thread.status {
          ThreadStatus::Suspended => "suspended",
          ThreadStatus::Running if is_running => "running",
          ThreadStatus::Running => "normal",
          ThreadStatus::Dead => "dead",
        },
        Err(_) if is_running => "running",
        Err(_) => "normal",
      };
      Ok(Some(vec![Value::Str(Rc::from(status.as_bytes()))]))
    }
    Native::CoroutineRunning => Ok(Some(vec![
      ctx.running.clone().map_or(Value::Nil, Value::Thread),
    ])),
    Native::CoroutineYield => Err(Error::Runtime("attempt to yield across a C-call boundary")),
    _ => Ok(None),
  }
}

fn resume<H: LuaHost>(
  ctx: &mut Ctx<'_, H>,
  co_rc: &Rc<RefCell<Thread>>,
  arg_li: Vec<Value>,
) -> Result<Vec<Value>> {
  let Ok(mut co) = co_rc.try_borrow_mut() else {
    return Ok(vec![
      Value::Bool(false),
      Value::Str(Rc::from("cannot resume a running coroutine".as_bytes())),
    ]);
  };
  match co.status {
    ThreadStatus::Running => {
      return Ok(vec![
        Value::Bool(false),
        Value::Str(Rc::from("cannot resume a running coroutine".as_bytes())),
      ]);
    }
    ThreadStatus::Dead => {
      return Ok(vec![
        Value::Bool(false),
        Value::Str(Rc::from("cannot resume a dead coroutine".as_bytes())),
      ]);
    }
    ThreadStatus::Suspended => {}
  }
  let previous = ctx.running.replace(Rc::clone(co_rc));
  let out = resume_active(&mut co, ctx, arg_li);
  ctx.running = previous;
  out
}

fn resume_active<H: LuaHost>(
  co: &mut Thread,
  ctx: &mut Ctx<'_, H>,
  arg_li: Vec<Value>,
) -> Result<Vec<Value>> {
  if let Some(slot) = co.resume.take() {
    if let Some(frame) = co.frame_li.get_mut(slot.frame) {
      if is_multi(slot.cnt) {
        for (idx, value) in arg_li.iter().enumerate() {
          frame.set_reg_grow(slot.dst + idx as u32, value.clone())?;
        }
        co.multi_cnt = arg_li.len() as u32;
        if arg_li.is_empty() {
          frame.set_reg_grow(slot.dst, Value::Nil)?;
        }
      } else {
        for idx in 0..slot.cnt {
          let value = arg_li.get(idx as usize).cloned().unwrap_or_default();
          frame.set_reg_grow(slot.dst + idx, value)?;
        }
        co.multi_cnt = 0;
      }
    }
    co.status = ThreadStatus::Running;
  } else {
    let Some(entry) = co.entry.clone() else {
      co.status = ThreadStatus::Dead;
      return Ok(vec![
        Value::Bool(false),
        Value::Str(Rc::from("coroutine has no entry function".as_bytes())),
      ]);
    };
    co.status = ThreadStatus::Running;
    match entry {
      Value::Func(closure) => {
        let frame = Frame::new(
          Rc::clone(&closure.proto),
          arg_li,
          closure.up_li.clone(),
          RetTarget::Register {
            dst: 0,
            cnt: multi(0),
          },
        )?;
        co.frame_li.push(frame);
      }
      Value::Native(native) => {
        return match invoke_native(co, ctx, native, &arg_li) {
          Ok(value_li) => {
            co.status = ThreadStatus::Dead;
            let mut out = Vec::with_capacity(value_li.len() + 1);
            out.push(Value::Bool(true));
            out.extend(value_li);
            Ok(out)
          }
          Err(err) => {
            co.status = ThreadStatus::Dead;
            co.frame_li.clear();
            if fatal_error(&err) {
              Err(err)
            } else {
              Ok(vec![Value::Bool(false), error_value(&err)])
            }
          }
        };
      }
      _ => {
        co.status = ThreadStatus::Dead;
        return Ok(vec![
          Value::Bool(false),
          Value::Str(Rc::from("coroutine entry is not callable".as_bytes())),
        ]);
      }
    }
  }
  match drive(co, ctx) {
    Ok(ExecState::Done) => {
      co.status = ThreadStatus::Dead;
      let mut out = Vec::with_capacity(co.ret_li.len() + 1);
      out.push(Value::Bool(true));
      out.extend(take(&mut co.ret_li));
      Ok(out)
    }
    Ok(ExecState::Yielded) => {
      co.status = ThreadStatus::Suspended;
      let mut out = Vec::with_capacity(co.yield_li.len() + 1);
      out.push(Value::Bool(true));
      out.extend(take(&mut co.yield_li));
      Ok(out)
    }
    Ok(ExecState::Running | ExecState::HostCall) => {
      co.status = ThreadStatus::Dead;
      Ok(vec![
        Value::Bool(false),
        Value::Str(Rc::from(
          "coroutine cannot suspend on an async host call".as_bytes(),
        )),
      ])
    }
    Err(err) => {
      co.status = ThreadStatus::Dead;
      co.frame_li.clear();
      if fatal_error(&err) {
        return Err(err);
      }
      Ok(vec![Value::Bool(false), error_value(&err)])
    }
  }
}
