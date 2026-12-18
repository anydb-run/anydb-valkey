//! `pcall`/`xpcall` protection stack and error unwinding.
//!
//! Protections live on call frames, outermost first, so nested
//! `pcall(pcall, ...)` and `xpcall(pcall, ...)` keep every result prefix.
//! The asynchronous host path parks the same stack beside the suspended call.

use core::mem::take;
use std::rc::Rc;

use super::{
  Ctx, deliver, fatal_error,
  meta::{MAX_META_DEPTH, metamethod},
  native::{error_value, invoke_native},
};
use crate::{
  Error, Result,
  builtin::Native,
  host::LuaHost,
  proto::MAX_CALL_DEPTH,
  rt::{Frame, Protect, RetTarget, Thread, Value},
};

/// Prepends the normal-return marker of every enclosing protection.
///
/// A protection stack is stored outermost first, so the markers are spliced
/// before the results in one pass in the same order, instead of shifting the
/// whole list once per enclosing protection.
pub(super) fn prefix_return(value_li: &mut Vec<Value>, guard_li: &[Protect]) {
  let marker_li = guard_li
    .iter()
    .map(|protect| Value::Bool(!matches!(protect, Protect::Handler)));
  value_li.splice(0..0, marker_li);
}

/// Applies the innermost protection of `guard_li` to one non-fatal error.
///
/// The remaining protections wrap the result as a normal return, which mirrors
/// `pcall(pcall, ...)` and `xpcall(pcall, ...)` nesting.
pub(super) fn catch_error<H: LuaHost>(
  thread: &mut Thread,
  ctx: &mut Ctx<'_, H>,
  mut guard_li: Vec<Protect>,
  err: Error,
  ret: RetTarget,
) -> Result<()> {
  if fatal_error(&err) {
    return Err(err);
  }
  let Some(protect) = guard_li.pop() else {
    return Err(err);
  };
  match protect {
    Protect::PCall => {
      let mut value_li = vec![Value::Bool(false), error_value(&err)];
      prefix_return(&mut value_li, &guard_li);
      deliver(thread, ret, value_li)
    }
    Protect::Xpcall(handler) => {
      match start_handler(
        thread,
        ctx,
        handler,
        error_value(&err),
        ret,
        guard_li.clone(),
      ) {
        Ok(()) => Ok(()),
        Err(next) => catch_error(thread, ctx, guard_li, next, ret),
      }
    }
    Protect::Handler => {
      if guard_li.is_empty() {
        Err(err)
      } else {
        catch_error(thread, ctx, guard_li, err, ret)
      }
    }
  }
}

/// Runs one `xpcall` handler over an error value.
///
/// `enclosing_li` holds the protections stacked outside the failing `xpcall`,
/// outermost first; the handler frame itself is marked with
/// [`Protect::Handler`] so its result is prefixed with `false`.
pub(super) fn start_handler<H: LuaHost>(
  thread: &mut Thread,
  ctx: &mut Ctx<'_, H>,
  mut handler: Value,
  message: Value,
  ret: RetTarget,
  enclosing_li: Vec<Protect>,
) -> Result<()> {
  let mut arg_li = vec![message];
  for _ in 0..MAX_META_DEPTH {
    match handler {
      Value::Func(closure) => {
        if thread.frame_li.len() >= MAX_CALL_DEPTH {
          return catch_error(thread, ctx, enclosing_li, Error::StackOverflow, ret);
        }
        let mut frame = match Frame::new(
          Rc::clone(&closure.proto),
          take(&mut arg_li),
          closure.up_li.clone(),
          ret,
        ) {
          Ok(frame) => frame,
          Err(err) => return catch_error(thread, ctx, enclosing_li, err, ret),
        };
        frame.protect_li = enclosing_li;
        frame.protect_li.push(Protect::Handler);
        thread.frame_li.push(frame);
        return Ok(());
      }
      Value::Native(native) => {
        if matches!(native, Native::RedisCall | Native::RedisPCall) {
          return catch_error(
            thread,
            ctx,
            enclosing_li,
            Error::Runtime("xpcall handler cannot run an async host call"),
            ret,
          );
        }
        return match invoke_native(thread, ctx, native, &arg_li) {
          Ok(mut value_li) => {
            let mut guard_li = enclosing_li;
            guard_li.push(Protect::Handler);
            prefix_return(&mut value_li, &guard_li);
            deliver(thread, ret, value_li)
          }
          Err(err) => catch_error(thread, ctx, enclosing_li, err, ret),
        };
      }
      Value::Table(_) => {
        ctx.charge()?;
        let Some(meta) = metamethod(ctx, &handler, "__call") else {
          return catch_error(
            thread,
            ctx,
            enclosing_li,
            Error::Runtime("attempt to call a table value"),
            ret,
          );
        };
        let mut call_arg = Vec::with_capacity(arg_li.len() + 1);
        call_arg.push(handler.clone());
        call_arg.append(&mut arg_li);
        arg_li = call_arg;
        handler = meta;
      }
      Value::Nil | Value::Bool(_) | Value::Number(_) | Value::Str(_) | Value::Thread(_) => {
        return catch_error(
          thread,
          ctx,
          enclosing_li,
          Error::Runtime("attempt to call a non-function value"),
          ret,
        );
      }
    }
  }
  catch_error(
    thread,
    ctx,
    enclosing_li,
    Error::Runtime("metamethod chain is too deep"),
    ret,
  )
}
