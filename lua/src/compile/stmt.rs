//! Statement compilation.

use super::{Compiler, LoopCtx, RetMode, Target, ValRange, VarRef, can_multi};
use crate::{
  Error, Result,
  ast::{Block, Expr, FuncBody, Stmt},
  proto::{Instr, multi},
};

impl Compiler {
  pub(super) fn stmt(&mut self, f: usize, stmt: &Stmt) -> Result<()> {
    match stmt {
      Stmt::Do(body) => self.block(f, body),
      Stmt::Assign(assign) => self.assign(f, &assign.target_li, &assign.value_li),
      Stmt::Local(local) => self.local_decl(f, &local.name_li, &local.value_li),
      Stmt::LocalFunc(name, body) => self.local_func(f, name, body),
      Stmt::Call(expr) => {
        let mark = self.func_li[f].next_reg;
        let dst = self.alloc(f)?;
        self.call_expr(f, expr, dst, RetMode::Zero)?;
        self.func_li[f].next_reg = mark;
        Ok(())
      }
      Stmt::While(while_stmt) => self.while_stmt(f, &while_stmt.cond, &while_stmt.body),
      Stmt::Repeat(repeat_stmt) => self.repeat_stmt(f, &repeat_stmt.body, &repeat_stmt.cond),
      Stmt::If(if_stmt) => self.if_stmt(f, &if_stmt.branch_li, if_stmt.else_body.as_ref()),
      Stmt::NumFor(num_for) => self.num_for(
        f,
        &num_for.name,
        (&num_for.start, &num_for.stop, num_for.step.as_ref()),
        &num_for.body,
      ),
      Stmt::GenFor(gen_for) => self.gen_for(f, &gen_for.name_li, &gen_for.expr_li, &gen_for.body),
      Stmt::Return(expr_li) => self.return_stmt(f, expr_li),
      Stmt::Break => self.break_stmt(f),
    }
  }

  fn push_loop(&mut self, f: usize) {
    let close_base = self.func_li.get(f).map_or(0, |state| state.next_reg);
    if let Some(state) = self.func_li.get_mut(f) {
      state.loop_li.push(LoopCtx {
        break_li: Vec::new(),
        close_base,
      });
    }
  }

  fn pop_loop(&mut self, f: usize, end: usize) {
    let Some(ctx) = self
      .func_li
      .get_mut(f)
      .and_then(|state| state.loop_li.pop())
    else {
      return;
    };
    self.patch_li(f, &ctx.break_li, end);
  }

  fn break_stmt(&mut self, f: usize) -> Result<()> {
    let Some(ctx) = self.func_li.get(f).and_then(|state| state.loop_li.last()) else {
      return Err(Error::Syntax(Box::from("'break' outside a loop")));
    };
    let close_base = ctx.close_base;
    self.emit(f, Instr::Close(close_base));
    let site = self.emit(f, Instr::Jump(0));
    if let Some(ctx) = self
      .func_li
      .get_mut(f)
      .and_then(|state| state.loop_li.last_mut())
    {
      ctx.break_li.push(site);
    }
    Ok(())
  }

  fn while_stmt(&mut self, f: usize, cond: &Expr, body: &Block) -> Result<()> {
    self.push_loop(f);
    let start = self.here(f);
    let mark = self.func_li[f].next_reg;
    let cond_reg = self.alloc(f)?;
    self.expr_to(f, cond, cond_reg)?;
    let fail = self.emit(f, Instr::JumpIfFalse(cond_reg, 0));
    self.func_li[f].next_reg = mark;
    self.block(f, body)?;
    self.emit(f, Instr::Jump(start as u32));
    let end = self.here(f);
    self.patch(f, fail, end);
    self.pop_loop(f, end);
    Ok(())
  }

  fn repeat_stmt(&mut self, f: usize, body: &Block, cond: &Expr) -> Result<()> {
    self.push_loop(f);
    self.push_scope(f);
    let start = self.here(f);
    self.stmt_li(f, body)?;
    let mark = self.func_li[f].next_reg;
    let cond_reg = self.alloc(f)?;
    self.expr_to(f, cond, cond_reg)?;
    let base = self
      .func_li
      .get(f)
      .and_then(|state| state.scope_li.last())
      .map(|scope| scope.base);
    if let Some(base) = base {
      self.emit(f, Instr::Close(base));
    }
    self.emit(f, Instr::JumpIfFalse(cond_reg, start as u32));
    self.func_li[f].next_reg = mark;
    self.pop_scope(f);
    let end = self.here(f);
    self.pop_loop(f, end);
    Ok(())
  }

  fn if_stmt(
    &mut self,
    f: usize,
    branch_li: &[(Expr, Block)],
    else_body: Option<&Block>,
  ) -> Result<()> {
    let mut end_li = Vec::new();
    for (idx, (cond, body)) in branch_li.iter().enumerate() {
      let mark = self.func_li[f].next_reg;
      let cond_reg = self.alloc(f)?;
      self.expr_to(f, cond, cond_reg)?;
      let fail = self.emit(f, Instr::JumpIfFalse(cond_reg, 0));
      self.func_li[f].next_reg = mark;
      self.block(f, body)?;
      if idx + 1 < branch_li.len() || else_body.is_some() {
        end_li.push(self.emit(f, Instr::Jump(0)));
      }
      let next = self.here(f);
      self.patch(f, fail, next);
    }
    if let Some(body) = else_body {
      self.block(f, body)?;
    }
    let end = self.here(f);
    self.patch_li(f, &end_li, end);
    Ok(())
  }

  fn num_for(
    &mut self,
    f: usize,
    name: &str,
    range: (&Expr, &Expr, Option<&Expr>),
    body: &Block,
  ) -> Result<()> {
    let (start, stop, step) = range;
    self.push_loop(f);
    self.push_scope(f);
    let zero = self.alloc(f)?;
    self.emit(f, Instr::LoadInt(zero, 0));
    let init = self.alloc(f)?;
    self.expr_to(f, start, init)?;
    self.emit(f, Instr::Add(init, init, zero));
    let limit = self.alloc(f)?;
    self.expr_to(f, stop, limit)?;
    self.emit(f, Instr::Add(limit, limit, zero));
    let step_reg = self.alloc(f)?;
    if let Some(expr) = step {
      self.expr_to(f, expr, step_reg)?;
    } else {
      self.emit(f, Instr::LoadInt(step_reg, 1));
    }
    self.emit(f, Instr::Add(step_reg, step_reg, zero));
    let neg = self.alloc(f)?;
    let cmp = self.alloc(f)?;
    let check = self.here(f);
    self.emit(f, Instr::Le(neg, step_reg, zero));
    let positive = self.emit(f, Instr::JumpIfFalse(neg, 0));
    self.emit(f, Instr::Lt(cmp, init, limit));
    let end_neg = self.emit(f, Instr::JumpIfTrue(cmp, 0));
    let to_body = self.emit(f, Instr::Jump(0));
    let pos = self.here(f);
    self.patch(f, positive, pos);
    self.emit(f, Instr::Le(cmp, init, limit));
    let end_pos = self.emit(f, Instr::JumpIfFalse(cmp, 0));
    let body_start = self.here(f);
    self.patch(f, to_body, body_start);
    let var = self.alloc(f)?;
    self.declare_local(f, name, var);
    self.push_scope(f);
    self.emit(f, Instr::Close(var));
    self.emit(f, Instr::Move(var, init));
    self.stmt_li(f, body)?;
    self.pop_scope(f);
    self.emit(f, Instr::Add(init, init, step_reg));
    self.emit(f, Instr::Jump(check as u32));
    let end = self.here(f);
    self.patch(f, end_neg, end);
    self.patch(f, end_pos, end);
    self.pop_loop(f, end);
    self.pop_scope(f);
    Ok(())
  }

  fn gen_for(
    &mut self,
    f: usize,
    name_li: &[Box<str>],
    expr_li: &[Expr],
    body: &Block,
  ) -> Result<()> {
    self.push_loop(f);
    self.push_scope(f);
    let func = self.alloc(f)?;
    let state = self.alloc(f)?;
    let ctrl = self.alloc(f)?;
    let mark = self.func_li[f].next_reg;
    let list = self.value_list(f, expr_li)?;
    for (idx, reg) in [func, state, ctrl].into_iter().enumerate() {
      self.emit_pick(f, &list, idx as u32, reg)?;
    }
    self.func_li[f].next_reg = mark;
    let result = self.alloc(f)?;
    let var_base = self.func_li[f].next_reg;
    for name in name_li {
      let reg = self.alloc(f)?;
      self.declare_local(f, name, reg);
    }
    let loop_start = self.here(f);
    self.emit(f, Instr::Call(result, func, state, 2, multi(0)));
    let done = self.emit(f, Instr::JumpIfNil(result, 0));
    self.emit(f, Instr::Move(ctrl, result));
    for idx in (0..name_li.len()).rev() {
      let var = var_base + idx as u32;
      self.emit(f, Instr::Close(var));
      self.emit(f, Instr::Pick(var, result, idx as u32));
    }
    self.push_scope(f);
    self.stmt_li(f, body)?;
    self.pop_scope(f);
    self.emit(f, Instr::Close(var_base));
    self.emit(f, Instr::Jump(loop_start as u32));
    let end = self.here(f);
    self.patch(f, done, end);
    self.pop_loop(f, end);
    self.pop_scope(f);
    Ok(())
  }

  fn local_decl(&mut self, f: usize, name_li: &[Box<str>], value_li: &[Expr]) -> Result<()> {
    let base = self.func_li[f].next_reg;
    let mut reg_li = Vec::with_capacity(name_li.len());
    for _ in name_li {
      reg_li.push(self.alloc(f)?);
    }
    if value_li.is_empty() {
      for (&reg, name) in reg_li.iter().zip(name_li.iter()) {
        self.emit(f, Instr::LoadNil(reg));
        self.declare_local(f, name, reg);
      }
    } else {
      let list = self.value_list(f, value_li)?;
      for (idx, (&reg, name)) in reg_li.iter().zip(name_li.iter()).enumerate() {
        self.emit_pick(f, &list, idx as u32, reg)?;
        self.declare_local(f, name, reg);
      }
    }
    self.func_li[f].next_reg = base + name_li.len() as u32;
    Ok(())
  }

  fn local_func(&mut self, f: usize, name: &str, body: &FuncBody) -> Result<()> {
    let reg = self.alloc(f)?;
    self.declare_local(f, name, reg);
    let child = self.nested(f, body)?;
    self.emit(f, Instr::Closure(reg, child));
    Ok(())
  }

  fn assign(&mut self, f: usize, target_src: &[Expr], value_li: &[Expr]) -> Result<()> {
    let mark = self.func_li[f].next_reg;
    let mut target_li = Vec::with_capacity(target_src.len());
    for expr in target_src {
      target_li.push(self.target(f, expr)?);
    }
    let scratch = self.alloc(f)?;
    let list = self.value_list(f, value_li)?;
    for (idx, target) in target_li.into_iter().enumerate() {
      match target {
        Target::Local(reg) => self.emit_pick(f, &list, idx as u32, reg)?,
        Target::Upval(up) => {
          self.emit_pick(f, &list, idx as u32, scratch)?;
          self.emit(f, Instr::SetUpval(up, scratch));
        }
        Target::Global(key) => {
          self.emit_pick(f, &list, idx as u32, scratch)?;
          self.emit(f, Instr::SetGlobal(key, scratch));
        }
        Target::Index(table, key) => {
          self.emit_pick(f, &list, idx as u32, scratch)?;
          self.emit(f, Instr::SetTable(table, key, scratch));
        }
      }
    }
    self.func_li[f].next_reg = mark;
    Ok(())
  }

  fn target(&mut self, f: usize, expr: &Expr) -> Result<Target> {
    match expr {
      Expr::Name(name) => Ok(match self.resolve(f, name) {
        VarRef::Local(reg) => Target::Local(reg),
        VarRef::Upval(idx) => Target::Upval(idx),
        VarRef::Global => Target::Global(self.const_str(f, name)?),
      }),
      Expr::Index(obj, key) => {
        let table = self.alloc(f)?;
        self.expr_to(f, obj, table)?;
        let key_reg = self.alloc(f)?;
        self.expr_to(f, key, key_reg)?;
        Ok(Target::Index(table, key_reg))
      }
      _ => Err(Error::Syntax(Box::from("invalid assignment target"))),
    }
  }

  fn return_stmt(&mut self, f: usize, expr_li: &[Expr]) -> Result<()> {
    if expr_li.is_empty() {
      self.emit(f, Instr::ReturnRange(0, 0));
      return Ok(());
    }
    let start = self.func_li[f].next_reg;
    let list = self.value_list(f, expr_li)?;
    let cnt = if list.multi {
      multi(list.fixed)
    } else {
      list.fixed
    };
    self.emit(f, Instr::ReturnRange(list.start, cnt));
    self.func_li[f].next_reg = start;
    Ok(())
  }

  fn value_list(&mut self, f: usize, expr_li: &[Expr]) -> Result<ValRange> {
    let start = self.func_li[f].next_reg;
    let Some((last, head)) = expr_li.split_last() else {
      return Ok(ValRange {
        start,
        fixed: 0,
        multi: false,
      });
    };
    for expr in head {
      let reg = self.alloc(f)?;
      self.expr_to(f, expr, reg)?;
    }
    let reg = self.alloc(f)?;
    let multi = can_multi(last);
    if multi {
      self.expr_expand(f, last, reg)?;
    } else {
      self.expr_to(f, last, reg)?;
    }
    Ok(ValRange {
      start,
      fixed: expr_li.len() as u32 - u32::from(multi),
      multi,
    })
  }

  fn emit_pick(&mut self, f: usize, list: &ValRange, idx: u32, dst: u32) -> Result<()> {
    if idx < list.fixed {
      let src = list.start + idx;
      if src != dst {
        self.emit(f, Instr::Move(dst, src));
      }
    } else if list.multi {
      self.emit(
        f,
        Instr::Pick(dst, list.start + list.fixed, idx - list.fixed),
      );
    } else {
      self.emit(f, Instr::LoadNil(dst));
    }
    Ok(())
  }
}
