//! Register bytecode compiler for the Lua 5.1 AST.
//!
//! Every local lives in a fixed register for its lexical scope. Captured
//! locals are turned into heap cells only when a closure captures them; the
//! compiler tracks upvalue descriptors and emits `Close` on scope exit.

mod stmt;

use std::rc::Rc;

use anydb_base::cpu;

use crate::{
  Error, Result,
  ast::{BinOp, Block, Expr, Field, FuncBody, UnOp},
  proto::{Instr, LuaProto, MAX_CONST, MAX_STACK, MULTI, UpDesc, multi},
  value::LuaValue,
};

/// Positional constructor fields flushed per `SetList` instruction.
const TABLE_BATCH: u32 = 50;

/// Compiles one parsed chunk into its top-level prototype.
pub fn compile(body: &FuncBody) -> Result<LuaProto> {
  let mut cx = Compiler {
    func_li: Vec::new(),
  };
  let root = cx.push_func(None, body)?;
  cx.block(root, &body.body)?;
  cx.emit(root, Instr::ReturnRange(0, 0));
  cx.finish()
}

/// Value context of one expression.
#[derive(Clone, Copy, PartialEq, Eq)]
enum RetMode {
  Zero,
  One,
  Multi,
}

struct Local {
  name: Box<str>,
  reg: u32,
}

struct Scope {
  base: u32,
  local_li: Vec<Local>,
}

struct LoopCtx {
  break_li: Vec<usize>,
  close_base: u32,
}

struct FuncState {
  code: Vec<Instr>,
  const_li: Vec<LuaValue>,
  param_cnt: u32,
  is_vararg: bool,
  max_reg: u32,
  next_reg: u32,
  scope_li: Vec<Scope>,
  child_li: Vec<Rc<LuaProto>>,
  up_desc_li: Vec<UpDesc>,
  up_name_li: Vec<Box<str>>,
  parent: Option<usize>,
  loop_li: Vec<LoopCtx>,
}

impl FuncState {
  fn new(parent: Option<usize>, body: &FuncBody) -> Self {
    let param_cnt = body.param_li.len() as u32;
    Self {
      code: Vec::new(),
      const_li: Vec::new(),
      param_cnt,
      is_vararg: body.is_vararg,
      max_reg: param_cnt,
      next_reg: param_cnt,
      scope_li: vec![Scope {
        base: 0,
        local_li: body
          .param_li
          .iter()
          .enumerate()
          .map(|(idx, name)| Local {
            name: name.clone(),
            reg: idx as u32,
          })
          .collect(),
      }],
      child_li: Vec::new(),
      up_desc_li: Vec::new(),
      up_name_li: Vec::new(),
      parent,
      loop_li: Vec::new(),
    }
  }
}

enum VarRef {
  Local(u32),
  Upval(u32),
  Global,
}

enum Target {
  Local(u32),
  Upval(u32),
  Global(u32),
  Index(u32, u32),
}

struct ValRange {
  start: u32,
  fixed: u32,
  multi: bool,
}

struct Compiler {
  func_li: Vec<FuncState>,
}

impl Compiler {
  fn push_func(&mut self, parent: Option<usize>, body: &FuncBody) -> Result<usize> {
    if body.param_li.len() >= MAX_STACK {
      return Err(Error::StackOverflow);
    }
    let idx = self.func_li.len();
    self.func_li.push(FuncState::new(parent, body));
    Ok(idx)
  }

  fn is_vararg(&self, f: usize) -> bool {
    self.func_li.get(f).is_some_and(|state| state.is_vararg)
  }

  fn finish(&mut self) -> Result<LuaProto> {
    let state = self
      .func_li
      .pop()
      .ok_or(Error::Runtime("compiler lost its function state"))?;
    if state.max_reg as usize > MAX_STACK {
      return Err(Error::StackOverflow);
    }
    Ok(LuaProto {
      code: state.code,
      const_li: state.const_li,
      max_stack: state.max_reg.max(1) as usize,
      param_cnt: state.param_cnt as usize,
      is_vararg: state.is_vararg,
      child_li: state.child_li,
      up_desc_li: state.up_desc_li,
    })
  }

  fn nested(&mut self, f: usize, body: &FuncBody) -> Result<u32> {
    let child = self.push_func(Some(f), body)?;
    self.block(child, &body.body)?;
    self.emit(child, Instr::ReturnRange(0, 0));
    let proto = self.finish()?;
    let parent = self
      .func_li
      .get_mut(f)
      .ok_or(Error::Runtime("compiler lost the enclosing function"))?;
    parent.child_li.push(Rc::new(proto));
    Ok((parent.child_li.len() - 1) as u32)
  }

  #[inline]
  fn emit(&mut self, f: usize, instr: Instr) -> usize {
    if let Some(state) = self.func_li.get_mut(f) {
      state.code.push(instr);
      state.code.len() - 1
    } else {
      0
    }
  }

  #[inline]
  fn here(&self, f: usize) -> usize {
    self.func_li.get(f).map_or(0, |state| state.code.len())
  }

  fn patch(&mut self, f: usize, site: usize, target: usize) {
    let Some(state) = self.func_li.get_mut(f) else {
      return;
    };
    let Some(instr) = state.code.get_mut(site) else {
      return;
    };
    let target = target as u32;
    *instr = match *instr {
      Instr::Jump(_) => Instr::Jump(target),
      Instr::JumpIfFalse(cond, _) => Instr::JumpIfFalse(cond, target),
      Instr::JumpIfTrue(cond, _) => Instr::JumpIfTrue(cond, target),
      Instr::JumpIfNil(cond, _) => Instr::JumpIfNil(cond, target),
      other => other,
    };
  }

  fn patch_li(&mut self, f: usize, site_li: &[usize], target: usize) {
    for &site in site_li {
      self.patch(f, site, target);
    }
  }

  fn alloc(&mut self, f: usize) -> Result<u32> {
    let state = self
      .func_li
      .get_mut(f)
      .ok_or(Error::Runtime("compiler lost its function state"))?;
    let reg = state.next_reg;
    if reg as usize >= MAX_STACK {
      return Err(Error::StackOverflow);
    }
    state.next_reg = reg + 1;
    state.max_reg = state.max_reg.max(state.next_reg);
    Ok(reg)
  }

  fn push_scope(&mut self, f: usize) {
    if let Some(state) = self.func_li.get_mut(f) {
      let base = state.next_reg;
      state.scope_li.push(Scope {
        base,
        local_li: Vec::new(),
      });
    }
  }

  fn pop_scope(&mut self, f: usize) {
    let Some(base) = self
      .func_li
      .get(f)
      .and_then(|state| state.scope_li.last())
      .map(|scope| scope.base)
    else {
      return;
    };
    self.emit(f, Instr::Close(base));
    if let Some(state) = self.func_li.get_mut(f) {
      state.scope_li.pop();
      state.next_reg = base;
    }
  }

  fn declare_local(&mut self, f: usize, name: &str, reg: u32) {
    if let Some(scope) = self
      .func_li
      .get_mut(f)
      .and_then(|state| state.scope_li.last_mut())
    {
      scope.local_li.push(Local {
        name: Box::from(name),
        reg,
      });
    }
  }

  fn find_local(&self, f: usize, name: &str) -> Option<u32> {
    let state = self.func_li.get(f)?;
    for scope in state.scope_li.iter().rev() {
      for local in scope.local_li.iter().rev() {
        if local.name.as_ref() == name {
          return Some(local.reg);
        }
      }
    }
    None
  }

  fn add_upval(&mut self, f: usize, desc: UpDesc, name: &str) -> u32 {
    let Some(state) = self.func_li.get_mut(f) else {
      return 0;
    };
    if let Some(idx) = state
      .up_name_li
      .iter()
      .position(|item| item.as_ref() == name)
    {
      return idx as u32;
    }
    let idx = state.up_desc_li.len() as u32;
    state.up_desc_li.push(desc);
    state.up_name_li.push(Box::from(name));
    idx
  }

  fn resolve_upval(&mut self, f: usize, name: &str) -> Option<u32> {
    let parent = self.func_li.get(f)?.parent?;
    if let Some(reg) = self.find_local(parent, name) {
      return Some(self.add_upval(f, UpDesc::Local(reg), name));
    }
    let idx = self.resolve_upval(parent, name)?;
    Some(self.add_upval(f, UpDesc::Upval(idx), name))
  }

  fn resolve(&mut self, f: usize, name: &str) -> VarRef {
    if let Some(reg) = self.find_local(f, name) {
      return VarRef::Local(reg);
    }
    if let Some(idx) = self.resolve_upval(f, name) {
      return VarRef::Upval(idx);
    }
    VarRef::Global
  }

  fn add_const(&mut self, f: usize, value: LuaValue) -> Result<u32> {
    let state = self
      .func_li
      .get_mut(f)
      .ok_or(Error::Runtime("compiler lost its function state"))?;
    if let Some(idx) = state.const_li.iter().position(|item| item == &value) {
      return Ok(idx as u32);
    }
    if state.const_li.len() >= MAX_CONST {
      return Err(Error::Runtime("lua constant table exceeds the limit"));
    }
    state.const_li.push(value);
    Ok((state.const_li.len() - 1) as u32)
  }

  fn const_str(&mut self, f: usize, name: &str) -> Result<u32> {
    self.add_const(f, LuaValue::Str(Box::from(name.as_bytes())))
  }

  fn block(&mut self, f: usize, body: &Block) -> Result<()> {
    self.push_scope(f);
    self.stmt_li(f, body)?;
    self.pop_scope(f);
    Ok(())
  }

  fn stmt_li(&mut self, f: usize, body: &Block) -> Result<()> {
    for stmt in body {
      cpu::checkpoint()?;
      self.stmt(f, stmt)?;
    }
    Ok(())
  }

  fn expr_to(&mut self, f: usize, expr: &Expr, dst: u32) -> Result<()> {
    cpu::checkpoint()?;
    match expr {
      Expr::Nil => {
        self.emit(f, Instr::LoadNil(dst));
      }
      Expr::True => {
        self.emit(f, Instr::LoadBool(dst, true));
      }
      Expr::False => {
        self.emit(f, Instr::LoadBool(dst, false));
      }
      Expr::Number(raw) => {
        let key = self.add_const(f, LuaValue::Number(*raw))?;
        self.emit(f, Instr::LoadConst(dst, key));
      }
      Expr::Str(raw) => {
        let key = self.add_const(f, LuaValue::Str(raw.clone()))?;
        self.emit(f, Instr::LoadConst(dst, key));
      }
      Expr::Vararg => {
        if !self.is_vararg(f) {
          return Err(Error::Syntax(Box::from(
            "cannot use '...' outside a vararg function",
          )));
        }
        self.emit(f, Instr::Vararg(dst, 1));
      }
      Expr::Paren(inner) => self.expr_to(f, inner, dst)?,
      Expr::Name(name) => match self.resolve(f, name) {
        VarRef::Local(reg) => {
          if reg != dst {
            self.emit(f, Instr::Move(dst, reg));
          }
        }
        VarRef::Upval(idx) => {
          self.emit(f, Instr::GetUpval(dst, idx));
        }
        VarRef::Global => {
          let key = self.const_str(f, name)?;
          self.emit(f, Instr::GetGlobal(dst, key));
        }
      },
      Expr::Index(obj, key) => {
        let mark = self.func_li[f].next_reg;
        let table = self.alloc(f)?;
        self.expr_to(f, obj, table)?;
        let key_reg = self.alloc(f)?;
        self.expr_to(f, key, key_reg)?;
        self.emit(f, Instr::GetTable(dst, table, key_reg));
        self.func_li[f].next_reg = mark;
      }
      Expr::Call(..) | Expr::Method(..) => self.call_expr(f, expr, dst, RetMode::One)?,
      Expr::Func(body) => {
        let child = self.nested(f, body)?;
        self.emit(f, Instr::Closure(dst, child));
      }
      Expr::Table(field_li) => self.table(f, field_li, dst)?,
      Expr::Bin(op, lhs, rhs) => self.bin(f, *op, lhs, rhs, dst)?,
      Expr::Un(op, inner) => self.un(f, *op, inner, dst)?,
    }
    Ok(())
  }

  fn expr_expand(&mut self, f: usize, expr: &Expr, dst: u32) -> Result<()> {
    match expr {
      Expr::Call(..) | Expr::Method(..) => self.call_expr(f, expr, dst, RetMode::Multi),
      Expr::Vararg => {
        if !self.is_vararg(f) {
          return Err(Error::Syntax(Box::from(
            "cannot use '...' outside a vararg function",
          )));
        }
        self.emit(f, Instr::Vararg(dst, MULTI));
        Ok(())
      }
      _ => self.expr_to(f, expr, dst),
    }
  }

  fn call_expr(&mut self, f: usize, expr: &Expr, dst: u32, mode: RetMode) -> Result<()> {
    match expr {
      Expr::Call(func, arg_li) => self.call(f, CallTarget::Plain(func), arg_li, dst, mode),
      Expr::Method(obj, method) => self.call(
        f,
        CallTarget::Method(obj, &method.name),
        &method.arg_li,
        dst,
        mode,
      ),
      _ => Err(Error::Syntax(Box::from("expected a function call"))),
    }
  }

  fn call(
    &mut self,
    f: usize,
    target: CallTarget<'_>,
    arg_li: &[Expr],
    dst: u32,
    mode: RetMode,
  ) -> Result<()> {
    let mark = self.func_li[f].next_reg;
    let func = self.alloc(f)?;
    let base;
    let fixed;
    match target {
      CallTarget::Method(obj, name) => {
        let key = self.alloc(f)?;
        let key_idx = self.const_str(f, name)?;
        self.emit(f, Instr::LoadConst(key, key_idx));
        base = self.alloc(f)?;
        self.expr_to(f, obj, base)?;
        self.emit(f, Instr::GetTable(func, base, key));
        fixed = 1;
      }
      CallTarget::Plain(callee) => {
        self.expr_to(f, callee, func)?;
        base = self.alloc(f)?;
        fixed = 0;
      }
    }
    let n = arg_li.len();
    let mut expand = false;
    for (idx, arg) in arg_li.iter().enumerate() {
      let reg = if fixed == 0 && idx == 0 {
        base
      } else {
        self.alloc(f)?
      };
      if idx + 1 == n && can_multi(arg) {
        self.expr_expand(f, arg, reg)?;
        expand = true;
      } else {
        self.expr_to(f, arg, reg)?;
      }
    }
    let argc = if expand {
      multi(fixed + n as u32 - 1)
    } else {
      fixed + n as u32
    };
    let retc = match mode {
      RetMode::Zero => 0,
      RetMode::One => 1,
      RetMode::Multi => multi(0),
    };
    self.emit(f, Instr::Call(dst, func, base, argc, retc));
    self.func_li[f].next_reg = mark;
    Ok(())
  }

  fn table(&mut self, f: usize, field_li: &[Field], dst: u32) -> Result<()> {
    self.emit(f, Instr::NewTable(dst));
    let mark = self.func_li[f].next_reg;
    let mut batch_start = mark;
    let mut batch_cnt = 0u32;
    let mut list_cnt = 0u32;
    let mut tail = None;
    let n = field_li.len();
    for (idx, field) in field_li.iter().enumerate() {
      cpu::checkpoint()?;
      match field {
        Field::Pos(expr) if idx + 1 == n && can_multi(expr) => {
          if batch_cnt > 0 {
            self.emit(f, Instr::SetList(dst, batch_start, batch_cnt, list_cnt + 1));
            list_cnt += batch_cnt;
            batch_cnt = 0;
            self.func_li[f].next_reg = mark;
            batch_start = mark;
          }
          let reg = self.alloc(f)?;
          self.expr_expand(f, expr, reg)?;
          tail = Some(reg);
        }
        Field::Pos(expr) => {
          let reg = self.alloc(f)?;
          self.expr_to(f, expr, reg)?;
          batch_cnt += 1;
          if batch_cnt >= TABLE_BATCH {
            self.emit(f, Instr::SetList(dst, batch_start, batch_cnt, list_cnt + 1));
            list_cnt += batch_cnt;
            batch_cnt = 0;
            self.func_li[f].next_reg = mark;
            batch_start = mark;
          }
        }
        Field::Named(name, expr) => {
          let top = self.func_li[f].next_reg;
          let key = self.alloc(f)?;
          let key_idx = self.const_str(f, name)?;
          self.emit(f, Instr::LoadConst(key, key_idx));
          let value = self.alloc(f)?;
          self.expr_to(f, expr, value)?;
          self.emit(f, Instr::SetTable(dst, key, value));
          self.func_li[f].next_reg = top;
        }
        Field::Keyed(key_expr, expr) => {
          let top = self.func_li[f].next_reg;
          let key = self.alloc(f)?;
          self.expr_to(f, key_expr, key)?;
          let value = self.alloc(f)?;
          self.expr_to(f, expr, value)?;
          self.emit(f, Instr::SetTable(dst, key, value));
          self.func_li[f].next_reg = top;
        }
      }
    }
    if batch_cnt > 0 {
      self.emit(f, Instr::SetList(dst, batch_start, batch_cnt, list_cnt + 1));
      list_cnt += batch_cnt;
    }
    if let Some(reg) = tail {
      let base = list_cnt + 1;
      self.emit(f, Instr::SetList(dst, reg, MULTI, base));
    }
    self.func_li[f].next_reg = mark;
    Ok(())
  }

  fn bin(&mut self, f: usize, op: BinOp, lhs: &Expr, rhs: &Expr, dst: u32) -> Result<()> {
    match op {
      BinOp::And => {
        self.expr_to(f, lhs, dst)?;
        let site = self.emit(f, Instr::JumpIfFalse(dst, 0));
        self.expr_to(f, rhs, dst)?;
        let end = self.here(f);
        self.patch(f, site, end);
        return Ok(());
      }
      BinOp::Or => {
        self.expr_to(f, lhs, dst)?;
        let site = self.emit(f, Instr::JumpIfTrue(dst, 0));
        self.expr_to(f, rhs, dst)?;
        let end = self.here(f);
        self.patch(f, site, end);
        return Ok(());
      }
      _ => {}
    }
    let mark = self.func_li[f].next_reg;
    let left = self.alloc(f)?;
    self.expr_to(f, lhs, left)?;
    let right = self.alloc(f)?;
    self.expr_to(f, rhs, right)?;
    let instr = match op {
      BinOp::Add => Instr::Add(dst, left, right),
      BinOp::Sub => Instr::Sub(dst, left, right),
      BinOp::Mul => Instr::Mul(dst, left, right),
      BinOp::Div => Instr::Div(dst, left, right),
      BinOp::Mod => Instr::Mod(dst, left, right),
      BinOp::Pow => Instr::Pow(dst, left, right),
      BinOp::Concat => Instr::Concat(dst, left, right),
      BinOp::Eq => Instr::Eq(dst, left, right),
      BinOp::Ne => {
        self.emit(f, Instr::Eq(dst, left, right));
        Instr::Not(dst, dst)
      }
      BinOp::Lt => Instr::Lt(dst, left, right),
      BinOp::Le => Instr::Le(dst, left, right),
      BinOp::Gt => Instr::Lt(dst, right, left),
      BinOp::Ge => Instr::Le(dst, right, left),
      BinOp::And | BinOp::Or => Instr::LoadNil(dst),
    };
    self.emit(f, instr);
    self.func_li[f].next_reg = mark;
    Ok(())
  }

  fn un(&mut self, f: usize, op: UnOp, inner: &Expr, dst: u32) -> Result<()> {
    let mark = self.func_li[f].next_reg;
    let src = self.alloc(f)?;
    self.expr_to(f, inner, src)?;
    let instr = match op {
      UnOp::Neg => Instr::Unm(dst, src),
      UnOp::Not => Instr::Not(dst, src),
      UnOp::Len => Instr::Len(dst, src),
    };
    self.emit(f, instr);
    self.func_li[f].next_reg = mark;
    Ok(())
  }
}

enum CallTarget<'a> {
  Plain(&'a Expr),
  Method(&'a Expr, &'a str),
}

fn can_multi(expr: &Expr) -> bool {
  matches!(expr, Expr::Call(_, _) | Expr::Method(_, _) | Expr::Vararg)
}
