//! Internal runtime values.
//!
//! Host-facing [`crate::LuaValue`] stays a plain owned snapshot. Scripts run on
//! this richer model where tables, functions and upvalues share identity
//! through `Rc`, which also keeps the whole runtime `!Send`. Strings are raw
//! byte slices so Lua sees exactly the bytes Valkey `sds` holds.

mod table;

use core::{
  cell::RefCell,
  fmt::Write,
  hash::{Hash, Hasher},
  str,
};
use std::rc::Rc;

pub(super) use table::Table;

use crate::{
  Error, Result,
  builtin::Native,
  host::HostCall,
  proto::{LuaProto, MAX_STACK},
  value::{LuaKey, LuaTable, LuaValue},
};

/// Shared reference to one table.
pub type TableRef = Rc<RefCell<Table>>;
/// Shared reference to one captured local.
pub type UpCell = Rc<RefCell<Value>>;

/// One value held by a script.
#[derive(Debug, Clone, Default)]
pub enum Value {
  /// Lua `nil`.
  #[default]
  Nil,
  /// Lua boolean.
  Bool(bool),
  /// Lua number.
  Number(f64),
  /// Binary Lua string.
  Str(Rc<[u8]>),
  /// Lua table.
  Table(TableRef),
  /// Lua closure.
  Func(Rc<Closure>),
  /// Native builtin.
  Native(Native),
  /// Coroutine handle.
  Thread(Rc<RefCell<Thread>>),
}

impl Value {
  /// Lua truthiness.
  #[inline]
  #[must_use]
  pub fn truthy(&self) -> bool {
    !matches!(self, Self::Nil | Self::Bool(false))
  }

  /// Lua type name.
  #[inline]
  #[must_use]
  pub const fn type_name(&self) -> &'static str {
    match self {
      Self::Nil => "nil",
      Self::Bool(_) => "boolean",
      Self::Number(_) => "number",
      Self::Str(_) => "string",
      Self::Table(_) => "table",
      Self::Native(Native::JsonNull) => "userdata",
      Self::Func(_) | Self::Native(_) => "function",
      Self::Thread(_) => "thread",
    }
  }

  /// Numeric projection, including numeric strings.
  #[must_use]
  pub fn to_number(&self) -> Option<f64> {
    match self {
      Self::Number(raw) => Some(*raw),
      Self::Str(raw) => {
        let text = str::from_utf8(raw).ok()?.trim();
        parse_number(text)
      }
      Self::Nil
      | Self::Bool(_)
      | Self::Table(_)
      | Self::Func(_)
      | Self::Native(_)
      | Self::Thread(_) => None,
    }
  }

  /// Byte projection used by concatenation and string builtins.
  #[must_use]
  pub fn to_bytes(&self) -> Option<Vec<u8>> {
    match self {
      Self::Str(raw) => Some(raw.to_vec()),
      Self::Number(raw) => Some(number_text(*raw).into_bytes()),
      Self::Nil
      | Self::Bool(_)
      | Self::Table(_)
      | Self::Func(_)
      | Self::Native(_)
      | Self::Thread(_) => None,
    }
  }

  /// Raw equality without metamethods.
  #[must_use]
  pub fn raw_eq(&self, other: &Self) -> bool {
    match (self, other) {
      (Self::Nil, Self::Nil) => true,
      (Self::Bool(a), Self::Bool(b)) => a == b,
      (Self::Number(a), Self::Number(b)) => a == b,
      (Self::Str(a), Self::Str(b)) => a == b,
      (Self::Table(a), Self::Table(b)) => Rc::ptr_eq(a, b),
      (Self::Func(a), Self::Func(b)) => Rc::ptr_eq(a, b),
      (Self::Native(a), Self::Native(b)) => a == b,
      (Self::Thread(a), Self::Thread(b)) => Rc::ptr_eq(a, b),
      _ => false,
    }
  }

  /// Converts one host value into the runtime model.
  #[must_use]
  pub fn from_public(raw: &LuaValue) -> Self {
    match raw {
      LuaValue::Nil => Self::Nil,
      LuaValue::Null => Self::Native(Native::JsonNull),
      LuaValue::Bool(item) => Self::Bool(*item),
      LuaValue::Number(item) => Self::Number(*item),
      LuaValue::Str(item) => Self::Str(Rc::from(&item[..])),
      LuaValue::Table(table) => {
        let shared = Table::new_shared();
        for (key, value) in table.entry_li() {
          let Some(key) = Key::from_lua_key(key) else {
            continue;
          };
          shared.borrow_mut().raw_set(key, Self::from_public(value));
        }
        Self::Table(shared)
      }
    }
  }

  /// Snapshots one runtime value into the host model.
  ///
  /// A value that cannot be represented as a finite tree, such as a table that
  /// contains itself, becomes `nil` instead of failing the whole command.
  #[must_use]
  pub fn to_public(&self) -> LuaValue {
    match self.to_public_checked() {
      Ok(value) => value,
      Err(_) => LuaValue::Nil,
    }
  }

  /// Snapshots one runtime value, rejecting a cyclic or oversized graph.
  ///
  /// The traversal tracks the tables on the current path so a self reference is
  /// rejected instead of expanding to the depth limit, and it caps the total
  /// number of materialized values so a deeply shared DAG cannot amplify one
  /// return value without bound.
  pub fn to_public_checked(&self) -> Result<LuaValue> {
    let mut st = PublicState {
      active: Vec::new(),
      node_cnt: 0,
    };
    self.to_public_depth(0, &mut st)
  }

  fn to_public_depth(&self, depth: u32, st: &mut PublicState) -> Result<LuaValue> {
    if depth > MAX_PUBLIC_DEPTH {
      return Ok(LuaValue::Nil);
    }
    st.node_cnt = st.node_cnt.saturating_add(1);
    if st.node_cnt > MAX_PUBLIC_NODE_CNT {
      return Err(Error::Runtime("return value has too many nodes"));
    }
    Ok(match self {
      Self::Nil => LuaValue::Nil,
      Self::Bool(item) => LuaValue::Bool(*item),
      Self::Number(item) => LuaValue::Number(*item),
      Self::Str(item) => LuaValue::Str(Box::from(&item[..])),
      Self::Table(table) => {
        let ptr = Rc::as_ptr(table);
        if st.active.contains(&ptr) {
          return Err(Error::Runtime("return value is a cyclic table"));
        }
        st.active.push(ptr);
        let out = table_to_public(table, depth, st);
        st.active.pop();
        LuaValue::Table(Box::new(out?))
      }
      Self::Native(Native::JsonNull) => LuaValue::Null,
      Self::Func(_) | Self::Native(_) | Self::Thread(_) => LuaValue::Nil,
    })
  }
}

/// Maximum nesting of one host-visible snapshot.
const MAX_PUBLIC_DEPTH: u32 = 64;
/// Maximum values one host-visible snapshot may materialize.
const MAX_PUBLIC_NODE_CNT: u32 = 100_000;

/// Traversal state of one [`Value::to_public_checked`] call.
struct PublicState {
  active: Vec<*const RefCell<Table>>,
  node_cnt: u32,
}

fn table_to_public(table: &TableRef, depth: u32, st: &mut PublicState) -> Result<LuaTable> {
  let mut host = LuaTable::new();
  let pairs: Vec<(Key, Value)> = {
    let table = table.borrow();
    table
      .entry_li()
      .map(|(key, value)| (key.clone(), value.clone()))
      .collect()
  };
  for (key, value) in pairs {
    let Some(key) = key.to_lua_key() else {
      continue;
    };
    host.set_key(key, value.to_public_depth(depth + 1, st)?);
  }
  Ok(host)
}

fn parse_number(text: &str) -> Option<f64> {
  if let Some(hex) = text.strip_prefix("0x").or_else(|| text.strip_prefix("0X")) {
    return u64::from_str_radix(hex, 16).ok().map(|raw| raw as f64);
  }
  text.parse::<f64>().ok()
}

/// Formats a Lua number the way `tostring` does.
#[must_use]
pub fn number_text(raw: f64) -> String {
  if raw.is_nan() {
    return "nan".to_owned();
  }
  if raw.is_infinite() {
    return if raw.is_sign_negative() {
      "-inf".to_owned()
    } else {
      "inf".to_owned()
    };
  }
  if raw.fract() == 0.0 && raw.abs() < 1e15 {
    let mut out = String::new();
    let _ = write!(out, "{}", raw as i64);
    return out;
  }
  let mut out = String::new();
  let _ = write!(out, "{raw}");
  out
}

/// Table keys with Lua equality semantics.
#[derive(Debug, Clone)]
pub enum Key {
  /// Boolean key.
  Bool(bool),
  /// Numeric key in canonical bit form.
  Number(u64),
  /// Binary string key.
  Str(Rc<[u8]>),
  /// Table identity key.
  Table(TableRef),
  /// Closure identity key.
  Func(Rc<Closure>),
  /// Coroutine identity key.
  Thread(Rc<RefCell<Thread>>),
  /// Builtin identity key.
  Native(Native),
}

impl Key {
  /// Canonical bits of one numeric key.
  #[inline]
  #[must_use]
  pub fn number_bits(raw: f64) -> u64 {
    if raw == 0.0 { 0 } else { raw.to_bits() }
  }

  /// Builds a key from a value; `nil` and NaN are invalid keys.
  pub fn from_value(value: &Value) -> Option<Self> {
    match value {
      Value::Nil => None,
      Value::Bool(item) => Some(Self::Bool(*item)),
      Value::Number(item) => {
        if item.is_nan() {
          None
        } else {
          Some(Self::Number(Self::number_bits(*item)))
        }
      }
      Value::Str(item) => Some(Self::Str(Rc::clone(item))),
      Value::Table(item) => Some(Self::Table(Rc::clone(item))),
      Value::Func(item) => Some(Self::Func(Rc::clone(item))),
      Value::Native(item) => Some(Self::Native(*item)),
      Value::Thread(item) => Some(Self::Thread(Rc::clone(item))),
    }
  }

  /// Builds a key from one host-visible key.
  #[must_use]
  pub fn from_lua_key(key: &LuaKey) -> Option<Self> {
    match key {
      LuaKey::Bool(item) => Some(Self::Bool(*item)),
      LuaKey::Number(item) => {
        if item.is_nan() {
          None
        } else {
          Some(Self::Number(Self::number_bits(*item)))
        }
      }
      LuaKey::Str(item) => Some(Self::Str(Rc::from(&item[..]))),
    }
  }

  /// Projects a key to the host-visible model.
  #[must_use]
  pub fn to_lua_key(&self) -> Option<LuaKey> {
    match self {
      Self::Bool(item) => Some(LuaKey::Bool(*item)),
      Self::Number(bits) => Some(LuaKey::number(f64::from_bits(*bits))),
      Self::Str(item) => Some(LuaKey::Str(Box::from(&item[..]))),
      Self::Table(_) | Self::Func(_) | Self::Thread(_) | Self::Native(_) => None,
    }
  }

  /// Key back as a runtime value.
  #[must_use]
  pub fn to_value(&self) -> Value {
    match self {
      Self::Bool(item) => Value::Bool(*item),
      Self::Number(bits) => Value::Number(f64::from_bits(*bits)),
      Self::Str(item) => Value::Str(Rc::clone(item)),
      Self::Table(item) => Value::Table(Rc::clone(item)),
      Self::Func(item) => Value::Func(Rc::clone(item)),
      Self::Thread(item) => Value::Thread(Rc::clone(item)),
      Self::Native(item) => Value::Native(*item),
    }
  }
}

impl PartialEq for Key {
  fn eq(&self, other: &Self) -> bool {
    match (self, other) {
      (Self::Bool(a), Self::Bool(b)) => a == b,
      (Self::Number(a), Self::Number(b)) => a == b,
      (Self::Str(a), Self::Str(b)) => a == b,
      (Self::Table(a), Self::Table(b)) => Rc::ptr_eq(a, b),
      (Self::Func(a), Self::Func(b)) => Rc::ptr_eq(a, b),
      (Self::Thread(a), Self::Thread(b)) => Rc::ptr_eq(a, b),
      (Self::Native(a), Self::Native(b)) => a == b,
      _ => false,
    }
  }
}

impl Eq for Key {}

impl Hash for Key {
  fn hash<H: Hasher>(&self, state: &mut H) {
    match self {
      Self::Bool(item) => {
        0u8.hash(state);
        item.hash(state);
      }
      Self::Number(bits) => {
        1u8.hash(state);
        bits.hash(state);
      }
      Self::Str(item) => {
        2u8.hash(state);
        item.hash(state);
      }
      Self::Table(item) => {
        3u8.hash(state);
        (Rc::as_ptr(item) as usize).hash(state);
      }
      Self::Func(item) => {
        4u8.hash(state);
        (Rc::as_ptr(item) as usize).hash(state);
      }
      Self::Thread(item) => {
        5u8.hash(state);
        (Rc::as_ptr(item) as usize).hash(state);
      }
      Self::Native(item) => {
        6u8.hash(state);
        item.hash(state);
      }
    }
  }
}

/// One lexical closure.
#[derive(Debug)]
pub struct Closure {
  /// Function prototype.
  pub proto: Rc<LuaProto>,
  /// Captured upvalues.
  pub up_li: Vec<UpCell>,
}

/// Result routing of one frame return.
#[derive(Debug, Clone, Copy)]
pub enum RetTarget {
  /// Writes results into a caller register window.
  Register {
    /// First destination register.
    dst: u32,
    /// One, none or a dynamic count.
    cnt: u32,
  },
  /// Writes results into a nested synchronous call capture slot.
  Capture(usize),
}

/// One error protection wrapping a call.
#[derive(Debug, Clone)]
pub enum Protect {
  /// `pcall`: a normal return prepends `true`, an error yields `false, err`.
  PCall,
  /// `xpcall`: an error runs the stored handler and prepends `false`.
  Xpcall(Value),
  /// Running an `xpcall` handler: a normal return prepends `false`.
  Handler,
}

/// One active call frame.
#[derive(Debug)]
pub struct Frame {
  /// Executed prototype.
  pub proto: Rc<LuaProto>,
  /// Register bank.
  pub stack: Vec<Value>,
  /// Program counter.
  pub pc: usize,
  /// Where the results go.
  pub ret: RetTarget,
  /// Captured varargs.
  pub var_arg_li: Vec<Value>,
  /// Closure upvalues.
  pub up_li: Vec<UpCell>,
  /// Open captured registers.
  pub open_up_li: Vec<Option<UpCell>>,
  /// Protections installed by enclosing `pcall`/`xpcall`, outermost first.
  pub protect_li: Vec<Protect>,
}

impl Frame {
  /// Builds a frame for one call.
  pub fn new(
    proto: Rc<LuaProto>,
    arg_li: Vec<Value>,
    up_li: Vec<UpCell>,
    ret: RetTarget,
  ) -> Result<Self> {
    if proto.max_stack > MAX_STACK {
      return Err(Error::StackOverflow);
    }
    let mut stack = vec![Value::Nil; proto.max_stack];
    let param_cnt = proto.param_cnt;
    let mut source = arg_li.into_iter();
    for slot in stack.iter_mut().take(param_cnt) {
      *slot = source.next().unwrap_or_default();
    }
    let var_arg_li = if proto.is_vararg {
      source.collect()
    } else {
      Vec::new()
    };
    let open_up_li = vec![None; proto.max_stack];
    Ok(Self {
      proto,
      stack,
      pc: 0,
      ret,
      var_arg_li,
      up_li,
      open_up_li,
      protect_li: Vec::new(),
    })
  }

  /// Reads one register.
  pub fn reg(&self, reg: u32) -> Result<Value> {
    let idx = reg as usize;
    if let Some(Some(cell)) = self.open_up_li.get(idx) {
      return Ok(cell.borrow().clone());
    }
    self.stack.get(idx).cloned().ok_or(Error::Register(idx))
  }

  /// Writes one register.
  pub fn set_reg(&mut self, reg: u32, value: Value) -> Result<()> {
    let idx = reg as usize;
    if let Some(Some(cell)) = self.open_up_li.get(idx) {
      *cell.borrow_mut() = value.clone();
    }
    let slot = self.stack.get_mut(idx).ok_or(Error::Register(idx))?;
    *slot = value;
    Ok(())
  }

  /// Ensures a register exists and writes it.
  pub fn set_reg_grow(&mut self, reg: u32, value: Value) -> Result<()> {
    let idx = reg as usize;
    if idx >= self.stack.len() {
      if idx >= MAX_STACK {
        return Err(Error::StackOverflow);
      }
      self.stack.resize(idx + 1, Value::Nil);
      self.open_up_li.resize(idx + 1, None);
    }
    self.set_reg(reg, value)
  }

  /// Captures one register as an upvalue cell.
  pub fn capture(&mut self, reg: u32) -> Result<UpCell> {
    let idx = reg as usize;
    if let Some(Some(cell)) = self.open_up_li.get(idx) {
      return Ok(Rc::clone(cell));
    }
    if idx >= self.stack.len() {
      return Err(Error::Register(idx));
    }
    let cell = Rc::new(RefCell::new(self.stack[idx].clone()));
    let Some(slot) = self.open_up_li.get_mut(idx) else {
      return Err(Error::Register(idx));
    };
    *slot = Some(Rc::clone(&cell));
    Ok(cell)
  }

  /// Closes every open upvalue at or above a register.
  pub fn close(&mut self, from: u32) {
    let start = from as usize;
    for slot in self.open_up_li.iter_mut().skip(start) {
      *slot = None;
    }
  }
}

/// Coroutine lifecycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThreadStatus {
  /// Ready or currently driving.
  Suspended,
  /// Running right now.
  Running,
  /// Finished normally or by error.
  Dead,
}

/// Pending resume destination after a yield.
#[derive(Debug, Clone, Copy)]
pub struct ResumeSlot {
  /// Frame index that executed the yield.
  pub frame: usize,
  /// Destination register.
  pub dst: u32,
  /// Result count operand.
  pub cnt: u32,
}

/// One coroutine or the main execution thread.
#[derive(Debug)]
pub struct Thread {
  /// Call frames, outermost first.
  pub frame_li: Vec<Frame>,
  /// Lifecycle state.
  pub status: ThreadStatus,
  /// Values passed to `resume`.
  pub yield_li: Vec<Value>,
  /// Values produced by a finished thread.
  pub ret_li: Vec<Value>,
  /// Pending yield resume slot.
  pub resume: Option<ResumeSlot>,
  /// Dynamic result count of the last multi-producing instruction.
  pub multi_cnt: u32,
  /// Capture slots used by synchronous nested calls.
  pub capture_li: Vec<Vec<Value>>,
  /// Coroutine entry function.
  pub entry: Option<Value>,
  /// Suspended async host call waiting for its reply.
  pub pending: Option<HostCall>,
  /// Protections wrapping the reply of a suspended native `pcall` target,
  /// outermost first.
  pub pending_protect_li: Vec<Protect>,
}

impl Thread {
  /// Builds the main thread for one chunk.
  #[must_use]
  pub fn main(proto: Rc<LuaProto>) -> Self {
    Self {
      frame_li: Vec::new(),
      status: ThreadStatus::Running,
      yield_li: Vec::new(),
      ret_li: Vec::new(),
      resume: None,
      multi_cnt: 0,
      capture_li: Vec::new(),
      entry: None,
      pending: None,
      pending_protect_li: Vec::new(),
    }
    .with_root(proto)
  }

  /// Builds a suspended coroutine around one entry function.
  #[must_use]
  pub fn suspended(entry: Value) -> Self {
    Self {
      frame_li: Vec::new(),
      status: ThreadStatus::Suspended,
      yield_li: Vec::new(),
      ret_li: Vec::new(),
      resume: None,
      multi_cnt: 0,
      capture_li: Vec::new(),
      entry: Some(entry),
      pending: None,
      pending_protect_li: Vec::new(),
    }
  }

  fn with_root(mut self, proto: Rc<LuaProto>) -> Self {
    if let Ok(frame) = Frame::new(
      proto,
      Vec::new(),
      Vec::new(),
      RetTarget::Register { dst: 0, cnt: 1 },
    ) {
      self.frame_li.push(frame);
    }
    self
  }
}
