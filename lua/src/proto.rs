//! Bytecode instruction set and compiled prototypes.

use std::rc::Rc;

use crate::value::LuaValue;

/// Registers one chunk frame may own.
///
/// BullMQ batches up to 7,000 arguments and Redisson unpacks up to 5,000, so
/// the register window must cover a full 8,192-element batch plus its base.
pub const MAX_STACK: usize = 16_384;
/// Constants one chunk may carry.
pub const MAX_CONST: usize = 1024;
/// Default instruction budget of one `EVAL` call.
pub const DEFAULT_INSTR_BUDGET: u32 = 100_000;
/// Marks a dynamic value count; the low bits keep the fixed prefix.
pub const MULTI: u32 = 1 << 31;

/// Builds a dynamic count with a fixed prefix.
#[inline]
#[must_use]
pub const fn multi(fixed: u32) -> u32 {
  MULTI | fixed
}

/// Whether a count operand expands the last expression.
#[inline]
#[must_use]
pub const fn is_multi(raw: u32) -> bool {
  raw & MULTI != 0
}

/// Fixed prefix stored beside the dynamic marker.
#[inline]
#[must_use]
pub const fn multi_fixed(raw: u32) -> u32 {
  raw & !MULTI
}
/// Maximum nesting of Lua calls inside one VM.
pub const MAX_CALL_DEPTH: usize = 200;

/// Where a closure upvalue comes from in its enclosing function.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpDesc {
  /// Captures a register of the enclosing frame.
  Local(u32),
  /// Captures an upvalue of the enclosing closure.
  Upval(u32),
}

/// One bytecode instruction.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Instr {
  /// Loads `nil` into a register.
  LoadNil(u32),
  /// Loads a boolean into a register.
  LoadBool(u32, bool),
  /// Loads an integer number into a register.
  LoadInt(u32, i64),
  /// Loads a constant into a register.
  LoadConst(u32, u32),
  /// Copies one register into another.
  Move(u32, u32),
  /// Adds two registers.
  Add(u32, u32, u32),
  /// Subtracts two registers.
  Sub(u32, u32, u32),
  /// Multiplies two registers.
  Mul(u32, u32, u32),
  /// Divides two registers.
  Div(u32, u32, u32),
  /// Takes the remainder of two registers.
  Mod(u32, u32, u32),
  /// Raises one register to another.
  Pow(u32, u32, u32),
  /// Writes raw equality into a destination register.
  Eq(u32, u32, u32),
  /// Writes raw less-than into a destination register.
  Lt(u32, u32, u32),
  /// Writes raw less-or-equal into a destination register.
  Le(u32, u32, u32),
  /// Logical negation into a destination register.
  Not(u32, u32),
  /// Arithmetic negation into a destination register.
  Unm(u32, u32),
  /// Length of a value into a destination register.
  Len(u32, u32),
  /// Concatenates two registers.
  Concat(u32, u32, u32),
  /// Reads a global table field named by a constant.
  GetGlobal(u32, u32),
  /// Writes a register into a global table field named by a constant.
  SetGlobal(u32, u32),
  /// Reads an indexed field: destination, table, key.
  GetTable(u32, u32, u32),
  /// Writes an indexed field: table, key, value.
  SetTable(u32, u32, u32),
  /// Reads a closure upvalue into a register.
  GetUpval(u32, u32),
  /// Writes a register into a closure upvalue.
  SetUpval(u32, u32),
  /// Creates an empty table.
  NewTable(u32),
  /// Appends registers to the array part: table, first source, count.
  TableAppend(u32, u32, u32),
  /// Stores registers at explicit array indices: table, first source, count, first index.
  SetList(u32, u32, u32, u32),
  /// Creates a closure from one child prototype.
  Closure(u32, u32),
  /// Calls a value: destination, function, first argument, argument count, result count.
  Call(u32, u32, u32, u32, u32),
  /// Copies varargs: destination, count.
  Vararg(u32, u32),
  /// Copies one indexed result: destination, first source, index.
  Pick(u32, u32, u32),
  /// Returns one register.
  Return(u32),
  /// Returns a register range: first register, count.
  ReturnRange(u32, u32),
  /// Unconditional jump.
  Jump(u32),
  /// Jumps when a register is falsy.
  JumpIfFalse(u32, u32),
  /// Jumps when a register is truthy.
  JumpIfTrue(u32, u32),
  /// Jumps when a register is `nil`.
  JumpIfNil(u32, u32),
  /// Closes open upvalues at or above a register.
  Close(u32),
}

/// Compiled chunk executed by the VM.
#[derive(Debug, Clone, PartialEq)]
pub struct LuaProto {
  /// Instruction stream.
  pub code: Vec<Instr>,
  /// Constant table; strings serve as global names.
  pub const_li: Vec<LuaValue>,
  /// Register count of one frame.
  pub max_stack: usize,
  /// Number of declared parameters.
  pub param_cnt: usize,
  /// Whether the function accepts `...`.
  pub is_vararg: bool,
  /// Nested function prototypes.
  pub child_li: Vec<Rc<LuaProto>>,
  /// How each closure upvalue is captured.
  pub up_desc_li: Vec<UpDesc>,
}

impl LuaProto {
  /// Builds one compiled chunk.
  #[inline]
  #[must_use]
  pub fn new(code: Vec<Instr>, const_li: Vec<LuaValue>, max_stack: usize) -> Self {
    Self {
      code,
      const_li,
      max_stack,
      param_cnt: 0,
      is_vararg: false,
      child_li: Vec::new(),
      up_desc_li: Vec::new(),
    }
  }
}
