//! Lua 5.1 abstract syntax tree.

/// A sequence of statements.
pub type Block = Vec<Stmt>;

/// One function body.
#[derive(Debug, Clone, PartialEq)]
pub struct FuncBody {
  /// Declared parameter names.
  pub param_li: Vec<Box<str>>,
  /// Whether the body accepts `...`.
  pub is_vararg: bool,
  /// Declared statements.
  pub body: Block,
}

/// One expression.
#[derive(Debug, Clone, PartialEq)]
pub enum Expr {
  /// `nil`
  Nil,
  /// `true`
  True,
  /// `false`
  False,
  /// Numeric literal.
  Number(f64),
  /// Binary string literal.
  Str(Box<[u8]>),
  /// `...`
  Vararg,
  /// Parenthesized expression, which truncates multiple results.
  Paren(Box<Expr>),
  /// Variable reference.
  Name(Box<str>),
  /// Indexed expression `obj[key]`.
  Index(Box<Expr>, Box<Expr>),
  /// Function call `func(args)`.
  Call(Box<Expr>, Vec<Expr>),
  /// Method call `obj:name(args)`.
  Method(Box<Expr>, Box<MethodCall>),
  /// Anonymous function.
  Func(Box<FuncBody>),
  /// Table constructor.
  Table(Vec<Field>),
  /// Binary operation.
  Bin(BinOp, Box<Expr>, Box<Expr>),
  /// Unary operation.
  Un(UnOp, Box<Expr>),
}

/// Arguments and name of one method call.
#[derive(Debug, Clone, PartialEq)]
pub struct MethodCall {
  /// Method name.
  pub name: Box<str>,
  /// Call arguments.
  pub arg_li: Vec<Expr>,
}

/// One table constructor field.
#[derive(Debug, Clone, PartialEq)]
pub enum Field {
  /// Positional value.
  Pos(Expr),
  /// Named value `name = exp`.
  Named(Box<str>, Expr),
  /// Keyed value `[exp] = exp`.
  Keyed(Expr, Expr),
}

/// Binary operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinOp {
  /// `+`
  Add,
  /// `-`
  Sub,
  /// `*`
  Mul,
  /// `/`
  Div,
  /// `%`
  Mod,
  /// `^`
  Pow,
  /// `..`
  Concat,
  /// `==`
  Eq,
  /// `~=`
  Ne,
  /// `<`
  Lt,
  /// `<=`
  Le,
  /// `>`
  Gt,
  /// `>=`
  Ge,
  /// `and`
  And,
  /// `or`
  Or,
}

/// Unary operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnOp {
  /// `-`
  Neg,
  /// `not`
  Not,
  /// `#`
  Len,
}

/// One statement.
///
/// Every variant with a multi-field payload stores it behind one `Box`, so the
/// statement enum stays small while a compiled block remains a dense
/// `Vec<Stmt>`. The payload structs keep the parser and compiler readable
/// instead of exposing nested boxed tuples.
#[derive(Debug, Clone, PartialEq)]
pub enum Stmt {
  /// Multiple assignment.
  Assign(Box<AssignStmt>),
  /// Local declaration.
  Local(Box<LocalStmt>),
  /// Local recursive function.
  LocalFunc(Box<str>, Box<FuncBody>),
  /// Call used as a statement.
  Call(Expr),
  /// `do ... end`
  Do(Block),
  /// `while cond do ... end`
  While(Box<WhileStmt>),
  /// `repeat ... until cond`
  Repeat(Box<RepeatStmt>),
  /// `if ... elseif ... else ... end`
  If(Box<IfStmt>),
  /// Numeric `for`.
  NumFor(Box<NumForStmt>),
  /// Generic `for`.
  GenFor(Box<GenForStmt>),
  /// `return ...`
  Return(Vec<Expr>),
  /// `break`
  Break,
}

/// Targets and values of one assignment.
#[derive(Debug, Clone, PartialEq)]
pub struct AssignStmt {
  /// Assignment targets.
  pub target_li: Vec<Expr>,
  /// Assigned values.
  pub value_li: Vec<Expr>,
}

/// Names and initial values of one local declaration.
#[derive(Debug, Clone, PartialEq)]
pub struct LocalStmt {
  /// Declared names.
  pub name_li: Vec<Box<str>>,
  /// Initial values.
  pub value_li: Vec<Expr>,
}

/// Condition and body of one `while` loop.
#[derive(Debug, Clone, PartialEq)]
pub struct WhileStmt {
  /// Loop condition.
  pub cond: Expr,
  /// Loop body.
  pub body: Block,
}

/// Body and condition of one `repeat` loop.
#[derive(Debug, Clone, PartialEq)]
pub struct RepeatStmt {
  /// Loop body.
  pub body: Block,
  /// Stop condition.
  pub cond: Expr,
}

/// Branches and optional else body of one `if`.
#[derive(Debug, Clone, PartialEq)]
pub struct IfStmt {
  /// `if`/`elseif` conditions with their bodies.
  pub branch_li: Vec<(Expr, Block)>,
  /// Optional `else` body.
  pub else_body: Option<Block>,
}

/// Numeric `for` loop.
#[derive(Debug, Clone, PartialEq)]
pub struct NumForStmt {
  /// Loop variable.
  pub name: Box<str>,
  /// Initial value.
  pub start: Expr,
  /// Limit value.
  pub stop: Expr,
  /// Optional step.
  pub step: Option<Expr>,
  /// Loop body.
  pub body: Block,
}

/// Generic `for` loop.
#[derive(Debug, Clone, PartialEq)]
pub struct GenForStmt {
  /// Loop variables.
  pub name_li: Vec<Box<str>>,
  /// Iterator expression list.
  pub expr_li: Vec<Expr>,
  /// Loop body.
  pub body: Block,
}
