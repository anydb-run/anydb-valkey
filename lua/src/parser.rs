//! Recursive-descent Lua 5.1 parser.
//!
//! The parser feeds the bytecode compiler with a compact AST. Expression
//! precedence follows the Lua 5.1 manual; `..` and `^` are right associative.

use crate::{
  Error, Result,
  ast::{
    AssignStmt, BinOp, Block, Expr, Field, FuncBody, GenForStmt, IfStmt, LocalStmt, MethodCall,
    NumForStmt, RepeatStmt, Stmt, UnOp, WhileStmt,
  },
  lexer::{Lexer, Tok, Token},
};

/// Maximum expression and statement nesting admitted by the parser.
pub const MAX_PARSE_DEPTH: u32 = 200;

const UNARY_PRIORITY: u8 = 8;

type BinInfo = (BinOp, u8, u8);

/// Parses one complete Lua chunk.
pub fn parse_chunk(src: &[u8]) -> Result<FuncBody> {
  let mut parser = Parser::new(src);
  let body = parser.block()?;
  parser.expect_eof()?;
  Ok(FuncBody {
    param_li: Vec::new(),
    is_vararg: true,
    body,
  })
}

struct Parser<'a> {
  lexer: Lexer<'a>,
  ahead: Option<Tok>,
  second: Option<Tok>,
  depth: u32,
}

impl<'a> Parser<'a> {
  fn new(src: &'a [u8]) -> Self {
    Self {
      lexer: Lexer::new(src),
      ahead: None,
      second: None,
      depth: 0,
    }
  }

  fn fill(&mut self, second: bool) -> Result<()> {
    if self.ahead.is_none() {
      self.ahead = Some(self.lexer.next_tok()?);
    }
    if second && self.second.is_none() {
      self.second = Some(self.lexer.next_tok()?);
    }
    Ok(())
  }

  fn peek(&mut self) -> Result<Token> {
    self.fill(false)?;
    self
      .ahead
      .as_ref()
      .map(|item| item.tok.clone())
      .ok_or(Error::Runtime("lexer lookahead vanished"))
  }

  fn line(&mut self) -> Result<u32> {
    self.fill(false)?;
    self.ahead.as_ref().map_or(Ok(1), |item| Ok(item.line))
  }

  fn bump(&mut self) -> Result<Token> {
    self.fill(false)?;
    let item = self
      .ahead
      .take()
      .ok_or(Error::Runtime("lexer lookahead vanished"))?;
    self.ahead = self.second.take();
    Ok(item.tok)
  }

  fn eat(&mut self, want: &Token) -> Result<bool> {
    if &self.peek()? == want {
      self.bump()?;
      return Ok(true);
    }
    Ok(false)
  }

  fn expect(&mut self, want: &Token) -> Result<()> {
    if self.eat(want)? {
      return Ok(());
    }
    let found = self.peek()?.label();
    Err(self.err(format!("expected '{}', found '{found}'", want.label())))
  }

  fn expect_eof(&mut self) -> Result<()> {
    if self.peek()? == Token::Eof {
      return Ok(());
    }
    let found = self.peek()?.label();
    Err(self.err(format!("expected end of input, found '{found}'")))
  }

  fn expect_name(&mut self) -> Result<Box<str>> {
    let line = self.line()?;
    match self.bump()? {
      Token::Name(name) => Ok(name),
      other => Err(Error::Syntax(
        format!("line {line}: expected name, found '{}'", other.label()).into_boxed_str(),
      )),
    }
  }

  fn err(&mut self, msg: String) -> Error {
    let line = self.line().unwrap_or(1);
    Error::Syntax(format!("line {line}: {msg}").into_boxed_str())
  }

  fn enter(&mut self) -> Result<()> {
    self.depth += 1;
    if self.depth > MAX_PARSE_DEPTH {
      return Err(self.err("chunk nesting exceeds the parse limit".to_owned()));
    }
    Ok(())
  }

  fn leave(&mut self) {
    self.depth = self.depth.saturating_sub(1);
  }

  fn block(&mut self) -> Result<Block> {
    self.enter()?;
    let mut stmt_li = Vec::new();
    loop {
      match self.peek()? {
        Token::Eof | Token::End | Token::Else | Token::Elseif | Token::Until => break,
        _ => {}
      }
      let stmt = self.stmt()?;
      let last = matches!(stmt, Stmt::Return(_) | Stmt::Break);
      if matches!(stmt, Stmt::Break) {
        let _ = self.eat(&Token::Semi)?;
      }
      stmt_li.push(stmt);
      if last {
        match self.peek()? {
          Token::Eof | Token::End | Token::Else | Token::Elseif | Token::Until => break,
          _ => {
            return Err(
              self.err("'return' or 'break' must be the last statement in a block".to_owned()),
            );
          }
        }
      }
    }
    self.leave();
    Ok(stmt_li)
  }

  fn stmt(&mut self) -> Result<Stmt> {
    match self.peek()? {
      Token::Semi => {
        self.bump()?;
        Ok(Stmt::Do(Vec::new()))
      }
      Token::Break => {
        self.bump()?;
        Ok(Stmt::Break)
      }
      Token::Do => {
        self.bump()?;
        let body = self.block()?;
        self.expect(&Token::End)?;
        Ok(Stmt::Do(body))
      }
      Token::While => self.while_stmt(),
      Token::Repeat => self.repeat_stmt(),
      Token::If => self.if_stmt(),
      Token::For => self.for_stmt(),
      Token::Function => self.function_stmt(),
      Token::Local => self.local_stmt(),
      Token::Return => self.return_stmt(),
      _ => self.expr_stmt(),
    }
  }

  fn while_stmt(&mut self) -> Result<Stmt> {
    self.bump()?;
    let cond = self.expr()?;
    self.expect(&Token::Do)?;
    let body = self.block()?;
    self.expect(&Token::End)?;
    Ok(Stmt::While(Box::new(WhileStmt { cond, body })))
  }

  fn repeat_stmt(&mut self) -> Result<Stmt> {
    self.bump()?;
    let body = self.block()?;
    self.expect(&Token::Until)?;
    let cond = self.expr()?;
    Ok(Stmt::Repeat(Box::new(RepeatStmt { body, cond })))
  }

  fn if_stmt(&mut self) -> Result<Stmt> {
    self.bump()?;
    let mut branch_li = Vec::new();
    let cond = self.expr()?;
    self.expect(&Token::Then)?;
    branch_li.push((cond, self.block()?));
    while self.eat(&Token::Elseif)? {
      let cond = self.expr()?;
      self.expect(&Token::Then)?;
      branch_li.push((cond, self.block()?));
    }
    let else_body = if self.eat(&Token::Else)? {
      Some(self.block()?)
    } else {
      None
    };
    self.expect(&Token::End)?;
    Ok(Stmt::If(Box::new(IfStmt {
      branch_li,
      else_body,
    })))
  }

  fn for_stmt(&mut self) -> Result<Stmt> {
    self.bump()?;
    let first = self.expect_name()?;
    if self.eat(&Token::Assign)? {
      let start = self.expr()?;
      self.expect(&Token::Comma)?;
      let stop = self.expr()?;
      let step = if self.eat(&Token::Comma)? {
        Some(self.expr()?)
      } else {
        None
      };
      self.expect(&Token::Do)?;
      let body = self.block()?;
      self.expect(&Token::End)?;
      return Ok(Stmt::NumFor(Box::new(NumForStmt {
        name: first,
        start,
        stop,
        step,
        body,
      })));
    }
    let mut name_li = vec![first];
    while self.eat(&Token::Comma)? {
      name_li.push(self.expect_name()?);
    }
    self.expect(&Token::In)?;
    let expr_li = self.expr_list()?;
    self.expect(&Token::Do)?;
    let body = self.block()?;
    self.expect(&Token::End)?;
    Ok(Stmt::GenFor(Box::new(GenForStmt {
      name_li,
      expr_li,
      body,
    })))
  }

  fn function_stmt(&mut self) -> Result<Stmt> {
    self.bump()?;
    let mut target = Expr::Name(self.expect_name()?);
    while self.eat(&Token::Dot)? {
      let field = self.expect_name()?;
      target = Expr::Index(
        Box::new(target),
        Box::new(Expr::Str(Box::from(field.as_bytes()))),
      );
    }
    let method = if self.eat(&Token::Colon)? {
      Some(self.expect_name()?)
    } else {
      None
    };
    let is_method = method.is_some();
    if let Some(name) = method {
      target = Expr::Index(
        Box::new(target),
        Box::new(Expr::Str(Box::from(name.as_bytes()))),
      );
    }
    let body = self.func_body(is_method)?;
    Ok(Stmt::Assign(Box::new(AssignStmt {
      target_li: vec![target],
      value_li: vec![Expr::Func(Box::new(body))],
    })))
  }

  fn local_stmt(&mut self) -> Result<Stmt> {
    self.bump()?;
    if self.eat(&Token::Function)? {
      let name = self.expect_name()?;
      let body = self.func_body(false)?;
      return Ok(Stmt::LocalFunc(name, Box::new(body)));
    }
    let mut name_li = vec![self.expect_name()?];
    while self.eat(&Token::Comma)? {
      name_li.push(self.expect_name()?);
    }
    let value_li = if self.eat(&Token::Assign)? {
      self.expr_list()?
    } else {
      Vec::new()
    };
    Ok(Stmt::Local(Box::new(LocalStmt { name_li, value_li })))
  }

  fn return_stmt(&mut self) -> Result<Stmt> {
    self.bump()?;
    let expr_li = match self.peek()? {
      Token::Eof | Token::End | Token::Else | Token::Elseif | Token::Until | Token::Semi => {
        Vec::new()
      }
      _ => self.expr_list()?,
    };
    let _ = self.eat(&Token::Semi)?;
    Ok(Stmt::Return(expr_li))
  }

  fn expr_stmt(&mut self) -> Result<Stmt> {
    let first = self.suffixed_exp()?;
    if self.peek()? == Token::Assign || self.peek()? == Token::Comma {
      let mut target_li = vec![first];
      while self.eat(&Token::Comma)? {
        target_li.push(self.suffixed_exp()?);
      }
      self.expect(&Token::Assign)?;
      for target in &target_li {
        if !matches!(target, Expr::Name(_) | Expr::Index(_, _)) {
          return Err(self.err("assignment target must be a name or an index".to_owned()));
        }
      }
      return Ok(Stmt::Assign(Box::new(AssignStmt {
        target_li,
        value_li: self.expr_list()?,
      })));
    }
    if !matches!(first, Expr::Call(_, _) | Expr::Method(_, _)) {
      return Err(self.err("expression statement must be a call".to_owned()));
    }
    Ok(Stmt::Call(first))
  }

  fn expr_list(&mut self) -> Result<Vec<Expr>> {
    let mut expr_li = vec![self.expr()?];
    while self.eat(&Token::Comma)? {
      expr_li.push(self.expr()?);
    }
    Ok(expr_li)
  }

  fn expr(&mut self) -> Result<Expr> {
    self.sub_expr(0)
  }

  fn sub_expr(&mut self, limit: u8) -> Result<Expr> {
    self.enter()?;
    let mut left = match self.peek()? {
      Token::Not => {
        self.bump()?;
        Expr::Un(UnOp::Not, Box::new(self.sub_expr(UNARY_PRIORITY)?))
      }
      Token::Minus => {
        self.bump()?;
        Expr::Un(UnOp::Neg, Box::new(self.sub_expr(UNARY_PRIORITY)?))
      }
      Token::Hash => {
        self.bump()?;
        Expr::Un(UnOp::Len, Box::new(self.sub_expr(UNARY_PRIORITY)?))
      }
      _ => self.simple_exp()?,
    };
    while let Some((op, left_pri, right_pri)) = self.bin_op()? {
      if left_pri <= limit {
        break;
      }
      self.bump()?;
      let right = self.sub_expr(right_pri)?;
      left = Expr::Bin(op, Box::new(left), Box::new(right));
    }
    self.leave();
    Ok(left)
  }

  fn bin_op(&mut self) -> Result<Option<BinInfo>> {
    let op = match self.peek()? {
      Token::Or => (BinOp::Or, 1, 1),
      Token::And => (BinOp::And, 2, 2),
      Token::Lt => (BinOp::Lt, 3, 3),
      Token::Gt => (BinOp::Gt, 3, 3),
      Token::Le => (BinOp::Le, 3, 3),
      Token::Ge => (BinOp::Ge, 3, 3),
      Token::Ne => (BinOp::Ne, 3, 3),
      Token::Eq => (BinOp::Eq, 3, 3),
      Token::DotDot => (BinOp::Concat, 5, 4),
      Token::Plus => (BinOp::Add, 6, 6),
      Token::Minus => (BinOp::Sub, 6, 6),
      Token::Star => (BinOp::Mul, 7, 7),
      Token::Slash => (BinOp::Div, 7, 7),
      Token::Percent => (BinOp::Mod, 7, 7),
      Token::Caret => (BinOp::Pow, 10, 9),
      _ => return Ok(None),
    };
    Ok(Some(op))
  }

  fn simple_exp(&mut self) -> Result<Expr> {
    match self.peek()? {
      Token::Nil => {
        self.bump()?;
        Ok(Expr::Nil)
      }
      Token::True => {
        self.bump()?;
        Ok(Expr::True)
      }
      Token::False => {
        self.bump()?;
        Ok(Expr::False)
      }
      Token::Number(raw) => {
        self.bump()?;
        Ok(Expr::Number(raw))
      }
      Token::Str(raw) => {
        self.bump()?;
        Ok(Expr::Str(raw))
      }
      Token::Ellipsis => {
        self.bump()?;
        Ok(Expr::Vararg)
      }
      Token::Function => {
        self.bump()?;
        Ok(Expr::Func(Box::new(self.func_body(false)?)))
      }
      Token::LBrace => self.table(),
      _ => self.suffixed_exp(),
    }
  }

  fn suffixed_exp(&mut self) -> Result<Expr> {
    let mut expr = match self.bump()? {
      Token::Name(name) => Expr::Name(name),
      Token::LParen => {
        let inner = self.expr()?;
        self.expect(&Token::RParen)?;
        Expr::Paren(Box::new(inner))
      }
      other => {
        return Err(Error::Syntax(
          format!("unexpected token '{}'", other.label()).into_boxed_str(),
        ));
      }
    };
    loop {
      match self.peek()? {
        Token::Dot => {
          self.bump()?;
          let name = self.expect_name()?;
          expr = Expr::Index(
            Box::new(expr),
            Box::new(Expr::Str(Box::from(name.as_bytes()))),
          );
        }
        Token::LBracket => {
          self.bump()?;
          let key = self.expr()?;
          self.expect(&Token::RBracket)?;
          expr = Expr::Index(Box::new(expr), Box::new(key));
        }
        Token::Colon => {
          self.bump()?;
          let name = self.expect_name()?;
          let arg_li = self.call_arg()?;
          expr = Expr::Method(Box::new(expr), Box::new(MethodCall { name, arg_li }));
        }
        Token::LParen | Token::LBrace | Token::Str(_) => {
          let arg_li = self.call_arg()?;
          expr = Expr::Call(Box::new(expr), arg_li);
        }
        _ => break,
      }
    }
    Ok(expr)
  }

  fn call_arg(&mut self) -> Result<Vec<Expr>> {
    match self.peek()? {
      Token::LParen => {
        self.bump()?;
        if self.eat(&Token::RParen)? {
          return Ok(Vec::new());
        }
        let arg_li = self.expr_list()?;
        self.expect(&Token::RParen)?;
        Ok(arg_li)
      }
      Token::LBrace => Ok(vec![self.table()?]),
      Token::Str(raw) => {
        let raw = raw.clone();
        self.bump()?;
        Ok(vec![Expr::Str(raw)])
      }
      _ => Err(self.err("expected function arguments".to_owned())),
    }
  }

  fn table(&mut self) -> Result<Expr> {
    self.expect(&Token::LBrace)?;
    let mut field_li = Vec::new();
    while self.peek()? != Token::RBrace {
      let field = match self.peek()? {
        Token::LBracket => {
          self.bump()?;
          let key = self.expr()?;
          self.expect(&Token::RBracket)?;
          self.expect(&Token::Assign)?;
          Field::Keyed(key, self.expr()?)
        }
        Token::Name(name) if self.ahead_name_is_field()? => {
          self.bump()?;
          self.expect(&Token::Assign)?;
          Field::Named(name, self.expr()?)
        }
        _ => Field::Pos(self.expr()?),
      };
      field_li.push(field);
      if self.eat(&Token::Comma)? || self.eat(&Token::Semi)? {
        continue;
      }
      break;
    }
    self.expect(&Token::RBrace)?;
    Ok(Expr::Table(field_li))
  }

  fn ahead_name_is_field(&mut self) -> Result<bool> {
    self.fill(true)?;
    let is_name = self
      .ahead
      .as_ref()
      .is_some_and(|item| matches!(item.tok, Token::Name(_)));
    let is_assign = self
      .second
      .as_ref()
      .is_some_and(|item| item.tok == Token::Assign);
    Ok(is_name && is_assign)
  }

  fn func_body(&mut self, method: bool) -> Result<FuncBody> {
    self.expect(&Token::LParen)?;
    let mut param_li = Vec::new();
    if method {
      param_li.push(Box::from("self"));
    }
    let mut is_vararg = false;
    if self.peek()? != Token::RParen {
      loop {
        match self.bump()? {
          Token::Name(name) => param_li.push(name),
          Token::Ellipsis => {
            is_vararg = true;
            break;
          }
          other => {
            return Err(Error::Syntax(
              format!("expected parameter name, found '{}'", other.label()).into_boxed_str(),
            ));
          }
        }
        if !self.eat(&Token::Comma)? {
          break;
        }
      }
    }
    self.expect(&Token::RParen)?;
    let body = self.block()?;
    self.expect(&Token::End)?;
    Ok(FuncBody {
      param_li,
      is_vararg,
      body,
    })
  }
}
