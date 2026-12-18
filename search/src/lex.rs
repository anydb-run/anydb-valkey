//! Bounded lexer for the `FT.SEARCH` query grammar.

use anydb_base::cpu;

use crate::{
  error::{Error, Result},
  query::MAX_QUERY_TOKEN,
};

/// One lexical token.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Token {
  LParen,
  RParen,
  LBracket,
  RBracket,
  LBrace,
  RBrace,
  Colon,
  Pipe,
  Star,
  Minus,
  Plus,
  Arrow,
  Word(Box<str>),
  Prefix(Box<str>),
  Quoted(Box<str>),
}

/// Tokenizes one bounded query.
pub(crate) fn lex(raw: &str) -> Result<Vec<Token>> {
  let char_li: Vec<char> = raw.chars().collect();
  let mut token_li = Vec::new();
  let mut pos = 0_usize;
  while pos < char_li.len() {
    cpu::checkpoint()?;
    let ch = char_li[pos];
    if ch.is_whitespace() {
      pos += 1;
      continue;
    }
    if token_li.len() >= MAX_QUERY_TOKEN {
      return Err(Error::QueryTokenLimit);
    }
    let token = match ch {
      '(' => {
        pos += 1;
        Token::LParen
      }
      ')' => {
        pos += 1;
        Token::RParen
      }
      '[' => {
        pos += 1;
        Token::LBracket
      }
      ']' => {
        pos += 1;
        Token::RBracket
      }
      '{' => {
        pos += 1;
        Token::LBrace
      }
      '}' => {
        pos += 1;
        Token::RBrace
      }
      ':' => {
        pos += 1;
        Token::Colon
      }
      '|' => {
        pos += 1;
        Token::Pipe
      }
      '*' => {
        pos += 1;
        Token::Star
      }
      '-' => {
        pos += 1;
        Token::Minus
      }
      '+' => {
        pos += 1;
        Token::Plus
      }
      '=' if char_li.get(pos + 1) == Some(&'>') => {
        pos += 2;
        Token::Arrow
      }
      '"' => {
        pos += 1;
        let mut out = String::new();
        let mut closed = false;
        while pos < char_li.len() {
          let current = char_li[pos];
          pos += 1;
          if current == '"' {
            closed = true;
            break;
          }
          if current == '\\' {
            if let Some(escaped) = char_li.get(pos) {
              out.push(*escaped);
              pos += 1;
            }
          } else {
            out.push(current);
          }
        }
        if !closed {
          return Err(Error::QuerySyntax(Box::from("unterminated phrase")));
        }
        Token::Quoted(Box::from(out))
      }
      _ => {
        let mut out = String::new();
        let mut prefix = false;
        while pos < char_li.len() {
          let current = char_li[pos];
          // A backslash escapes the next character outside quotes too, so a
          // tag label can carry `|`, `}`, or other separators literally.
          if current == '\\' {
            pos += 1;
            match char_li.get(pos) {
              Some(escaped) => {
                out.push(*escaped);
                pos += 1;
              }
              None => out.push('\\'),
            }
            continue;
          }
          if current.is_whitespace()
            || matches!(current, '(' | ')' | '[' | ']' | '{' | '}' | ':' | '|' | '"')
            || (current == '=' && char_li.get(pos + 1) == Some(&'>'))
          {
            break;
          }
          if current == '*' {
            let next = char_li.get(pos + 1);
            let ends_here = next.is_none_or(|next| {
              next.is_whitespace()
                || matches!(next, '(' | ')' | '[' | ']' | '{' | '}' | ':' | '|' | '"')
            });
            if !ends_here {
              return Err(Error::QuerySyntax(Box::from(
                "wildcard is only allowed at the end of a term",
              )));
            }
            pos += 1;
            prefix = true;
            break;
          }
          out.push(current);
          pos += 1;
        }
        if out.is_empty() && !prefix {
          return Err(Error::QuerySyntax(Box::from("unexpected character")));
        }
        if prefix {
          if out.is_empty() {
            return Err(Error::QuerySyntax(Box::from("empty prefix")));
          }
          Token::Prefix(Box::from(out))
        } else {
          Token::Word(Box::from(out))
        }
      }
    };
    token_li.push(token);
  }
  Ok(token_li)
}
