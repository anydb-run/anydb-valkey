//! Lua 5.1 pattern engine over raw bytes.

use anydb_base::cpu;

use crate::{Error, Result};

const CHECK_STRIDE: usize = 256;
const MAX_DEPTH: usize = 200;

/// One finished capture.
#[derive(Debug, Clone, Copy)]
pub(super) enum Capture {
  /// A span of the source.
  Span(usize, usize),
  /// A position capture, zero based.
  Pos(usize),
}

/// One successful pattern match.
#[derive(Debug, Clone)]
pub(super) struct Match {
  /// Zero-based match start.
  pub start: usize,
  /// Zero-based match end, exclusive.
  pub end: usize,
  /// Captures in opening order.
  pub capture_li: Vec<Capture>,
}

/// Runs an unanchored search starting at `init`.
pub(super) fn find(src: &[u8], pat: &[u8], init: usize, plain: bool) -> Result<Option<Match>> {
  if plain {
    return plain_find(src, pat, init);
  }
  let (pat, anchored) = match pat.first() {
    Some(b'^') => (&pat[1..], true),
    _ => (pat, false),
  };
  let start = init.min(src.len());
  let mut state = State {
    src,
    pat,
    capture_li: Vec::new(),
    step_cnt: 0,
    depth: 0,
    failure: None,
  };
  let last = if anchored { start } else { src.len() };
  for at in start..=last {
    state.capture_li.clear();
    let end = state.do_match(at, 0);
    if let Some(err) = state.failure.take() {
      return Err(err);
    }
    if let Some(end) = end {
      return Ok(Some(state.finish(at, end)));
    }
  }
  Ok(None)
}

fn plain_find(src: &[u8], pat: &[u8], init: usize) -> Result<Option<Match>> {
  let start = init.min(src.len());
  if pat.is_empty() {
    return Ok(Some(Match {
      start,
      end: start,
      capture_li: Vec::new(),
    }));
  }
  for (at, window) in src[start..].windows(pat.len()).enumerate() {
    if at.is_multiple_of(CHECK_STRIDE) {
      cpu::checkpoint()?;
    }
    if window == pat {
      return Ok(Some(Match {
        start: start + at,
        end: start + at + pat.len(),
        capture_li: Vec::new(),
      }));
    }
  }
  Ok(None)
}

struct State<'a> {
  src: &'a [u8],
  pat: &'a [u8],
  capture_li: Vec<Capture>,
  step_cnt: usize,
  depth: usize,
  failure: Option<Error>,
}

impl State<'_> {
  // Backtracking runs inside one VM instruction. Unwind every alternative on timeout.
  fn tick(&mut self) -> Option<()> {
    if self.failure.is_some() {
      return None;
    }
    self.step_cnt = self.step_cnt.wrapping_add(1);
    if self.step_cnt.is_multiple_of(CHECK_STRIDE)
      && let Err(err) = cpu::checkpoint()
    {
      self.failure = Some(err.into());
      return None;
    }
    Some(())
  }

  fn finish(&self, start: usize, end: usize) -> Match {
    Match {
      start,
      end,
      capture_li: self.capture_li.clone(),
    }
  }

  fn do_match(&mut self, s: usize, p: usize) -> Option<usize> {
    self.tick()?;
    if self.depth >= MAX_DEPTH {
      self.failure = Some(Error::Runtime("pattern too complex"));
      return None;
    }
    self.depth += 1;
    let result = self.match_item(s, p);
    self.depth -= 1;
    result
  }

  fn match_item(&mut self, mut s: usize, mut p: usize) -> Option<usize> {
    // A run of deterministic items needs no backtracking frames, even for long strings.
    let ch = loop {
      let Some(&ch) = self.pat.get(p) else {
        return Some(s);
      };
      if matches!(ch, b'(' | b')')
        || (ch == b'$' && p + 1 == self.pat.len())
        || (ch == b'%' && matches!(self.pat.get(p + 1), Some(b'b' | b'f' | b'0'..=b'9')))
      {
        break ch;
      }
      let end = self.item_end(p)?;
      if matches!(self.pat.get(end), Some(b'?' | b'*' | b'+' | b'-')) {
        return self.do_item(s, p, end);
      }
      s = self.single(s, p, end)?;
      p = end;
      self.tick()?;
    };
    match ch {
      b'(' => {
        let saved = self.capture_li.len();
        if self.pat.get(p + 1) == Some(&b')') {
          self.capture_li.push(Capture::Pos(s));
          return match self.do_match(s, p + 2) {
            Some(end) => Some(end),
            None => {
              self.capture_li.truncate(saved);
              None
            }
          };
        }
        self.capture_li.push(Capture::Span(s, usize::MAX));
        match self.do_match(s, p + 1) {
          Some(end) => Some(end),
          None => {
            self.capture_li.truncate(saved);
            None
          }
        }
      }
      b')' => {
        let slot = self
          .capture_li
          .iter()
          .rposition(|cap| matches!(cap, Capture::Span(_, end) if *end == usize::MAX))?;
        if let Some(Capture::Span(_, end)) = self.capture_li.get_mut(slot) {
          *end = s;
        }
        self.do_match(s, p + 1)
      }
      b'$' if p + 1 == self.pat.len() => (s == self.src.len()).then_some(s),
      b'%' => self.do_percent(s, p),
      _ => None,
    }
  }

  fn do_percent(&mut self, s: usize, p: usize) -> Option<usize> {
    match self.pat.get(p + 1).copied()? {
      b'b' => {
        let open = *self.pat.get(p + 2)?;
        let close = *self.pat.get(p + 3)?;
        if self.src.get(s) != Some(&open) {
          return None;
        }
        let mut depth = 1usize;
        let mut at = s + 1;
        while at < self.src.len() {
          self.tick()?;
          let byte = *self.src.get(at)?;
          if byte == close {
            depth -= 1;
            if depth == 0 {
              return self.do_match(at + 1, p + 4);
            }
          } else if byte == open {
            depth += 1;
          }
          at += 1;
        }
        None
      }
      b'f' => {
        let (set, next) = self.class_span(p + 2)?;
        let prev = if s == 0 { 0 } else { *self.src.get(s - 1)? };
        let cur = self.src.get(s).copied().unwrap_or(0);
        if in_set(prev, set) || !in_set(cur, set) {
          return None;
        }
        self.do_match(s, next)
      }
      digit @ b'0'..=b'9' => {
        if digit == b'0' {
          return None;
        }
        let slot = usize::from(digit - b'1');
        let (cap_start, cap_end) = match self.capture_li.get(slot) {
          Some(Capture::Span(start, end)) if *end != usize::MAX => (*start, *end),
          _ => return None,
        };
        let len = cap_end.saturating_sub(cap_start);
        if self.src.get(s..s + len)? != self.src.get(cap_start..cap_end)? {
          return None;
        }
        self.do_match(s + len, p + 2)
      }
      _ => None,
    }
  }

  fn do_item(&mut self, s: usize, p: usize, item_end: usize) -> Option<usize> {
    match self.pat.get(item_end).copied() {
      Some(b'?') => {
        let saved = self.capture_li.clone();
        if let Some(next) = self.single(s, p, item_end)
          && let Some(end) = self.do_match(next, item_end + 1)
        {
          return Some(end);
        }
        self.capture_li = saved;
        self.do_match(s, item_end + 1)
      }
      Some(b'*') => self.max_expand(s, p, item_end, item_end + 1),
      Some(b'+') => {
        let next = self.single(s, p, item_end)?;
        self.max_expand(next, p, item_end, item_end + 1)
      }
      Some(b'-') => self.min_expand(s, p, item_end, item_end + 1),
      _ => None,
    }
  }

  fn max_expand(&mut self, s: usize, p: usize, item_end: usize, rest: usize) -> Option<usize> {
    let mut count = 0usize;
    while self.single(s + count, p, item_end).is_some() {
      self.tick()?;
      count += 1;
    }
    loop {
      self.tick()?;
      let saved = self.capture_li.clone();
      if let Some(end) = self.do_match(s + count, rest) {
        return Some(end);
      }
      self.capture_li = saved;
      if count == 0 {
        return None;
      }
      count -= 1;
    }
  }

  fn min_expand(&mut self, mut s: usize, p: usize, item_end: usize, rest: usize) -> Option<usize> {
    loop {
      self.tick()?;
      let saved = self.capture_li.clone();
      if let Some(end) = self.do_match(s, rest) {
        return Some(end);
      }
      self.capture_li = saved;
      s = self.single(s, p, item_end)?;
    }
  }

  fn item_end(&self, p: usize) -> Option<usize> {
    match self.pat.get(p)? {
      b'[' => self.class_span(p).map(|(_, next)| next),
      b'%' => Some(p + 2),
      _ => Some(p + 1),
    }
  }

  fn class_span(&self, p: usize) -> Option<(&[u8], usize)> {
    if self.pat.get(p) != Some(&b'[') {
      return None;
    }
    let mut at = p + 1;
    if self.pat.get(at) == Some(&b'^') {
      at += 1;
    }
    if self.pat.get(at) == Some(&b']') {
      at += 1;
    }
    while at < self.pat.len() {
      match self.pat.get(at) {
        Some(b'%') => at += 2,
        Some(b']') => {
          at += 1;
          return self.pat.get(p..at).map(|set| (set, at));
        }
        Some(_) => at += 1,
        None => break,
      }
    }
    None
  }

  fn single(&self, s: usize, p: usize, item_end: usize) -> Option<usize> {
    let byte = *self.src.get(s)?;
    let ch = *self.pat.get(p)?;
    let ok = match ch {
      b'.' => true,
      b'[' => in_set(byte, self.pat.get(p..item_end)?),
      b'%' => class_match(byte, *self.pat.get(p + 1)?),
      other => byte == other,
    };
    ok.then_some(s + 1)
  }
}

fn in_set(byte: u8, set: &[u8]) -> bool {
  let mut body = set;
  if body.first() == Some(&b'[') {
    body = &body[1..];
  }
  if body.last() == Some(&b']') {
    body = &body[..body.len() - 1];
  }
  let (negate, body) = match body.first() {
    Some(b'^') => (true, &body[1..]),
    _ => (false, body),
  };
  let mut at = 0usize;
  let mut hit = false;
  while at < body.len() {
    let ch = *body.get(at).unwrap_or(&0);
    if ch == b'%' {
      if let Some(&class) = body.get(at + 1)
        && class_match(byte, class)
      {
        hit = true;
      }
      at += 2;
      continue;
    }
    if body.get(at + 1) == Some(&b'-') && at + 2 < body.len() {
      let high = *body.get(at + 2).unwrap_or(&0);
      if (ch..=high).contains(&byte) {
        hit = true;
      }
      at += 3;
      continue;
    }
    if ch == byte {
      hit = true;
    }
    at += 1;
  }
  hit != negate
}

fn class_match(byte: u8, class: u8) -> bool {
  let (target, negate) = if class.is_ascii_uppercase() {
    (class.to_ascii_lowercase(), true)
  } else {
    (class, false)
  };
  let hit = match target {
    b'a' => byte.is_ascii_alphabetic(),
    b'c' => byte.is_ascii_control(),
    b'd' => byte.is_ascii_digit(),
    b'l' => byte.is_ascii_lowercase(),
    b'p' => byte.is_ascii_punctuation(),
    b's' => byte.is_ascii_whitespace(),
    b'u' => byte.is_ascii_uppercase(),
    b'w' => byte.is_ascii_alphanumeric(),
    b'x' => byte.is_ascii_hexdigit(),
    b'z' => byte == 0,
    _ => byte == class,
  };
  hit != negate
}
