//! Inline command splitting, quoting and `sdssplitargs` escapes.

use anydb_valkey_proto::{CmdArg, Error, INLINE_MAX_BYTES, parse_inline};

fn check<const N: usize>(line: &[u8], expected: [&[u8]; N]) {
  let arg_li = parse_inline(line).unwrap();
  let got: Vec<&[u8]> = arg_li.iter().map(CmdArg::as_bytes).collect();
  assert_eq!(got.as_slice(), expected.as_slice(), "line {:?}", line);
}

#[test]
fn split_plain_word_and_skip_blank() {
  check(b"SET foo bar", [b"SET", b"foo", b"bar"]);
  check(b"  \t SET   foo\tbar  ", [b"SET", b"foo", b"bar"]);
  check(b"   \t \r\n", []);
  check(b"", []);
}

#[test]
fn accept_crlf_and_lf_terminator() {
  check(b"PING\r\n", [b"PING"]);
  check(b"PING\n", [b"PING"]);
  check(b"GET key\r\n", [b"GET", b"key"]);
}

#[test]
fn strips_only_one_terminator() {
  check(b"PING\r\n\r\n", [b"PING"]);
  check(b"A\nB\n", [b"A", b"B"]);
}

#[test]
fn plain_token_stays_borrowed() {
  let line = b"GET key";
  let arg_li = parse_inline(line).unwrap();
  let base = line.as_ptr() as usize;
  for arg in &arg_li {
    assert!(matches!(arg, CmdArg::Borrowed(_)));
    let ptr = arg.as_bytes().as_ptr() as usize;
    assert!((base..base + line.len()).contains(&ptr));
  }
}

#[test]
fn quote_groups_word_and_is_removed() {
  check(b"SET \"a b\" 'c d'", [b"SET", b"a b", b"c d"]);
  check(b"\"foo\"bar", [b"foobar"]);
  check(b"'' \"\"", [b"", b""]);
}

#[test]
fn double_quote_escape_decodes() {
  check(b"\"a\\nb\\rc\\td\\be\\af\"", [b"a\nb\rc\td\x08e\x07f"]);
  check(b"\"quote:\\\" slash:\\\\\"", [b"quote:\" slash:\\"]);
  check(b"\"\\x41\\x42\\xff\"", [b"AB\xff"]);
}

#[test]
fn malformed_hex_escape_falls_back_to_the_literal_letter() {
  check(b"\"\\xZZ\"", [b"xZZ"]);
  check(b"\"\\x4\"", [b"x4"]);
}

#[test]
fn single_quote_escapes_only_the_quote() {
  check(b"'a\\'b'", [b"a'b"]);
  check(b"'a\\nb'", [b"a\\nb"]);
}

#[test]
fn unquoted_backslash_is_literal() {
  check(b"foo\\bar", [b"foo\\bar"]);
}

#[test]
fn unbalanced_quote_fails() {
  assert!(matches!(parse_inline(b"\"abc"), Err(Error::Inline)));
  assert!(matches!(parse_inline(b"'abc"), Err(Error::Inline)));
  assert!(matches!(parse_inline(b"\"abc'"), Err(Error::Inline)));
}

#[test]
fn oversized_inline_line_is_rejected() {
  let mut line = vec![b'a'; INLINE_MAX_BYTES + 1];
  assert!(matches!(parse_inline(&line), Err(Error::InlineTooLong)));
  line.pop();
  assert_eq!(parse_inline(&line).unwrap().len(), 1);
}

#[test]
fn embedded_nul_stays_in_the_argument() {
  check(b"PING\0TRAIL", [b"PING\0TRAIL"]);
  check(b"SET key a\0b", [b"SET", b"key", b"a\0b"]);
  check(b"SET \"a\0b\" c", [b"SET", b"a\0b", b"c"]);
  check(b"SET 'a\0b' c", [b"SET", b"a\0b", b"c"]);
  check(b"SET \"a\\x00b\" c", [b"SET", b"a\0b", b"c"]);
  check(b"\0ONLY", [b"\0ONLY"]);
}

#[test]
fn every_c_isspace_byte_separates_arguments() {
  // `sdssplitargs` treats vertical tab and form feed as blanks; the token loop
  // must apply the same set as the leading-skip loop.
  check(b"A\x0bB\x0cC", [b"A", b"B", b"C"]);
  check(b"A \x0b \x0c B", [b"A", b"B"]);
}
