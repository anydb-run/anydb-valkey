//! Layout contract of the Lua AST node enums.
//!
//! The statement and expression enums are allocated once per parsed node, so
//! both must stay at their 32-byte width regardless of new variants.

use core::mem::size_of;

use anydb_valkey_lua::{Expr, Stmt};

#[test]
fn enum_layout_stays_small() {
  assert_eq!(size_of::<Expr>(), 32);
  assert_eq!(size_of::<Stmt>(), 32);
}
