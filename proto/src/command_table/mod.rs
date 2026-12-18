//! Static metadata for the full Valkey 9.2.1 command catalogue.
//!
//! [`COMMAND_SPEC_TABLE`] is a compile-time sorted slice generated from the
//! upstream `commands/*.json` files by `tool/command_table_gen.js`. Names are
//! normalized to uppercase, and a container subcommand is keyed as
//! `CONTAINER|SUBCOMMAND`, so both lookups below are a zero-allocation binary
//! search over read-only memory.

use core::{cmp::Ordering, iter::once};

mod data;
mod spec;

pub use data::COMMAND_SPEC_TABLE;
pub use spec::{
  AclCatFlags, ChannelFlags, ChannelSpec, CmdFlags, CommandSpec, DbIdArgs, KeyBeginSearch, KeyFind,
  KeySpec, KeySpecFlags,
};

/// Looks up a command by its normalized name.
///
/// The comparison is ASCII case-insensitive, so `get`, `GET` and `Get` resolve
/// to the same entry. A container subcommand must be queried as
/// `CONTAINER|SUBCOMMAND`; use [`command_spec_sub`] when the two parts arrive as
/// separate arguments.
#[must_use]
pub fn command_spec(name: &[u8]) -> Option<&'static CommandSpec> {
  COMMAND_SPEC_TABLE
    .binary_search_by(|spec| cmp_upper_ci(spec.name, name.iter().copied()))
    .ok()
    .map(|idx| &COMMAND_SPEC_TABLE[idx])
}

/// Looks up a container subcommand from its container and subcommand names.
///
/// `command_spec_sub(b"acl", b"help")` and `command_spec(b"ACL|HELP")` return
/// the same entry.
#[must_use]
pub fn command_spec_sub(container: &[u8], sub: &[u8]) -> Option<&'static CommandSpec> {
  COMMAND_SPEC_TABLE
    .binary_search_by(|spec| {
      cmp_upper_ci(
        spec.name,
        container
          .iter()
          .copied()
          .chain(once(b'|'))
          .chain(sub.iter().copied()),
      )
    })
    .ok()
    .map(|idx| &COMMAND_SPEC_TABLE[idx])
}

/// Compares a stored uppercase table name against a query byte iterator.
///
/// The table name is already normalized to uppercase, so only the query byte is
/// folded. Exhausting one side first orders the shorter side lower.
fn cmp_upper_ci(table_name: &[u8], query: impl Iterator<Item = u8>) -> Ordering {
  let mut query = query;
  for &stored in table_name {
    let Some(byte) = query.next() else {
      return Ordering::Greater;
    };
    let ord = stored.cmp(&byte.to_ascii_uppercase());
    if ord != Ordering::Equal {
      return ord;
    }
  }
  if query.next().is_some() {
    Ordering::Less
  } else {
    Ordering::Equal
  }
}
