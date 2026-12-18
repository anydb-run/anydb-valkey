//! CPU group key layout and membership rules shared by clients and servers.
use itoa::Buffer;

use crate::{parse_nonzero_u32, parse_nonzero_u64};

/// Hash holding the group ID to single-request CPU millisecond limit.
pub const GROUP_KEY: &str = "group";
/// Default group used when the effective intersection is empty.
pub const DEFAULT_GROUP: u32 = 1;

/// Checks that one member transition is authorized and applies it atomically.
///
/// The command order is check first, write second: an AnyDB Lua engine commits
/// subcommands separately and cannot roll back a write that already happened.
/// A standard Valkey server executes the complete script atomically.
pub const ADD_MEMBER_SCRIPT: &str = r"
local granted = redis.call('SISMEMBER', KEYS[1], ARGV[1])
if granted == 0 then return -1 end
return redis.call('SADD', KEYS[2], ARGV[1])
";

/// Organization grant set holding the groups assignable to `org`.
#[must_use]
pub fn grant_key(org: u64) -> String {
  let mut out = String::from("cpu:org:");
  out.push_str(Buffer::new().format(org));
  out
}

/// Prefix of every user group selection key of `org`.
#[must_use]
pub fn user_prefix(org: u64) -> String {
  ["cpu:user:", Buffer::new().format(org), ":"].concat()
}

/// User group selection set of one user in `org`.
#[must_use]
pub fn user_key(org: u64, user: u64) -> String {
  let mut out = user_prefix(org);
  out.push_str(Buffer::new().format(user));
  out
}

/// Parses a canonical positive group ID within the 32-bit group domain.
#[must_use]
pub fn parse_group(raw: &[u8]) -> Option<u32> {
  parse_nonzero_u32(raw)
}

/// Parses a canonical positive non-reusable database user ID.
#[must_use]
pub fn parse_user(raw: &[u8]) -> Option<u64> {
  parse_nonzero_u64(raw)
}
