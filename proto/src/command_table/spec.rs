//! Compile-time metadata describing one Valkey command.
//!
//! The command table stores plain `Copy` values only, so every entry lives in
//! read-only static memory and a lookup never allocates.

use core::ops::BitOr;

/// Bit set of the ACL categories one command belongs to.
///
/// The 22 categories mirror the `ACL_CATEGORY_*` set of Valkey 9.2.1.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(transparent)]
pub struct AclCatFlags(u32);

impl AclCatFlags {
  /// Empty category set.
  pub const EMPTY: Self = Self(0);
  /// Server administration and introspection.
  pub const ADMIN: Self = Self(1_u32 << 0);
  /// Bitmap commands.
  pub const BITMAP: Self = Self(1_u32 << 1);
  /// Commands that may block the connection.
  pub const BLOCKING: Self = Self(1_u32 << 2);
  /// Connection and handshake commands.
  pub const CONNECTION: Self = Self(1_u32 << 3);
  /// Commands that may destroy data or reconfigure the server.
  pub const DANGEROUS: Self = Self(1_u32 << 4);
  /// Constant-time commands.
  pub const FAST: Self = Self(1_u32 << 5);
  /// Geospatial commands.
  pub const GEO: Self = Self(1_u32 << 6);
  /// Hash commands.
  pub const HASH: Self = Self(1_u32 << 7);
  /// HyperLogLog commands.
  pub const HYPERLOGLOG: Self = Self(1_u32 << 8);
  /// Keyspace commands.
  pub const KEYSPACE: Self = Self(1_u32 << 9);
  /// List commands.
  pub const LIST: Self = Self(1_u32 << 10);
  /// JSON path hash commands.
  pub const PATHHASH: Self = Self(1_u32 << 11);
  /// Publish/subscribe commands.
  pub const PUBSUB: Self = Self(1_u32 << 12);
  /// Read-only data access.
  pub const READ: Self = Self(1_u32 << 13);
  /// Lua scripting and functions.
  pub const SCRIPTING: Self = Self(1_u32 << 14);
  /// Set commands.
  pub const SET: Self = Self(1_u32 << 15);
  /// Commands with a cost that grows with the dataset.
  pub const SLOW: Self = Self(1_u32 << 16);
  /// Sorted-set commands.
  pub const SORTEDSET: Self = Self(1_u32 << 17);
  /// Stream commands.
  pub const STREAM: Self = Self(1_u32 << 18);
  /// String commands.
  pub const STRING: Self = Self(1_u32 << 19);
  /// Multi/exec transactions.
  pub const TRANSACTION: Self = Self(1_u32 << 20);
  /// Mutating data access.
  pub const WRITE: Self = Self(1_u32 << 21);
  /// Every category.
  pub const ALL: Self = Self((1_u32 << 22) - 1);

  /// Every category in canonical order with its lowercase ACL name.
  pub const CATEGORY_LI: [(&'static str, Self); 22] = [
    ("admin", Self::ADMIN),
    ("bitmap", Self::BITMAP),
    ("blocking", Self::BLOCKING),
    ("connection", Self::CONNECTION),
    ("dangerous", Self::DANGEROUS),
    ("fast", Self::FAST),
    ("geo", Self::GEO),
    ("hash", Self::HASH),
    ("hyperloglog", Self::HYPERLOGLOG),
    ("keyspace", Self::KEYSPACE),
    ("list", Self::LIST),
    ("pathhash", Self::PATHHASH),
    ("pubsub", Self::PUBSUB),
    ("read", Self::READ),
    ("scripting", Self::SCRIPTING),
    ("set", Self::SET),
    ("slow", Self::SLOW),
    ("sortedset", Self::SORTEDSET),
    ("stream", Self::STREAM),
    ("string", Self::STRING),
    ("transaction", Self::TRANSACTION),
    ("write", Self::WRITE),
  ];

  /// Raw mask.
  #[inline]
  #[must_use]
  pub const fn bits(self) -> u32 {
    self.0
  }

  /// Whether no category is set.
  #[inline]
  #[must_use]
  pub const fn is_empty(self) -> bool {
    self.0 == 0
  }

  /// Whether every bit of `other` is set.
  #[inline]
  #[must_use]
  pub const fn contains(self, other: Self) -> bool {
    self.0 & other.0 == other.0
  }

  /// Union of two category sets.
  #[inline]
  #[must_use]
  pub const fn union(self, other: Self) -> Self {
    Self(self.0 | other.0)
  }

  /// Lowercase ACL name of a single category.
  ///
  /// Category constants occupy ascending consecutive bits, so the name lookup
  /// indexes [`Self::CATEGORY_LI`] instead of scanning it.
  #[must_use]
  pub const fn name(self) -> Option<&'static str> {
    if !self.0.is_power_of_two() {
      return None;
    }
    let idx = self.0.trailing_zeros() as usize;
    if idx < Self::CATEGORY_LI.len() {
      Some(Self::CATEGORY_LI[idx].0)
    } else {
      None
    }
  }

  /// Resolves one lowercase category name case-insensitively.
  #[must_use]
  pub fn from_name(raw: &[u8]) -> Option<Self> {
    Self::CATEGORY_LI
      .iter()
      .find(|(name, _)| raw.eq_ignore_ascii_case(name.as_bytes()))
      .map(|(_, flag)| *flag)
  }
}

impl BitOr for AclCatFlags {
  type Output = Self;

  #[inline]
  fn bitor(self, rhs: Self) -> Self {
    self.union(rhs)
  }
}

/// Bit set of the command flags carried by one command.
///
/// The 24 flags mirror the `CMD_*` set of Valkey 9.2.1. `CMD_MOVABLE_KEYS` is
/// not present in the upstream JSON; `tool/command_table_gen.js` synthesizes it
/// from the key specs with the `populateCommandLegacyRangeSpec` rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(transparent)]
pub struct CmdFlags(u32);

impl CmdFlags {
  /// Empty flag set.
  pub const EMPTY: Self = Self(0);
  /// The command may run while a script is busy.
  pub const CMD_ALLOW_BUSY: Self = Self(1_u32 << 0);
  /// The command works with all databases.
  pub const CMD_ALL_DBS: Self = Self(1_u32 << 1);
  /// Server administration.
  pub const CMD_ADMIN: Self = Self(1_u32 << 2);
  /// Valid inside a cluster asking redirect.
  pub const CMD_ASKING: Self = Self(1_u32 << 3);
  /// The command may block the connection.
  pub const CMD_BLOCKING: Self = Self(1_u32 << 4);
  /// Denied when the server is out of memory.
  pub const CMD_DENYOOM: Self = Self(1_u32 << 5);
  /// Constant-time command.
  pub const CMD_FAST: Self = Self(1_u32 << 6);
  /// Allowed while the dataset loads.
  pub const CMD_LOADING: Self = Self(1_u32 << 7);
  /// The command may replicate.
  pub const CMD_MAY_REPLICATE: Self = Self(1_u32 << 8);
  /// The legacy key range does not cover every key.
  pub const CMD_MOVABLE_KEYS: Self = Self(1_u32 << 9);
  /// Not allowed during an asynchronous load.
  pub const CMD_NO_ASYNC_LOADING: Self = Self(1_u32 << 10);
  /// Usable before authentication.
  pub const CMD_NO_AUTH: Self = Self(1_u32 << 11);
  /// The command does not require mandatory keys.
  pub const CMD_NO_MANDATORY_KEYS: Self = Self(1_u32 << 12);
  /// Not allowed inside `MULTI`.
  pub const CMD_NO_MULTI: Self = Self(1_u32 << 13);
  /// Not allowed inside a script.
  pub const CMD_NOSCRIPT: Self = Self(1_u32 << 14);
  /// Only available on a sentinel.
  pub const CMD_ONLY_SENTINEL: Self = Self(1_u32 << 15);
  /// Protected from unauthenticated use.
  pub const CMD_PROTECTED: Self = Self(1_u32 << 16);
  /// Publish/subscribe command.
  pub const CMD_PUBSUB: Self = Self(1_u32 << 17);
  /// Read-only command.
  pub const CMD_READONLY: Self = Self(1_u32 << 18);
  /// Available on a sentinel.
  pub const CMD_SENTINEL: Self = Self(1_u32 << 19);
  /// Skipped by `MONITOR`.
  pub const CMD_SKIP_MONITOR: Self = Self(1_u32 << 20);
  /// Allowed with stale replica data.
  pub const CMD_STALE: Self = Self(1_u32 << 21);
  /// The command may touch arbitrary keys.
  pub const CMD_TOUCHES_ARBITRARY_KEYS: Self = Self(1_u32 << 22);
  /// Mutating command.
  pub const CMD_WRITE: Self = Self(1_u32 << 23);

  /// Raw mask.
  #[inline]
  #[must_use]
  pub const fn bits(self) -> u32 {
    self.0
  }

  /// Whether no flag is set.
  #[inline]
  #[must_use]
  pub const fn is_empty(self) -> bool {
    self.0 == 0
  }

  /// Whether every bit of `other` is set.
  #[inline]
  #[must_use]
  pub const fn contains(self, other: Self) -> bool {
    self.0 & other.0 == other.0
  }

  /// Union of two flag sets.
  #[inline]
  #[must_use]
  pub const fn union(self, other: Self) -> Self {
    Self(self.0 | other.0)
  }
}

impl BitOr for CmdFlags {
  type Output = Self;

  #[inline]
  fn bitor(self, rhs: Self) -> Self {
    self.union(rhs)
  }
}

/// Bit set of the access kind one key spec declares.
///
/// The 11 flags mirror the `CMD_KEY_*` set of Valkey 9.2.1.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(transparent)]
pub struct KeySpecFlags(u32);

impl KeySpecFlags {
  /// Empty flag set.
  pub const EMPTY: Self = Self(0);
  /// The key is read.
  pub const ACCESS: Self = Self(1_u32 << 0);
  /// The key is deleted.
  pub const DELETE: Self = Self(1_u32 << 1);
  /// The key spec is incomplete.
  pub const INCOMPLETE: Self = Self(1_u32 << 2);
  /// The key is inserted.
  pub const INSERT: Self = Self(1_u32 << 3);
  /// The argument is not a key.
  pub const NOT_KEY: Self = Self(1_u32 << 4);
  /// The key is overwritten.
  pub const OW: Self = Self(1_u32 << 5);
  /// The key is removed.
  pub const RM: Self = Self(1_u32 << 6);
  /// Read-only access.
  pub const RO: Self = Self(1_u32 << 7);
  /// Read-write access.
  pub const RW: Self = Self(1_u32 << 8);
  /// The key is updated.
  pub const UPDATE: Self = Self(1_u32 << 9);
  /// The flags depend on the command arguments.
  pub const VARIABLE_FLAGS: Self = Self(1_u32 << 10);

  /// Raw mask.
  #[inline]
  #[must_use]
  pub const fn bits(self) -> u32 {
    self.0
  }

  /// Whether no flag is set.
  #[inline]
  #[must_use]
  pub const fn is_empty(self) -> bool {
    self.0 == 0
  }

  /// Whether every bit of `other` is set.
  #[inline]
  #[must_use]
  pub const fn contains(self, other: Self) -> bool {
    self.0 & other.0 == other.0
  }

  /// Union of two flag sets.
  #[inline]
  #[must_use]
  pub const fn union(self, other: Self) -> Self {
    Self(self.0 | other.0)
  }
}

impl BitOr for KeySpecFlags {
  type Output = Self;

  #[inline]
  fn bitor(self, rhs: Self) -> Self {
    self.union(rhs)
  }
}

/// Bit set describing how a command accesses pub/sub channels.
///
/// The bits carry the `CMD_CHANNEL_*` semantics of Valkey 9.2.1, and their
/// offsets correspond to `VALKEYMODULE_CMD_CHANNEL_*` (bits 0..3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(transparent)]
pub struct ChannelFlags(u32);

impl ChannelFlags {
  /// Empty flag set.
  pub const EMPTY: Self = Self(0);
  /// The channel argument is a pattern.
  pub const PATTERN: Self = Self(1_u32 << 0);
  /// The command publishes to the channel.
  pub const PUBLISH: Self = Self(1_u32 << 1);
  /// The command subscribes to the channel.
  pub const SUBSCRIBE: Self = Self(1_u32 << 2);
  /// The command unsubscribes from the channel.
  pub const UNSUBSCRIBE: Self = Self(1_u32 << 3);

  /// Raw mask.
  #[inline]
  #[must_use]
  pub const fn bits(self) -> u32 {
    self.0
  }

  /// Whether no flag is set.
  #[inline]
  #[must_use]
  pub const fn is_empty(self) -> bool {
    self.0 == 0
  }

  /// Whether every bit of `other` is set.
  #[inline]
  #[must_use]
  pub const fn contains(self, other: Self) -> bool {
    self.0 & other.0 == other.0
  }

  /// Union of two flag sets.
  #[inline]
  #[must_use]
  pub const fn union(self, other: Self) -> Self {
    Self(self.0 | other.0)
  }
}

impl BitOr for ChannelFlags {
  type Output = Self;

  #[inline]
  fn bitor(self, rhs: Self) -> Self {
    self.union(rhs)
  }
}

/// Where a key spec starts scanning the argument list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyBeginSearch {
  /// A constant argument index.
  Index {
    /// Zero-based argument position; `0` names the command itself.
    pos: i32,
  },
  /// The first argument after a keyword.
  Keyword {
    /// Uppercase keyword that opens the key range.
    keyword: &'static [u8],
    /// Zero-based argument position the scan starts from.
    start_from: i32,
  },
  /// The position depends on the key contents or optional tokens.
  Unknown,
}

/// How a key spec selects the key arguments after the begin-search step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyFind {
  /// A fixed range relative to the begin-search result.
  Range {
    /// Index of the last key; negative values count from the end.
    last_key: i32,
    /// Arguments skipped between consecutive keys.
    step: i32,
    /// Stop after `1/limit` of the remaining arguments; `0` and `1` mean none.
    limit: i32,
  },
  /// An argument carries the key count.
  KeyNum {
    /// Index of the argument holding the key count.
    key_num_idx: i32,
    /// Index of the first key.
    first_key: i32,
    /// Arguments skipped between consecutive keys.
    step: i32,
  },
  /// The key positions depend on the command arguments.
  Unknown,
}

/// One declarative key access rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeySpec {
  /// Access kind of the selected keys.
  pub flag: KeySpecFlags,
  /// Where the key range starts.
  pub begin_search: KeyBeginSearch,
  /// How the key range is selected.
  pub key_find: KeyFind,
}

/// One declarative pub/sub channel rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChannelSpec {
  /// How the command accesses the channel.
  pub flag: ChannelFlags,
  /// Zero-based position of the first channel argument.
  pub start: u8,
  /// Number of channel arguments, or `-1` for every remaining argument.
  pub count: i16,
}

/// Arguments that select a target database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DbIdArgs {
  /// The command does not select a database.
  None,
  /// Fixed zero-based argument positions.
  Position(&'static [u8]),
  /// A keyword followed by the database index, scanned from `from`.
  Keyword {
    /// Uppercase keyword that opens the database clause.
    keyword: &'static [u8],
    /// Zero-based argument position the scan starts from.
    from: u8,
  },
}

/// Metadata of one command in the static catalogue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommandSpec {
  /// Uppercase command name; a subcommand is keyed as `CONTAINER|SUBCOMMAND`.
  pub name: &'static [u8],
  /// Exact argument count when positive, or the minimum count when negative.
  pub arity: i32,
  /// Command flags.
  pub command_flag: CmdFlags,
  /// ACL categories.
  pub acl_cat: AclCatFlags,
  /// Declarative key access rules.
  pub key_spec_li: &'static [KeySpec],
  /// Declarative pub/sub channel rules.
  pub channel_spec_li: &'static [ChannelSpec],
  /// Arguments that select a target database.
  pub db_id_arg: DbIdArgs,
  /// Upstream `command_tips` client routing hints, sorted.
  pub tip_li: &'static [&'static [u8]],
}

impl CommandSpec {
  /// Whether the command accepts `argc` arguments including its name.
  #[must_use]
  pub const fn accepts_arg_cnt(self, argc: usize) -> bool {
    if self.arity < 0 {
      argc >= self.arity.unsigned_abs() as usize
    } else {
      argc == self.arity as usize
    }
  }
}
