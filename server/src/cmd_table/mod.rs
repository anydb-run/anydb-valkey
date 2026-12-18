//! Compile-time O(1) command routing for the Valkey wire.
//!
//! [`resolve`] maps one incoming name onto its [`CmdRoute`] with two array
//! reads and one confirming compare: the generated perfect hash in [`route`]
//! is injective over every routed name, which a const assertion re-proves on
//! each build. The route carries the stable [`CmdId`] of a data command, the
//! dispatch plane of every connection, transaction, replication and pub/sub
//! command, the ACL category of the top-level spec, and the behaviour flags
//! the dispatcher used to resolve with linear name scans. Data commands also
//! keep the [`CmdFamily`]/[`CMD_TABLE`] projection in [`id`], which the family
//! executors dispatch on.
//!
//! Names are normalized to uppercase, so recognition is ASCII case-insensitive
//! and allocation free.

use core::cmp::Ordering;

use anydb_valkey_proto::{AclCatFlags, COMMAND_SPEC_TABLE};

mod id;
mod route;

pub use id::{CMD_TABLE, CmdFamily, CmdId};
use route::{
  NO_SLOT, ROUTE_BUCKET_CNT, ROUTE_NAME_LI, ROUTE_SEED_LI, ROUTE_SLOT_LI, ROUTE_SLOT_MASK,
  ROUTE_TEXT_LI,
};

/// Dispatch plane of one transaction-gate command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxnRoute {
  /// `MULTI`.
  Multi,
  /// `EXEC`.
  Exec,
  /// `DISCARD`.
  Discard,
  /// `WATCH key [key ...]`.
  Watch,
  /// `UNWATCH`.
  Unwatch,
}

/// Pub/sub family of one routed command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PubSubRoute {
  /// `PUBLISH channel message`.
  Publish,
  /// `SPUBLISH shard message`.
  SPublish,
  /// `SUBSCRIBE channel [channel ...]`.
  Subscribe,
  /// `PSUBSCRIBE pattern [pattern ...]`.
  PSubscribe,
  /// `SSUBSCRIBE shard [shard ...]`.
  SSubscribe,
  /// `UNSUBSCRIBE [channel ...]`.
  Unsubscribe,
  /// `PUNSUBSCRIBE [pattern ...]`.
  PUnsubscribe,
  /// `SUNSUBSCRIBE [shard ...]`.
  SUnsubscribe,
  /// `PUBSUB <subcommand>`.
  Introspect,
}

/// Dispatch plane of one routed wire command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteKind {
  /// Data command resolved to its family executor through [`CmdId`].
  Data(CmdId),
  /// Transaction gate command.
  Txn(TxnRoute),
  /// `QUIT`.
  Quit,
  /// `RESET`.
  Reset,
  /// `ECHO message`.
  Echo,
  /// `SLOWLOG <subcommand>`.
  Slowlog,
  /// `MONITOR`.
  Monitor,
  /// `REPLCONF`/`PSYNC`/`SYNC`/`WAIT`/`WAITAOF`.
  ReplOut,
  /// `REPLICAOF`/`SLAVEOF`.
  ReplCtl,
  /// `ROLE`.
  Role,
  /// `READONLY`.
  ReadOnly,
  /// `READWRITE`.
  ReadWrite,
  /// `CLUSTER <subcommand>`.
  Cluster,
  /// Pub/sub command.
  PubSub(PubSubRoute),
  /// Core connection or introspection command resolved by `parse_core`.
  Core,
}

/// Behaviour bits the dispatcher reads per invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RouteFlag(u8);

impl RouteFlag {
  /// No behaviour bit set.
  pub const EMPTY: Self = Self(0);
  /// Login command exempt from the unified invocation check.
  pub const LOG_IN: Self = Self(1 << 0);
  /// Command that may not join a `MULTI` queue.
  pub const NO_MULTI: Self = Self(1 << 1);
  /// Command a subscribed RESP2 session may still run.
  pub const SUB_OK: Self = Self(1 << 2);
  /// Container whose first argument is a subcommand.
  pub const CONTAINER: Self = Self(1 << 3);
  /// Command that neither reads nor writes the selected logical database.
  pub const DB_FREE: Self = Self(1 << 4);

  /// Requires a listener-level check for a directory-bound login.
  pub(crate) const MANAGEMENT: Self = Self(1 << 5);

  /// Whether every bit of `other` is set.
  #[inline]
  pub const fn contains(self, other: Self) -> bool {
    self.0 & other.0 == other.0
  }

  /// Union of two flag sets.
  #[inline]
  pub const fn union(self, other: Self) -> Self {
    Self(self.0 | other.0)
  }
}

/// Static routing facts of one wire command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CmdRoute {
  /// Dispatch plane of the command.
  pub kind: RouteKind,
  /// ACL category of the top-level spec; empty for an unrouted spec.
  pub cat: AclCatFlags,
  /// Dispatcher behaviour bits.
  pub flag: RouteFlag,
}

/// Routed command count shared by the generated tables.
const ROUTE_CNT: usize = ROUTE_NAME_LI.len();

/// Static route of every routed wire command, indexed with the probe slot.
#[rustfmt::skip]
const ROUTE_LI: [CmdRoute; ROUTE_CNT] = build_route_li();

/// Builds the route list from the generated names at compile time.
const fn build_route_li() -> [CmdRoute; ROUTE_CNT] {
  let mut li = [CmdRoute {
    kind: RouteKind::Data(CmdId::Append),
    cat: AclCatFlags::EMPTY,
    flag: RouteFlag::EMPTY,
  }; ROUTE_CNT];
  let mut idx = 0;
  while idx < ROUTE_CNT {
    let name = ROUTE_NAME_LI[idx];
    li[idx] = CmdRoute {
      kind: route_kind(name),
      cat: spec_cat(name),
      flag: route_flag(name),
    };
    idx += 1;
  }
  li
}

/// Resolves the dispatch plane of one routed name.
const fn route_kind(name: &[u8]) -> RouteKind {
  let data = CmdId::const_lookup(name);
  if let Some(id) = data {
    return RouteKind::Data(id);
  }
  if name_eq(name, b"QUIT") {
    RouteKind::Quit
  } else if name_eq(name, b"RESET") {
    RouteKind::Reset
  } else if name_eq(name, b"ECHO") {
    RouteKind::Echo
  } else if name_eq(name, b"SLOWLOG") {
    RouteKind::Slowlog
  } else if name_eq(name, b"MONITOR") {
    RouteKind::Monitor
  } else if name_eq(name, b"ROLE") {
    RouteKind::Role
  } else if name_eq(name, b"READONLY") {
    RouteKind::ReadOnly
  } else if name_eq(name, b"READWRITE") {
    RouteKind::ReadWrite
  } else if name_eq(name, b"MULTI") {
    RouteKind::Txn(TxnRoute::Multi)
  } else if name_eq(name, b"EXEC") {
    RouteKind::Txn(TxnRoute::Exec)
  } else if name_eq(name, b"DISCARD") {
    RouteKind::Txn(TxnRoute::Discard)
  } else if name_eq(name, b"WATCH") {
    RouteKind::Txn(TxnRoute::Watch)
  } else if name_eq(name, b"UNWATCH") {
    RouteKind::Txn(TxnRoute::Unwatch)
  } else if name_eq(name, b"REPLCONF")
    || name_eq(name, b"PSYNC")
    || name_eq(name, b"SYNC")
    || name_eq(name, b"WAIT")
    || name_eq(name, b"WAITAOF")
  {
    RouteKind::ReplOut
  } else if name_eq(name, b"REPLICAOF") || name_eq(name, b"SLAVEOF") {
    RouteKind::ReplCtl
  } else if name_eq(name, b"PUBLISH") {
    RouteKind::PubSub(PubSubRoute::Publish)
  } else if name_eq(name, b"SPUBLISH") {
    RouteKind::PubSub(PubSubRoute::SPublish)
  } else if name_eq(name, b"SUBSCRIBE") {
    RouteKind::PubSub(PubSubRoute::Subscribe)
  } else if name_eq(name, b"PSUBSCRIBE") {
    RouteKind::PubSub(PubSubRoute::PSubscribe)
  } else if name_eq(name, b"SSUBSCRIBE") {
    RouteKind::PubSub(PubSubRoute::SSubscribe)
  } else if name_eq(name, b"UNSUBSCRIBE") {
    RouteKind::PubSub(PubSubRoute::Unsubscribe)
  } else if name_eq(name, b"PUNSUBSCRIBE") {
    RouteKind::PubSub(PubSubRoute::PUnsubscribe)
  } else if name_eq(name, b"SUNSUBSCRIBE") {
    RouteKind::PubSub(PubSubRoute::SUnsubscribe)
  } else if name_eq(name, b"PUBSUB") {
    RouteKind::PubSub(PubSubRoute::Introspect)
  } else if name_eq(name, b"CLUSTER") {
    RouteKind::Cluster
  } else {
    // The generated table only holds the names above plus the data table, so
    // the remaining routed names are the core parse set.
    RouteKind::Core
  }
}

/// Resolves the dispatcher behaviour bits of one routed name.
const fn route_flag(name: &[u8]) -> RouteFlag {
  let mut flag = RouteFlag::EMPTY;
  if spec_has_sub(name) {
    flag = flag.union(RouteFlag::CONTAINER);
  }
  if name_eq(name, b"AUTH") || name_eq(name, b"HELLO") {
    flag = flag.union(RouteFlag::LOG_IN);
  }
  if name_eq(name, b"AUTH")
    || name_eq(name, b"HELLO")
    || name_eq(name, b"SUBSCRIBE")
    || name_eq(name, b"UNSUBSCRIBE")
    || name_eq(name, b"PSUBSCRIBE")
    || name_eq(name, b"PUNSUBSCRIBE")
    || name_eq(name, b"SSUBSCRIBE")
    || name_eq(name, b"SUNSUBSCRIBE")
  {
    flag = flag.union(RouteFlag::NO_MULTI);
  }
  if name_eq(name, b"SUBSCRIBE")
    || name_eq(name, b"UNSUBSCRIBE")
    || name_eq(name, b"PSUBSCRIBE")
    || name_eq(name, b"PUNSUBSCRIBE")
    || name_eq(name, b"SSUBSCRIBE")
    || name_eq(name, b"SUNSUBSCRIBE")
    || name_eq(name, b"PING")
    || name_eq(name, b"QUIT")
    || name_eq(name, b"RESET")
  {
    flag = flag.union(RouteFlag::SUB_OK);
  }
  if name_eq(name, b"CONFIG")
    || name_eq(name, b"INFO")
    || name_eq(name, b"SHUTDOWN")
    || name_eq(name, b"ACL")
    || name_eq(name, b"CLIENT")
    || matches!(
      route_kind(name),
      RouteKind::Monitor | RouteKind::ReplOut | RouteKind::ReplCtl | RouteKind::Role
    )
  {
    flag = flag.union(RouteFlag::MANAGEMENT);
  }
  if name_eq(name, b"CONFIG") || name_eq(name, b"TIME") || name_eq(name, b"SWAPDB") {
    flag = flag.union(RouteFlag::DB_FREE);
  }
  flag
}

/// Byte budget of one synthetic `NAME|` probe key.
const ROUTE_KEY_MAX_BYTE: usize = 64;

/// Byte equality that stays usable inside a const context.
const fn name_eq(left: &[u8], right: &[u8]) -> bool {
  if left.len() != right.len() {
    return false;
  }
  let mut idx = 0;
  while idx < left.len() {
    if left[idx] != right[idx] {
      return false;
    }
    idx += 1;
  }
  true
}

/// Three-way ordering of a stored uppercase name against one incoming name.
///
/// The stored side is already uppercase, so only the query byte folds.
const fn cmp_upper_ci(stored: &[u8], query: &[u8]) -> Ordering {
  use core::cmp::Ordering;
  let mut idx = 0;
  while idx < query.len() {
    if idx >= stored.len() {
      return Ordering::Less;
    }
    let probe = query[idx].to_ascii_uppercase();
    if stored[idx] < probe {
      return Ordering::Less;
    }
    if stored[idx] > probe {
      return Ordering::Greater;
    }
    idx += 1;
  }
  if stored.len() < query.len() {
    Ordering::Less
  } else if stored.len() > query.len() {
    Ordering::Greater
  } else {
    Ordering::Equal
  }
}

/// Spec of one routed name from the static catalogue.
const fn spec_of(name: &[u8]) -> Option<&'static anydb_valkey_proto::CommandSpec> {
  let mut lo = 0_usize;
  let mut hi = COMMAND_SPEC_TABLE.len();
  while lo < hi {
    let mid = (lo + hi) / 2;
    let ord = cmp_upper_ci(COMMAND_SPEC_TABLE[mid].name, name);
    match ord {
      Ordering::Equal => return Some(&COMMAND_SPEC_TABLE[mid]),
      Ordering::Less => lo = mid + 1,
      Ordering::Greater => hi = mid,
    }
  }
  None
}

/// ACL category of one routed top-level name.
const fn spec_cat(name: &[u8]) -> AclCatFlags {
  match spec_of(name) {
    Some(spec) => spec.acl_cat,
    None => AclCatFlags::EMPTY,
  }
}

/// Whether the catalogue keys any `NAME|SUB` row under one routed name.
///
/// The probe searches for the synthetic `NAME|` key, which the sorted table
/// places at the first subcommand row, so the scan stays logarithmic.
const fn spec_has_sub(name: &[u8]) -> bool {
  let mut probe = [0_u8; ROUTE_KEY_MAX_BYTE];
  if name.len() + 1 >= probe.len() {
    return false;
  }
  let mut idx = 0;
  while idx < name.len() {
    probe[idx] = name[idx].to_ascii_uppercase();
    idx += 1;
  }
  probe[name.len()] = b'|';
  // The buffer is fixed width, so the compare reads only `probe_len` bytes.
  let probe_len = name.len() + 1;
  let mut lo = 0_usize;
  let mut hi = COMMAND_SPEC_TABLE.len();
  while lo < hi {
    let mid = (lo + hi) / 2;
    match cmp_probe(COMMAND_SPEC_TABLE[mid].name, &probe, probe_len) {
      Ordering::Less => lo = mid + 1,
      _ => hi = mid,
    }
  }
  let spec_name = if lo < COMMAND_SPEC_TABLE.len() {
    COMMAND_SPEC_TABLE[lo].name
  } else {
    &[] as &[u8]
  };
  // The separator sits at `name.len()`, the last probe byte.
  if spec_name.len() <= probe_len || spec_name[probe_len - 1] != b'|' {
    return false;
  }
  let mut idx = 0;
  while idx < probe_len {
    if spec_name[idx].to_ascii_uppercase() != probe[idx] {
      return false;
    }
    idx += 1;
  }
  true
}

/// Three-way order of a stored name against the first `probe_len` bytes of one
/// uppercase probe buffer.
const fn cmp_probe(stored: &[u8], probe: &[u8; ROUTE_KEY_MAX_BYTE], probe_len: usize) -> Ordering {
  let mut idx = 0;
  while idx < probe_len {
    if idx >= stored.len() {
      return Ordering::Less;
    }
    if stored[idx] < probe[idx] {
      return Ordering::Less;
    }
    if stored[idx] > probe[idx] {
      return Ordering::Greater;
    }
    idx += 1;
  }
  if stored.len() < probe_len {
    Ordering::Less
  } else if stored.len() > probe_len {
    Ordering::Greater
  } else {
    Ordering::Equal
  }
}

/// Probe slot of every routed name, computed once at build time.
const ROUTE_SLOT_OF: [usize; ROUTE_CNT] = build_slot_li();

/// Builds the per-name probe-slot list.
const fn build_slot_li() -> [usize; ROUTE_CNT] {
  let mut li = [0_usize; ROUTE_CNT];
  let mut idx = 0;
  while idx < ROUTE_CNT {
    li[idx] = route_slot(ROUTE_NAME_LI[idx]);
    idx += 1;
  }
  li
}

/// Probe slot of one name in the perfect-hash table.
#[inline]
const fn route_slot(name: &[u8]) -> usize {
  let mut bucket = 0x811C_9DC5_u32;
  let mut base = 0x9E37_79B9_u32;
  let mut idx = 0;
  while idx < name.len() {
    let byte = name[idx].to_ascii_uppercase();
    bucket ^= byte as u32;
    bucket = bucket.wrapping_mul(0x0100_0193);
    base ^= byte as u32;
    base = base.wrapping_mul(0x0100_0193);
    idx += 1;
  }
  let bucket_idx = bucket as usize % ROUTE_BUCKET_CNT;
  (base as usize + ROUTE_SEED_LI[bucket_idx] as usize) & ROUTE_SLOT_MASK
}

/// The generated displacement table sends every routed name to its own slot.
const _: () = assert!(route_injective());

/// Proves that no two routed names share one probe slot.
const fn route_injective() -> bool {
  let mut left = 0;
  while left < ROUTE_CNT {
    let mut right = 0;
    while right < left {
      if ROUTE_SLOT_OF[left] == ROUTE_SLOT_OF[right] {
        return false;
      }
      right += 1;
    }
    left += 1;
  }
  true
}

/// The generated slot table points every routed name back at its entry.
const _: () = assert!(route_table_consistent());

/// Proves [`ROUTE_SLOT_LI`] maps each probe slot back to its own entry.
const fn route_table_consistent() -> bool {
  let mut idx = 0;
  while idx < ROUTE_CNT {
    if ROUTE_SLOT_LI[ROUTE_SLOT_OF[idx]] != idx as i16 {
      return false;
    }
    idx += 1;
  }
  true
}

/// Resolves one incoming command name onto its static route.
///
/// An unknown name returns `None`; the caller reports the protocol error
/// exactly as the former linear dispatcher did.
#[inline]
pub fn resolve(name: &[u8]) -> Option<CmdRoute> {
  let slot = route_slot(name);
  let idx = ROUTE_SLOT_LI[slot];
  if idx == NO_SLOT {
    return None;
  }
  let idx = idx as usize;
  name
    .eq_ignore_ascii_case(ROUTE_NAME_LI[idx])
    .then(|| ROUTE_LI[idx])
}

/// Resolves one incoming command name to its stable data-command identifier.
///
/// Only data commands route here; a connection, transaction, replication or
/// pub/sub command resolves through [`resolve`] instead.
#[inline]
pub fn lookup(name: &[u8]) -> Option<CmdId> {
  match resolve(name) {
    Some(CmdRoute {
      kind: RouteKind::Data(id),
      ..
    }) => Some(id),
    _ => None,
  }
}

/// Lowercase display text of one routed name, as `CLIENT INFO` shows it.
#[inline]
pub fn route_text(name: &[u8]) -> Option<&'static str> {
  let slot = route_slot(name);
  let idx = ROUTE_SLOT_LI[slot];
  if idx == NO_SLOT {
    return None;
  }
  let idx = idx as usize;
  name
    .eq_ignore_ascii_case(ROUTE_NAME_LI[idx])
    .then(|| ROUTE_TEXT_LI[idx])
}

#[cfg(test)]
pub(crate) const fn routed_name_li() -> &'static [&'static [u8]] {
  ROUTE_NAME_LI
}

#[cfg(test)]
mod tests {
  use super::{CMD_TABLE, PubSubRoute, ROUTE_NAME_LI, RouteKind, TxnRoute, lookup, resolve};

  const PLATFORM_LI: &[(&[u8], RouteKind)] = &[
    (b"QUIT", RouteKind::Quit),
    (b"RESET", RouteKind::Reset),
    (b"ECHO", RouteKind::Echo),
    (b"SLOWLOG", RouteKind::Slowlog),
    (b"MONITOR", RouteKind::Monitor),
    (b"ROLE", RouteKind::Role),
    (b"READONLY", RouteKind::ReadOnly),
    (b"READWRITE", RouteKind::ReadWrite),
    (b"CLUSTER", RouteKind::Cluster),
    (b"MULTI", RouteKind::Txn(TxnRoute::Multi)),
    (b"EXEC", RouteKind::Txn(TxnRoute::Exec)),
    (b"DISCARD", RouteKind::Txn(TxnRoute::Discard)),
    (b"WATCH", RouteKind::Txn(TxnRoute::Watch)),
    (b"UNWATCH", RouteKind::Txn(TxnRoute::Unwatch)),
    (b"REPLCONF", RouteKind::ReplOut),
    (b"PSYNC", RouteKind::ReplOut),
    (b"SYNC", RouteKind::ReplOut),
    (b"WAIT", RouteKind::ReplOut),
    (b"WAITAOF", RouteKind::ReplOut),
    (b"REPLICAOF", RouteKind::ReplCtl),
    (b"SLAVEOF", RouteKind::ReplCtl),
    (b"PUBLISH", RouteKind::PubSub(PubSubRoute::Publish)),
    (b"SPUBLISH", RouteKind::PubSub(PubSubRoute::SPublish)),
    (b"SUBSCRIBE", RouteKind::PubSub(PubSubRoute::Subscribe)),
    (b"PSUBSCRIBE", RouteKind::PubSub(PubSubRoute::PSubscribe)),
    (b"SSUBSCRIBE", RouteKind::PubSub(PubSubRoute::SSubscribe)),
    (b"UNSUBSCRIBE", RouteKind::PubSub(PubSubRoute::Unsubscribe)),
    (
      b"PUNSUBSCRIBE",
      RouteKind::PubSub(PubSubRoute::PUnsubscribe),
    ),
    (
      b"SUNSUBSCRIBE",
      RouteKind::PubSub(PubSubRoute::SUnsubscribe),
    ),
    (b"PUBSUB", RouteKind::PubSub(PubSubRoute::Introspect)),
    (b"AUTH", RouteKind::Core),
    (b"HELLO", RouteKind::Core),
    (b"PING", RouteKind::Core),
    (b"SELECT", RouteKind::Core),
    (b"CLIENT", RouteKind::Core),
    (b"COMMAND", RouteKind::Core),
    (b"INFO", RouteKind::Core),
    (b"ACL", RouteKind::Core),
  ];

  #[test]
  fn every_data_name_routes_to_its_own_identifier() {
    assert!(!CMD_TABLE.is_empty());
    for (name, id) in CMD_TABLE {
      let route = resolve(name).unwrap_or_else(|| panic!("{name:?} left the route table"));
      assert_eq!(route.kind, RouteKind::Data(*id), "{name:?} drifted plane");
      assert_eq!(lookup(name), Some(*id), "{name:?} drifted identifier");
    }
  }

  #[test]
  fn every_platform_name_routes_to_its_own_plane() {
    for (name, want) in PLATFORM_LI {
      let route = resolve(name).unwrap_or_else(|| panic!("{name:?} left the route table"));
      assert_eq!(&route.kind, want, "{name:?} drifted plane");
    }
  }

  #[test]
  fn data_and_platform_dispatch_is_disjoint() {
    for (name, _) in PLATFORM_LI {
      assert!(
        lookup(name).is_none(),
        "{name:?} is both a data command and a platform command"
      );
    }
  }

  #[test]
  fn route_table_equals_the_data_and_platform_union() {
    let mut want: Vec<&[u8]> = CMD_TABLE
      .iter()
      .map(|(name, _)| *name)
      .chain(PLATFORM_LI.iter().map(|(name, _)| *name))
      .collect();
    want.sort_unstable();
    let mut have: Vec<&[u8]> = ROUTE_NAME_LI.to_vec();
    have.sort_unstable();
    assert_eq!(
      have, want,
      "route table drifted from the data and platform union"
    );
  }
}
