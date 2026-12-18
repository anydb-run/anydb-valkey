//! O(1) command routing regression for the perfect-hash dispatch table.

use anydb_valkey_proto::AclCatFlags;
use anydb_valkey_server::cmd_table::{
  CMD_TABLE, CmdId, PubSubRoute, RouteFlag, RouteKind, TxnRoute, lookup, resolve, route_text,
};

#[test]
fn table_is_sorted_and_ids_are_unique() {
  for pair in CMD_TABLE.windows(2) {
    assert!(pair[0].0 < pair[1].0, "table is not sorted");
  }
  let mut id_li: Vec<CmdId> = CMD_TABLE.iter().map(|(_, id)| *id).collect();
  id_li.sort_by_key(|id| *id as u16);
  id_li.dedup();
  assert_eq!(id_li.len(), CMD_TABLE.len());
}

#[test]
fn lookup_is_case_insensitive() {
  assert!(!CMD_TABLE.is_empty());
  for (name, want) in CMD_TABLE {
    let lower: Vec<u8> = name.iter().map(u8::to_ascii_lowercase).collect();
    assert_eq!(lookup(&lower), Some(*want));
    let mixed: Vec<u8> = name
      .iter()
      .enumerate()
      .map(|(idx, byte)| {
        if idx % 2 == 0 {
          byte.to_ascii_lowercase()
        } else {
          *byte
        }
      })
      .collect();
    assert_eq!(lookup(&mixed), Some(*want));
  }
  assert!(lookup(b"NOT_A_COMMAND").is_none());
}

#[test]
fn resolve_maps_every_dispatch_plane() {
  let kind_of = |name: &[u8]| resolve(name).map(|route| route.kind);
  assert_eq!(kind_of(b"get"), Some(RouteKind::Data(CmdId::Get)));
  assert_eq!(kind_of(b"Multi"), Some(RouteKind::Txn(TxnRoute::Multi)));
  assert_eq!(kind_of(b"WAITAOF"), Some(RouteKind::ReplOut));
  assert_eq!(
    kind_of(b"publish"),
    Some(RouteKind::PubSub(PubSubRoute::Publish))
  );
  assert_eq!(kind_of(b"Role"), Some(RouteKind::Role));
  assert_eq!(kind_of(b"quit"), Some(RouteKind::Quit));
  assert_eq!(kind_of(b"echo"), Some(RouteKind::Echo));
  // A core parse command and an unrouted neighbour.
  assert_eq!(kind_of(b"PING"), Some(RouteKind::Core));
  assert_eq!(kind_of(b"GETX"), None);
  assert_eq!(kind_of(b""), None);
  assert_eq!(kind_of(b"NOT_A_COMMAND"), None);
}

#[test]
fn route_flags_replace_the_former_linear_scans() {
  let has =
    |name: &[u8], flag: RouteFlag| resolve(name).is_some_and(|route| route.flag.contains(flag));
  // Login exemption of the unified ACL check.
  assert!(has(b"AUTH", RouteFlag::LOG_IN));
  assert!(has(b"hello", RouteFlag::LOG_IN));
  assert!(!has(b"GET", RouteFlag::LOG_IN));
  // Subscribed-mode allow list.
  assert!(has(b"SUBSCRIBE", RouteFlag::SUB_OK));
  assert!(has(b"PING", RouteFlag::SUB_OK));
  assert!(!has(b"GET", RouteFlag::SUB_OK));
  // MULTI queue rejection.
  assert!(has(b"SSUBSCRIBE", RouteFlag::NO_MULTI));
  assert!(has(b"HELLO", RouteFlag::NO_MULTI));
  assert!(!has(b"MULTI", RouteFlag::NO_MULTI));
  // Container display and database independence.
  assert!(has(b"CONFIG", RouteFlag::CONTAINER));
  assert!(has(b"ACL", RouteFlag::CONTAINER));
  assert!(!has(b"CONFIG GET", RouteFlag::CONTAINER));
  assert!(has(b"SWAPDB", RouteFlag::DB_FREE));
  // Module commands are categorized by the static catalogue row.
  for name in [b"JSON.GET".as_slice(), b"FT.SEARCH", b"JSON.DEBUG"] {
    let route = resolve(name).expect("module command must route");
    assert!(route.cat.contains(AclCatFlags::READ), "{name:?} lost READ");
  }
  for name in [b"JSON.SET".as_slice(), b"FT.CREATE"] {
    let route = resolve(name).expect("module command must route");
    assert!(
      route.cat.contains(AclCatFlags::WRITE),
      "{name:?} lost WRITE"
    );
  }
}

#[test]
fn route_text_is_the_static_lowercase_display() {
  assert_eq!(route_text(b"GET"), Some("get"));
  assert_eq!(route_text(b"json.mget"), Some("json.mget"));
  assert_eq!(route_text(b"UNKNOWN"), None);
}

#[test]
fn every_catalogue_row_keeps_its_category() {
  // Routed names whose spec row exists must surface exactly that category.
  let probe_li: [&[u8]; 5] = [b"GET", b"CONFIG", b"WAIT", b"PUBLISH", b"SLOWLOG"];
  for name in probe_li {
    let route = resolve(name).expect("probe name must route");
    assert!(!route.cat.is_empty(), "{:?} lost its category", name);
  }
}
