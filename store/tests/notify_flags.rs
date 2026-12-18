//! Parse and format validation of the `notify-keyspace-events` flag string.

use anydb_valkey_store::NotifyFlags;

#[test]
fn flags_parse_and_format_canonically() {
  assert_eq!(NotifyFlags::parse(""), Some(NotifyFlags::default()));
  assert_eq!(
    NotifyFlags::parse("KEA").map(|flags| flags.to_string()),
    Some(String::from("AKE"))
  );
  assert_eq!(
    NotifyFlags::parse("gxE").map(|flags| flags.to_string()),
    Some(String::from("gxE"))
  );
  assert_eq!(
    NotifyFlags::parse("K$lshzxeEtmdn")
      .map(|flags| flags.to_string())
      .as_deref(),
    Some("$lshzxetdnKEm")
  );
  let all = NotifyFlags::parse("A").expect("A flags");
  assert!(!all.has(NotifyFlags::KEY_MISS));
  assert!(!all.has(NotifyFlags::NEW));
  assert!(all.has(NotifyFlags::GENERIC));
  assert!(all.has(NotifyFlags::STRING));
  assert!(all.has(NotifyFlags::LIST));
  assert!(all.has(NotifyFlags::SET));
  assert!(all.has(NotifyFlags::HASH));
  assert!(all.has(NotifyFlags::ZSET));
  assert!(all.has(NotifyFlags::EXPIRED));
  assert!(all.has(NotifyFlags::EVICTED));
  assert!(all.has(NotifyFlags::STREAM));
  assert!(all.has(NotifyFlags::MODULE));
}

#[test]
fn unknown_or_wrong_case_flags_are_rejected() {
  assert!(NotifyFlags::parse("Q").is_none());
  assert!(NotifyFlags::parse("k").is_none());
  assert!(NotifyFlags::parse("eE!").is_none());
}
