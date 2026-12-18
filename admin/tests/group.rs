use anydb_admin_proto::{
  group::{grant_key, parse_group, parse_user, user_key},
  parse_nonzero_u32, parse_nonzero_u64, parse_u64,
};

#[test]
fn keys_and_ids_use_canonical_decimal_forms() {
  assert_eq!(grant_key(42), "cpu:org:42");
  assert_eq!(user_key(42, 7), "cpu:user:42:7");
  assert_eq!(parse_u64(b"0"), Some(0));
  assert_eq!(parse_u64(b"18446744073709551615"), Some(u64::MAX));
  for raw in [
    b"".as_slice(),
    b"00",
    b"01",
    b"+1",
    b"-1",
    b"1x",
    b"18446744073709551616",
    b"000000000000000000000",
  ] {
    assert_eq!(parse_u64(raw), None, "{raw:?}");
    assert_eq!(parse_nonzero_u64(raw), None, "{raw:?}");
    assert_eq!(parse_nonzero_u32(raw), None, "{raw:?}");
  }
  assert_eq!(parse_nonzero_u64(b"0"), None);
  assert_eq!(parse_nonzero_u32(b"0"), None);
  assert_eq!(parse_group(b"1"), Some(1));
  assert_eq!(parse_group(b"4294967295"), Some(u32::MAX));
  for raw in [
    b"".as_slice(),
    b"0",
    b"01",
    b"4294967296",
    b"-1",
    b"1x",
    b"000000000000000000000",
  ] {
    assert_eq!(parse_group(raw), None, "{raw:?}");
  }
  assert_eq!(parse_user(b"18446744073709551615"), Some(u64::MAX));
  for raw in [b"".as_slice(), b"0", b"007", b"18446744073709551616", b"x"] {
    assert_eq!(parse_user(raw), None, "{raw:?}");
  }
}
