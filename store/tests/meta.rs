use anydb_valkey_store::{
  LIST_ENC_AUTOID, LIST_ENC_CHUNKED, LIST_ENC_INLINE, META_FLAG_BCT_ENABLED,
  META_FLAG_HAS_EXTERNAL, META_FLAG_LEN_SHARDED, META_FORMAT_VER_V1, SET_ENC_EXTERNAL, ValkeyMeta,
  ValkeyType, decode_meta, encode_meta,
};

#[test]
fn fixed_header_matches_the_big_endian_wire_layout() {
  let meta = ValkeyMeta {
    kind: ValkeyType::ZSet,
    version: 0x0102_0304_0506_0708,
    expire_at_ms: 0x1112_1314_1516_1718,
    encoding: 0x83,
    len_mode: 1,
    exact_len: -1,
    ext_header: Vec::new(),
  };
  let want = [
    &[META_FORMAT_VER_V1][..],
    &[ValkeyType::ZSet.tag()][..],
    &[0x03][..],
    &[META_FLAG_BCT_ENABLED | META_FLAG_LEN_SHARDED][..],
    &0x0102_0304_0506_0708_u64.to_be_bytes(),
    &0x1112_1314_1516_1718_u64.to_be_bytes(),
    &(-1_i64).to_be_bytes(),
    &[0, 0, 0, 0],
  ]
  .concat();
  assert_eq!(want.len(), 32);
  assert_eq!(encode_meta(&meta).expect("meta encodes"), want);
  assert_eq!(decode_meta(&want).expect("meta decodes"), meta);
}

#[test]
fn header_is_the_irreversible_v1_baseline() {
  let raw = encode_meta(&ValkeyMeta::new(ValkeyType::Hash, 3)).expect("meta encodes");
  assert_eq!(raw.len(), 32);
  assert_eq!(raw[0], META_FORMAT_VER_V1);
  assert_eq!(raw[1], ValkeyType::Hash.tag());
  assert_eq!(raw[3], 0);
}

#[test]
fn format_version_and_flags_are_fenced() {
  let raw = encode_meta(&ValkeyMeta::new(ValkeyType::Hash, 3)).expect("meta encodes");
  let mut bad_ver = raw.clone();
  bad_ver[0] = META_FORMAT_VER_V1 + 1;
  assert!(decode_meta(&bad_ver).is_err());

  let mut bad_external = raw.clone();
  bad_external[3] |= META_FLAG_HAS_EXTERNAL;
  assert!(decode_meta(&bad_external).is_err());

  let mut external = ValkeyMeta::new(ValkeyType::Set, 3);
  external.encoding = SET_ENC_EXTERNAL;
  let raw = encode_meta(&external).expect("meta encodes");
  assert_ne!(raw[3] & META_FLAG_HAS_EXTERNAL, 0);
  let mut stripped = raw;
  stripped[3] &= !META_FLAG_HAS_EXTERNAL;
  assert!(decode_meta(&stripped).is_err());
}

#[test]
fn external_row_ownership_is_one_shared_truth() {
  // Lists own rows only when they left the inline metadata row.
  let mut list = ValkeyMeta::new(ValkeyType::List, 7);
  list.encoding = LIST_ENC_INLINE;
  assert!(!list.owns_external_rows());
  list.encoding = LIST_ENC_CHUNKED;
  assert!(list.owns_external_rows());
  list.encoding = LIST_ENC_AUTOID;
  assert!(list.owns_external_rows());

  // Streams always keep state in external rows.
  assert!(ValkeyMeta::new(ValkeyType::Stream, 7).owns_external_rows());

  // Strings own chunk rows only once they exceed the inline budget.
  let mut string = ValkeyMeta::new(ValkeyType::String, 7);
  assert!(!string.owns_external_rows());
  string.encoding = 1;
  assert!(string.owns_external_rows());

  // Inline hash, set and sorted-set rows stay in the metadata row.
  for kind in [ValkeyType::Hash, ValkeyType::Set, ValkeyType::ZSet] {
    assert!(!ValkeyMeta::new(kind, 7).owns_external_rows());
  }
}
