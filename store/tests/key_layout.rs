use anydb_base::{KeyspaceId, OrgId, unbiject64};
use anydb_valkey_store::{
  CONTAINER_INLINE_MAX_BYTES, PhysDb, STRING_CHUNK_BYTES, SubTag, ValkeyKeyspace, ValkeyMeta,
  ValkeyType, db_prefix, decode_meta, encode_meta, key_hash8, meta_key, parse_meta_key,
  parse_user_key_scope, parse_version_key, sub_key, version_end, version_key_byte, version_start,
};

/// Physical identity database used by the layout assertions.
fn db() -> PhysDb {
  PhysDb::identity(9)
}

#[test]
fn meta_key_embeds_hash_and_original_bytes() {
  let org_id = OrgId::new(7);
  let phys = db().with_gen(42);
  let key = meta_key(org_id, phys, b"user:1");
  assert_eq!(key[0], b'v');
  assert_eq!(&key[1..9], &7_u64.to_be_bytes());
  assert_eq!(&key[9..17], &42_u64.to_be_bytes());
  // The one-byte space marker keeps identity and rotation namespaces disjoint.
  assert_eq!(key[17], 0);
  assert_eq!(&key[18..26], &9_u64.to_be_bytes());
  assert_eq!(key[26], b'M');
  assert_eq!(&key[27..35], &key_hash8(b"user:1"));
  assert_eq!(&key[35..], b"user:1");
}

#[test]
fn sub_key_places_version_before_tag() {
  let key = sub_key(
    OrgId::new(1),
    PhysDb::identity(2).with_gen(99),
    0x0102_0304_0506_0708,
    SubTag::Data,
    b"payload",
  );
  assert_eq!(key[0], b'v');
  assert_eq!(&key[1..9], &1_u64.to_be_bytes());
  assert_eq!(&key[9..17], &99_u64.to_be_bytes());
  assert_eq!(key[17], 0);
  assert_eq!(&key[18..26], &2_u64.to_be_bytes());
  assert_eq!(key[26], b'V');
  assert_eq!(
    &key[27..35],
    &version_key_byte(0x0102_0304_0506_0708).to_be_bytes()
  );
  assert_eq!(key[35], b'D');
  assert_eq!(&key[36..], b"payload");
}

#[test]
fn version_rows_round_trip_through_the_bijection() {
  let org_id = OrgId::new(1);
  let version = 0x0102_0304_0506_0708;
  let key = sub_key(org_id, db(), version, SubTag::Data, b"payload");
  let parsed = parse_version_key(&key).expect("version key decodes");
  assert_eq!(parsed.version, version);
  assert_eq!(parsed.sub_tag, SubTag::Data);
  assert_eq!(parsed.payload, b"payload");
}

#[test]
fn one_version_interval_is_bracketed_and_disjoint() {
  let org_id = OrgId::new(1);
  for version in [0_u64, 1, 42, u64::MAX / 3, u64::MAX - 1] {
    let start = version_start(org_id, db(), version);
    let end = version_end(org_id, db(), version);
    assert!(start < end, "empty interval for {version}");
    let row = sub_key(org_id, db(), version, SubTag::Index, b"row");
    assert!(start <= row && row < end, "row outside interval {version}");
    let other = sub_key(org_id, db(), version.wrapping_add(1), SubTag::Data, b"row");
    assert!(
      other < start || other >= end,
      "adjacent version leaked into {version}"
    );
  }
}

#[test]
fn version_end_uses_the_end_tag_at_the_maximum_key_byte() {
  let org_id = OrgId::new(1);
  let version = unbiject64(u64::MAX);
  let mut want = db_prefix(org_id, db());
  want.push(b'W');
  assert_eq!(version_end(org_id, db(), version), want);
}

#[test]
fn search_sub_tags_decode_and_container_inline_is_split() {
  assert_eq!(SubTag::from_tag(b'P'), Some(SubTag::SearchMeta));
  assert_eq!(SubTag::from_tag(b'H'), Some(SubTag::SearchIndex));
  const {
    assert!(CONTAINER_INLINE_MAX_BYTES >= 4_096 && CONTAINER_INLINE_MAX_BYTES <= 8_192);
    assert!(CONTAINER_INLINE_MAX_BYTES < STRING_CHUNK_BYTES);
  }
}

#[test]
fn rotation_space_stays_disjoint_from_identity_identifiers() {
  let org_id = OrgId::new(7);
  let identity = meta_key(org_id, PhysDb::identity(9), b"k");
  // A rotation allocated the TSO 9 must still occupy another prefix.
  let rotation = meta_key(org_id, PhysDb::rotation(9), b"k");
  assert_ne!(identity, rotation);
  assert_eq!(identity[17], 0);
  assert_eq!(rotation[17], 1);
  assert_eq!(&identity[18..26], &rotation[18..26]);
}

#[test]
fn meta_round_trips_all_fields() {
  let meta = ValkeyMeta {
    kind: ValkeyType::ZSet,
    version: 42,
    expire_at_ms: 1_700_000_000_000,
    encoding: 3,
    len_mode: 1,
    exact_len: -1,
    ext_header: b"bct".to_vec(),
  };
  let raw = encode_meta(&meta).unwrap();
  assert_eq!(decode_meta(&raw).unwrap(), meta);
}

#[test]
fn corrupt_meta_is_rejected() {
  assert!(decode_meta(b"short").is_err());
}

#[test]
fn keyspace_packs_and_strips_prefix() {
  let id = KeyspaceId::new(11).unwrap();
  let keyspace = ValkeyKeyspace::new(id, "valkey");
  let logical = sub_key(OrgId::new(3), PhysDb::identity(4), 5, SubTag::Index, b"m");
  let physical = keyspace.pack(&logical);
  assert!(physical.starts_with(keyspace.codec().prefix()));
  assert_eq!(keyspace.strip(&physical).unwrap(), logical.as_slice());
  assert!(!keyspace.end_key().is_empty());
}

#[test]
fn physical_key_parsers_decode_head_and_payload() {
  let org_id = OrgId::new(7);
  let phys = db();
  let meta = meta_key(org_id, phys, b"user:1");
  let view = parse_meta_key(&meta).expect("meta key");
  assert_eq!(view.org_id, org_id);
  assert_eq!(view.phys_db, phys);
  assert_eq!(view.hash, key_hash8(b"user:1"));
  assert_eq!(view.key, b"user:1");
  assert!(parse_version_key(&meta).is_none());
  assert_eq!(parse_user_key_scope(&meta), Some((org_id, phys)));

  let sub = sub_key(org_id, phys, 0x0102_0304_0506_0708, SubTag::Index, b"m");
  let view = parse_version_key(&sub).expect("version key");
  assert_eq!(view.org_id, org_id);
  assert_eq!(view.phys_db, phys);
  assert_eq!(view.version, 0x0102_0304_0506_0708);
  assert_eq!(view.sub_tag, SubTag::Index);
  assert_eq!(view.payload, b"m");
  assert!(parse_meta_key(&sub).is_none());
  assert_eq!(parse_user_key_scope(&sub), Some((org_id, phys)));
}
