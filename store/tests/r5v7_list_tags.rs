//! List directory and unpublished rewrite sub-key tag round trips.

use anydb_base::OrgId;
use anydb_valkey_store::{PhysDb, SubTag, parse_version_key, sub_key};

#[test]
fn list_tag_is_distinct_from_zset_index_header() {
  let org = OrgId::new(1);
  let phys = PhysDb::identity(2);
  for (tag, payload) in [
    (SubTag::ListDir, vec![0_u8; 8]),
    (SubTag::ListRewrite, b"list".to_vec()),
  ] {
    assert_eq!(SubTag::from_tag(tag.tag()), Some(tag));
    let key = sub_key(org, phys, 7, tag, &payload);
    let parsed = parse_version_key(&key).unwrap();
    assert_eq!(parsed.version, 7);
    assert_eq!(parsed.sub_tag, tag);
    assert_eq!(parsed.payload, payload);
  }
  let mut zset_payload = vec![0x4C_u8];
  zset_payload.extend_from_slice(&[0_u8; 7]);
  zset_payload.extend_from_slice(b"member");
  let zset_key = sub_key(org, phys, 9, SubTag::Index, &zset_payload);
  let parsed = parse_version_key(&zset_key).unwrap();
  assert_eq!(parsed.sub_tag, SubTag::Index);
  assert_eq!(parsed.payload, zset_payload);
}
