use anydb_base::OrgId;
use anydb_valkey_store::{
  COUNTER_SHARD_CNT, PhysDb, SubTag, index_end, set_data_end, set_data_key, set_data_start,
  set_index_end, set_index_key, set_index_member_end, set_index_start, set_slot_len_key,
  version_key_byte, zset_index_end,
};

fn org() -> OrgId {
  OrgId::new(5)
}

fn db() -> PhysDb {
  PhysDb::identity(7)
}

fn version() -> u64 {
  0x0102_0304_0506_0708
}

#[test]
fn set_membership_key_places_version_and_member() {
  let key = set_data_key(org(), db(), version(), b"member");
  assert_eq!(key[0], b'v');
  assert_eq!(&key[1..9], &5_u64.to_be_bytes());
  assert_eq!(&key[9..17], &0_u64.to_be_bytes());
  assert_eq!(key[17], 0);
  assert_eq!(&key[18..26], &7_u64.to_be_bytes());
  assert_eq!(key[26], b'V');
  assert_eq!(&key[27..35], &version_key_byte(version()).to_be_bytes());
  assert_eq!(key[35], SubTag::Data.tag());
  assert_eq!(&key[36..], b"member");
}

#[test]
fn set_index_key_carries_slot_and_dense_position() {
  let slot = 17_u8;
  let pos = 0x1112_1314_1516_1718_u64;
  let key = set_index_key(org(), db(), version(), slot, pos);
  assert_eq!(key[35], SubTag::Index.tag());
  assert_eq!(key[36], slot);
  assert_eq!(&key[37..45], &pos.to_be_bytes());
  assert_eq!(key.len(), 36 + 9);
}

#[test]
fn set_index_key_orders_by_slot_then_position() {
  let s0_p0 = set_index_key(org(), db(), version(), 0, 0);
  let s0_p1 = set_index_key(org(), db(), version(), 0, 1);
  let s1_p0 = set_index_key(org(), db(), version(), 1, 0);
  let s63_last = set_index_key(org(), db(), version(), COUNTER_SHARD_CNT - 1, u64::MAX);
  let member_end = set_index_member_end(org(), db(), version());
  let len_0 = set_slot_len_key(org(), db(), version(), 0);
  let len_63 = set_slot_len_key(org(), db(), version(), COUNTER_SHARD_CNT - 1);

  assert!(s0_p0 < s0_p1);
  assert!(s0_p1 < s1_p0);
  assert!(s1_p0 < s63_last);
  assert!(s63_last < member_end);
  assert!(member_end < len_0);
  assert!(len_0 < len_63);
}

#[test]
fn set_ranges_bracket_the_rows() {
  let data_start = set_data_start(org(), db(), version());
  let data_end = set_data_end(org(), db(), version());
  let index_start = set_index_start(org(), db(), version());
  let member_end = set_index_member_end(org(), db(), version());
  let len_63 = set_slot_len_key(org(), db(), version(), COUNTER_SHARD_CNT - 1);
  let index_end_set = set_index_end(org(), db(), version());
  let index_end_shared = index_end(org(), db(), version());
  let index_end_zset = zset_index_end(org(), db(), version());

  assert!(data_start < data_end);
  assert!(data_end < index_start);
  assert!(index_start < member_end);
  assert!(member_end < len_63);
  assert!(len_63 < index_end_set);
  assert_eq!(index_end_set, index_end_shared);
  assert_eq!(index_end_zset, index_end_shared);
  assert_eq!(*index_end_set.last().unwrap_or(&0), b'J');
}
