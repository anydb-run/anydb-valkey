use anydb_valkey_store::{
  BITMAP_MAX_BITS, BitFieldOffset, BitFieldOp, BitFieldType, BitOverflow, Error,
  STRING_CHUNK_BYTES, SetCfg,
};

use super::fixture::{Fixture, block_on, fixture, meta_of, store};

fn signed(width: u8) -> BitFieldType {
  BitFieldType::new(true, width).unwrap()
}

fn unsigned(width: u8) -> BitFieldType {
  BitFieldType::new(false, width).unwrap()
}

fn get(kind: BitFieldType, offset: BitFieldOffset) -> BitFieldOp {
  BitFieldOp::Get { kind, offset }
}

fn set(
  kind: BitFieldType,
  offset: BitFieldOffset,
  value: i64,
  overflow: BitOverflow,
) -> BitFieldOp {
  BitFieldOp::Set {
    kind,
    offset,
    value,
    overflow,
  }
}

fn incr(
  kind: BitFieldType,
  offset: BitFieldOffset,
  increment: i64,
  overflow: BitOverflow,
) -> BitFieldOp {
  BitFieldOp::IncrBy {
    kind,
    offset,
    increment,
    overflow,
  }
}

#[test]
fn get_set_and_increment_are_sequential() {
  let store = store();
  let op_li = [
    set(unsigned(8), BitFieldOffset::Index(0), 1, BitOverflow::Wrap),
    get(unsigned(8), BitFieldOffset::Index(0)),
    incr(unsigned(8), BitFieldOffset::Index(0), 2, BitOverflow::Wrap),
    get(unsigned(8), BitFieldOffset::Index(0)),
  ];
  let out = block_on(store.bit_field(b"k", &op_li)).unwrap();
  assert_eq!(out, vec![Some(0), Some(1), Some(3), Some(3)]);
  assert!(block_on(store.get_bit(b"k", 7)).unwrap());
}

#[test]
fn missing_key_get_reads_zero_without_creating_it() {
  let Fixture {
    store,
    cluster,
    keyspace,
  } = fixture();
  let op_li = [get(signed(8), BitFieldOffset::Index(0))];
  assert_eq!(
    block_on(store.bit_field(b"k", &op_li)).unwrap(),
    vec![Some(0)]
  );
  assert!(meta_of(&cluster, &keyspace, b"k").is_none());
  assert_eq!(
    block_on(store.bit_field_ro(b"k", &op_li)).unwrap(),
    vec![Some(0)]
  );
  assert!(meta_of(&cluster, &keyspace, b"k").is_none());
}

#[test]
fn signed_fields_roundtrip_negative_values() {
  let store = store();
  let op_li = [
    set(signed(8), BitFieldOffset::Index(0), -5, BitOverflow::Wrap),
    get(signed(8), BitFieldOffset::Index(0)),
    set(
      signed(64),
      BitFieldOffset::Index(64),
      i64::MIN,
      BitOverflow::Wrap,
    ),
    get(signed(64), BitFieldOffset::Index(64)),
  ];
  let out = block_on(store.bit_field(b"k", &op_li)).unwrap();
  assert_eq!(out, vec![Some(0), Some(-5), Some(0), Some(i64::MIN)]);
}

#[test]
fn unsigned_fields_support_full_width() {
  let store = store();
  let op_li = [
    set(
      unsigned(63),
      BitFieldOffset::Index(0),
      i64::MAX,
      BitOverflow::Wrap,
    ),
    get(unsigned(63), BitFieldOffset::Index(0)),
  ];
  assert_eq!(
    block_on(store.bit_field(b"k", &op_li)).unwrap(),
    vec![Some(0), Some(i64::MAX)]
  );
}

#[test]
fn hash_offset_multiplies_by_width() {
  let store = store();
  let op_li = [
    set(unsigned(8), BitFieldOffset::Mul(1), 1, BitOverflow::Wrap),
    get(unsigned(8), BitFieldOffset::Index(0)),
    get(unsigned(8), BitFieldOffset::Mul(1)),
  ];
  assert_eq!(
    block_on(store.bit_field(b"k", &op_li)).unwrap(),
    vec![Some(0), Some(0), Some(1)]
  );
}

#[test]
fn wrap_saturate_and_fail_apply_to_increments() {
  let store = store();
  let wrap_li = [
    set(
      unsigned(8),
      BitFieldOffset::Index(0),
      255,
      BitOverflow::Wrap,
    ),
    incr(unsigned(8), BitFieldOffset::Index(0), 1, BitOverflow::Wrap),
    get(unsigned(8), BitFieldOffset::Index(0)),
  ];
  assert_eq!(
    block_on(store.bit_field(b"k", &wrap_li)).unwrap(),
    vec![Some(0), Some(0), Some(0)]
  );
  let sat_li = [
    set(unsigned(8), BitFieldOffset::Index(0), 255, BitOverflow::Sat),
    incr(unsigned(8), BitFieldOffset::Index(0), 1, BitOverflow::Sat),
    get(unsigned(8), BitFieldOffset::Index(0)),
  ];
  assert_eq!(
    block_on(store.bit_field(b"k", &sat_li)).unwrap(),
    vec![Some(0), Some(255), Some(255)]
  );
  let fail_li = [
    set(
      unsigned(8),
      BitFieldOffset::Index(0),
      255,
      BitOverflow::Wrap,
    ),
    incr(unsigned(8), BitFieldOffset::Index(0), 1, BitOverflow::Fail),
    get(unsigned(8), BitFieldOffset::Index(0)),
  ];
  assert_eq!(
    block_on(store.bit_field(b"k", &fail_li)).unwrap(),
    vec![Some(255), None, Some(255)]
  );
}

#[test]
fn signed_overflow_policies_match_twos_complement() {
  let store = store();
  let wrap_li = [
    set(signed(8), BitFieldOffset::Index(0), 127, BitOverflow::Wrap),
    incr(signed(8), BitFieldOffset::Index(0), 1, BitOverflow::Wrap),
    incr(signed(8), BitFieldOffset::Index(0), -1, BitOverflow::Wrap),
  ];
  assert_eq!(
    block_on(store.bit_field(b"k", &wrap_li)).unwrap(),
    vec![Some(0), Some(-128), Some(127)]
  );
  let sat_li = [
    set(signed(8), BitFieldOffset::Index(0), 127, BitOverflow::Sat),
    incr(signed(8), BitFieldOffset::Index(0), 1, BitOverflow::Sat),
    set(signed(8), BitFieldOffset::Index(0), -128, BitOverflow::Sat),
    incr(signed(8), BitFieldOffset::Index(0), -1, BitOverflow::Sat),
  ];
  assert_eq!(
    block_on(store.bit_field(b"k", &sat_li)).unwrap(),
    vec![Some(127), Some(127), Some(127), Some(-128)]
  );
}

#[test]
fn set_honors_the_selected_overflow_policy() {
  let store = store();
  let op_li = [
    set(
      unsigned(8),
      BitFieldOffset::Index(0),
      300,
      BitOverflow::Wrap,
    ),
    get(unsigned(8), BitFieldOffset::Index(0)),
    set(unsigned(8), BitFieldOffset::Index(0), 300, BitOverflow::Sat),
    get(unsigned(8), BitFieldOffset::Index(0)),
    set(
      unsigned(8),
      BitFieldOffset::Index(0),
      300,
      BitOverflow::Fail,
    ),
    get(unsigned(8), BitFieldOffset::Index(0)),
  ];
  assert_eq!(
    block_on(store.bit_field(b"k", &op_li)).unwrap(),
    vec![Some(0), Some(44), Some(44), Some(255), None, Some(255)]
  );
}

#[test]
fn read_only_form_rejects_writes() {
  let store = store();
  let op_li = [set(
    unsigned(8),
    BitFieldOffset::Index(0),
    1,
    BitOverflow::Wrap,
  )];
  assert!(matches!(
    block_on(store.bit_field_ro(b"k", &op_li)),
    Err(Error::BadOption)
  ));
}

#[test]
fn invalid_type_offset_and_wrong_type_are_rejected() {
  let store = store();
  assert!(BitFieldType::new(true, 0).is_err());
  assert!(BitFieldType::new(true, 65).is_err());
  assert!(BitFieldType::new(false, 64).is_err());
  let op_li = [get(unsigned(8), BitFieldOffset::Index(BITMAP_MAX_BITS))];
  assert!(matches!(
    block_on(store.bit_field(b"k", &op_li)),
    Err(Error::BitOffset)
  ));
  block_on(store.set(b"text", b"x", SetCfg::default())).unwrap();
  // A plain string is the bitmap canvas, so BITFIELD reads it natively.
  assert_eq!(
    block_on(store.bit_field(b"text", &[get(unsigned(8), BitFieldOffset::Index(0))])).unwrap(),
    vec![Some(b'x' as i64)]
  );
  block_on(store.hset(b"hash", &[(b"f".to_vec(), b"v".to_vec())])).unwrap();
  assert!(matches!(
    block_on(store.bit_field(b"hash", &[get(unsigned(8), BitFieldOffset::Index(0))])),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(store.bit_field_ro(b"hash", &[get(unsigned(8), BitFieldOffset::Index(0))])),
    Err(Error::WrongType)
  ));
}

#[test]
fn fields_must_fit_inside_the_bitmap_limit() {
  let store = store();
  let last = BitFieldOffset::Index(BITMAP_MAX_BITS - 8);
  let write_li = [set(unsigned(8), last, 0xAB, BitOverflow::Wrap)];
  assert_eq!(
    block_on(store.bit_field(b"edge", &write_li)).unwrap(),
    vec![Some(0)]
  );
  let read_li = [get(unsigned(8), last)];
  assert_eq!(
    block_on(store.bit_field(b"edge", &read_li)).unwrap(),
    vec![Some(0xAB)]
  );
  assert_eq!(
    block_on(store.bit_field_ro(b"edge", &read_li)).unwrap(),
    vec![Some(0xAB)]
  );

  let over_u8 = [get(unsigned(8), BitFieldOffset::Index(BITMAP_MAX_BITS - 7))];
  assert!(matches!(
    block_on(store.bit_field(b"edge", &over_u8)),
    Err(Error::BitOffset)
  ));
  assert!(matches!(
    block_on(store.bit_field_ro(b"edge", &over_u8)),
    Err(Error::BitOffset)
  ));
  let write_over = [set(
    unsigned(8),
    BitFieldOffset::Index(BITMAP_MAX_BITS - 7),
    1,
    BitOverflow::Wrap,
  )];
  assert!(matches!(
    block_on(store.bit_field(b"edge", &write_over)),
    Err(Error::BitOffset)
  ));

  let over_i64 = [get(signed(64), BitFieldOffset::Index(BITMAP_MAX_BITS - 1))];
  assert!(matches!(
    block_on(store.bit_field(b"edge", &over_i64)),
    Err(Error::BitOffset)
  ));
  assert!(matches!(
    block_on(store.bit_field_ro(b"edge", &over_i64)),
    Err(Error::BitOffset)
  ));
  let last_i64 = [get(signed(64), BitFieldOffset::Index(BITMAP_MAX_BITS - 64))];
  assert_eq!(
    block_on(store.bit_field(b"edge", &last_i64)).unwrap(),
    vec![Some(0xAB)]
  );

  let hash_overflow = [get(unsigned(8), BitFieldOffset::Mul(u64::MAX))];
  assert!(matches!(
    block_on(store.bit_field(b"edge", &hash_overflow)),
    Err(Error::BitOffset)
  ));
  assert!(matches!(
    block_on(store.bit_field_ro(b"edge", &hash_overflow)),
    Err(Error::BitOffset)
  ));
}

#[test]
fn set_saturates_negative_and_out_of_range_values() {
  let store = store();
  let op_li = [
    set(unsigned(8), BitFieldOffset::Index(0), -1, BitOverflow::Sat),
    get(unsigned(8), BitFieldOffset::Index(0)),
    set(unsigned(8), BitFieldOffset::Index(0), 300, BitOverflow::Sat),
    get(unsigned(8), BitFieldOffset::Index(0)),
    set(
      signed(8),
      BitFieldOffset::Index(8),
      i64::MIN,
      BitOverflow::Sat,
    ),
    get(signed(8), BitFieldOffset::Index(8)),
    set(
      signed(8),
      BitFieldOffset::Index(8),
      i64::MAX,
      BitOverflow::Sat,
    ),
    get(signed(8), BitFieldOffset::Index(8)),
  ];
  assert_eq!(
    block_on(store.bit_field(b"k", &op_li)).unwrap(),
    vec![
      Some(0),
      Some(0),
      Some(0),
      Some(255),
      Some(0),
      Some(-128),
      Some(-128),
      Some(127),
    ]
  );
}

#[test]
fn set_wrap_and_fail_cover_negative_unsigned_values() {
  let store = store();
  let wrap_li = [
    set(unsigned(8), BitFieldOffset::Index(0), -1, BitOverflow::Wrap),
    get(unsigned(8), BitFieldOffset::Index(0)),
    set(
      signed(8),
      BitFieldOffset::Index(8),
      i64::MIN,
      BitOverflow::Wrap,
    ),
    get(signed(8), BitFieldOffset::Index(8)),
  ];
  assert_eq!(
    block_on(store.bit_field(b"k", &wrap_li)).unwrap(),
    vec![Some(0), Some(255), Some(0), Some(0)]
  );
  let fail_li = [
    set(unsigned(8), BitFieldOffset::Index(0), -1, BitOverflow::Fail),
    get(unsigned(8), BitFieldOffset::Index(0)),
  ];
  assert_eq!(
    block_on(store.bit_field(b"k", &fail_li)).unwrap(),
    vec![None, Some(255)]
  );
}

#[test]
fn increments_saturate_and_wrap_negative_results() {
  let store = store();
  let sat_li = [
    incr(unsigned(8), BitFieldOffset::Index(0), -1, BitOverflow::Sat),
    get(unsigned(8), BitFieldOffset::Index(0)),
    set(
      unsigned(8),
      BitFieldOffset::Index(0),
      250,
      BitOverflow::Wrap,
    ),
    incr(unsigned(8), BitFieldOffset::Index(0), 10, BitOverflow::Sat),
    get(unsigned(8), BitFieldOffset::Index(0)),
  ];
  assert_eq!(
    block_on(store.bit_field(b"k", &sat_li)).unwrap(),
    vec![Some(0), Some(0), Some(0), Some(255), Some(255)]
  );

  let signed_sat = [
    set(signed(8), BitFieldOffset::Index(8), -100, BitOverflow::Wrap),
    incr(signed(8), BitFieldOffset::Index(8), -100, BitOverflow::Sat),
    set(signed(8), BitFieldOffset::Index(8), 100, BitOverflow::Wrap),
    incr(signed(8), BitFieldOffset::Index(8), 100, BitOverflow::Sat),
  ];
  assert_eq!(
    block_on(store.bit_field(b"k", &signed_sat)).unwrap(),
    vec![Some(0), Some(-128), Some(-128), Some(127)]
  );
}

#[test]
fn increments_wrap_and_fail_at_the_width_boundaries() {
  let store = store();
  let wrap_li = [
    incr(unsigned(8), BitFieldOffset::Index(0), -1, BitOverflow::Wrap),
    incr(unsigned(8), BitFieldOffset::Index(0), 1, BitOverflow::Wrap),
    set(signed(8), BitFieldOffset::Index(8), -128, BitOverflow::Wrap),
    incr(signed(8), BitFieldOffset::Index(8), -1, BitOverflow::Wrap),
    set(
      signed(64),
      BitFieldOffset::Index(16),
      i64::MIN,
      BitOverflow::Wrap,
    ),
    incr(signed(64), BitFieldOffset::Index(16), -1, BitOverflow::Wrap),
  ];
  assert_eq!(
    block_on(store.bit_field(b"k", &wrap_li)).unwrap(),
    vec![
      Some(255),
      Some(0),
      Some(0),
      Some(127),
      Some(0),
      Some(i64::MAX)
    ]
  );

  let fail_li = [
    incr(unsigned(8), BitFieldOffset::Index(0), -1, BitOverflow::Fail),
    get(unsigned(8), BitFieldOffset::Index(0)),
    incr(signed(8), BitFieldOffset::Index(8), 1, BitOverflow::Fail),
    get(signed(8), BitFieldOffset::Index(8)),
  ];
  assert_eq!(
    block_on(store.bit_field(b"k", &fail_li)).unwrap(),
    vec![None, Some(0), None, Some(127)]
  );

  let sat_li = [
    set(
      signed(64),
      BitFieldOffset::Index(16),
      i64::MAX,
      BitOverflow::Wrap,
    ),
    incr(signed(64), BitFieldOffset::Index(16), 1, BitOverflow::Sat),
    incr(signed(64), BitFieldOffset::Index(16), 1, BitOverflow::Wrap),
  ];
  assert_eq!(
    block_on(store.bit_field(b"k", &sat_li)).unwrap(),
    vec![Some(i64::MAX), Some(i64::MAX), Some(i64::MIN)]
  );
}

#[test]
fn failed_write_still_grows_the_logical_length() {
  let Fixture {
    store,
    cluster,
    keyspace,
  } = fixture();
  let op_li = [set(
    unsigned(8),
    BitFieldOffset::Index(64),
    300,
    BitOverflow::Fail,
  )];
  let out = block_on(store.bit_field(b"k", &op_li)).unwrap();
  assert_eq!(out, vec![None]);
  let meta = meta_of(&cluster, &keyspace, b"k").unwrap();
  assert_eq!(meta.exact_len, 9);
  let follow_li = [
    set(unsigned(8), BitFieldOffset::Index(0), 1, BitOverflow::Wrap),
    incr(
      unsigned(8),
      BitFieldOffset::Index(0),
      255,
      BitOverflow::Fail,
    ),
  ];
  assert_eq!(
    block_on(store.bit_field(b"k", &follow_li)).unwrap(),
    vec![Some(0), None]
  );
}

#[test]
fn growing_a_chunked_value_preserves_an_unaligned_tail_chunk() {
  let store = store();
  let len = STRING_CHUNK_BYTES + 5;
  let value: Vec<u8> = (0..len).map(|idx| (idx % 251) as u8).collect();
  block_on(store.set(b"k", &value, SetCfg::default())).unwrap();
  // The write starts one byte past the current end, so the old tail chunk has
  // to be loaded and padded instead of being replaced by an all-zero chunk.
  let offset = (len as u64) * 8 + 8;
  let op_li = [set(
    unsigned(8),
    BitFieldOffset::Index(offset),
    7,
    BitOverflow::Wrap,
  )];
  block_on(store.bit_field(b"k", &op_li)).unwrap();
  let got = block_on(store.get_range(b"k", 0, (len - 1) as i64)).unwrap();
  assert_eq!(got, value);
  let full = block_on(store.get(b"k")).unwrap().unwrap();
  assert_eq!(full.len(), len + 2);
  assert_eq!(&full[..len], value.as_slice());
  assert_eq!(full[len], 0);
  assert_eq!(full[len + 1], 7);
}
