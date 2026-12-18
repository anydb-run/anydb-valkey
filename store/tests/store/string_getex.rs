use anydb_valkey_store::{Error, GetExOpt, SetCfg, ValkeyType};

use super::fixture::{block_on, now_ms, store};

#[test]
fn get_del_reads_and_deletes_in_one_step() {
  let store = store();
  block_on(store.set(b"k", b"hello", SetCfg::default())).unwrap();
  assert_eq!(
    block_on(store.get_del(b"k")).unwrap(),
    Some(b"hello".to_vec())
  );
  assert_eq!(block_on(store.get(b"k")).unwrap(), None);
  assert_eq!(block_on(store.get_del(b"k")).unwrap(), None);

  let pair_li = vec![(b"f".to_vec(), b"v".to_vec())];
  block_on(store.hset(b"h", &pair_li)).unwrap();
  assert!(matches!(
    block_on(store.get_del(b"h")),
    Err(Error::WrongType)
  ));
  assert_eq!(
    block_on(store.type_of(b"h")).unwrap(),
    Some(ValkeyType::Hash)
  );
}

#[test]
fn get_ex_applies_every_ttl_form_and_rejects_non_positive_values() {
  let store = store();
  block_on(store.set(b"k", b"v", SetCfg::default())).unwrap();
  assert_eq!(
    block_on(store.get_ex(b"k", GetExOpt::Keep)).unwrap(),
    Some(b"v".to_vec())
  );
  assert_eq!(block_on(store.pttl(b"k")).unwrap(), -1);

  assert_eq!(
    block_on(store.get_ex(b"k", GetExOpt::Ex(2))).unwrap(),
    Some(b"v".to_vec())
  );
  assert_eq!(block_on(store.pttl(b"k")).unwrap(), 2_000);
  assert_eq!(
    block_on(store.get_ex(b"k", GetExOpt::Px(750))).unwrap(),
    Some(b"v".to_vec())
  );
  assert_eq!(block_on(store.pttl(b"k")).unwrap(), 750);

  let absolute = i64::try_from(now_ms() + 1_500).unwrap();
  assert_eq!(
    block_on(store.get_ex(b"k", GetExOpt::PxAt(absolute))).unwrap(),
    Some(b"v".to_vec())
  );
  assert_eq!(block_on(store.pttl(b"k")).unwrap(), 1_500);

  assert_eq!(
    block_on(store.get_ex(b"k", GetExOpt::Persist)).unwrap(),
    Some(b"v".to_vec())
  );
  assert_eq!(block_on(store.pttl(b"k")).unwrap(), -1);

  // A non-positive argument is a protocol error and keeps the key untouched.
  for opt in [
    GetExOpt::Ex(0),
    GetExOpt::Px(-1),
    GetExOpt::ExAt(0),
    GetExOpt::PxAt(-10),
  ] {
    assert!(matches!(
      block_on(store.get_ex(b"k", opt)),
      Err(Error::BadOption)
    ));
  }
  assert_eq!(block_on(store.get(b"k")).unwrap(), Some(b"v".to_vec()));
  assert_eq!(
    block_on(store.get_ex(b"missing", GetExOpt::Px(100))).unwrap(),
    None
  );

  // An absolute deadline already in the past returns the value and expires it.
  let past = i64::try_from(now_ms() - 1).unwrap();
  assert_eq!(
    block_on(store.get_ex(b"k", GetExOpt::PxAt(past))).unwrap(),
    Some(b"v".to_vec())
  );
  assert_eq!(block_on(store.get(b"k")).unwrap(), None);

  let pair_li = vec![(b"f".to_vec(), b"v".to_vec())];
  block_on(store.hset(b"h", &pair_li)).unwrap();
  assert!(matches!(
    block_on(store.get_ex(b"h", GetExOpt::Ex(5))),
    Err(Error::WrongType)
  ));
}
