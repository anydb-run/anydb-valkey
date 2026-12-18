//! Maintained logical memory counters across writes, deletes, copy, move and flush.

use anydb_base::DatabaseId;
use anydb_valkey_store::{Expire, ExpireCond, KeyValue, SetCfg, ZAddCfg, ZItem};

use super::fixture::{block_on, fixture, set_now};

#[test]
fn string_payload_and_chunks_count_in_used_memory() {
  let fx = fixture();
  let store = &fx.store;
  let before = block_on(store.db_memory_stat()).unwrap();
  assert_eq!(before.used_bytes, 0);
  assert_eq!(before.key_cnt, 0);

  let payload = vec![b'x'; 1 << 20];
  block_on(store.set(b"big", &payload, SetCfg::default())).unwrap();
  let after = block_on(store.db_memory_stat()).unwrap();
  assert_eq!(after.key_cnt, 1);
  let delta = after.used_bytes - before.used_bytes;
  assert!(
    delta >= payload.len() as u64,
    "delta {delta} must cover payload"
  );
  assert!(
    delta < (payload.len() as u64) * 2,
    "delta {delta} must stay near payload"
  );
  let usage = block_on(store.memory_usage(b"big", 5)).unwrap().unwrap() as u64;
  assert_eq!(usage, delta, "MEMORY USAGE must match the aggregate delta");

  block_on(store.del(&[b"big".to_vec()])).unwrap();
  let empty = block_on(store.db_memory_stat()).unwrap();
  assert_eq!(empty.used_bytes, 0);
  assert_eq!(empty.key_cnt, 0);
}

#[test]
fn container_members_and_indexes_count_in_used_memory() {
  let fx = fixture();
  let store = &fx.store;
  let pair_li: Vec<KeyValue> = (0..200)
    .map(|idx| (format!("field-{idx}").into_bytes(), vec![b'v'; 64]))
    .collect();
  block_on(store.hset(b"big-hash", &pair_li)).unwrap();
  let after_hash = block_on(store.db_memory_stat()).unwrap();
  assert_eq!(after_hash.key_cnt, 1);
  assert!(
    after_hash.used_bytes >= 200 * (64 + 2),
    "hash payload missing: {}",
    after_hash.used_bytes
  );
  let hash_usage = block_on(store.memory_usage(b"big-hash", 5))
    .unwrap()
    .unwrap() as u64;
  assert_eq!(hash_usage, after_hash.used_bytes);

  block_on(
    store.zadd(
      b"big-zset",
      &(0..120)
        .map(|idx| ZItem {
          member: format!("member-{idx}").into_bytes(),
          score: idx as f64,
        })
        .collect::<Vec<_>>(),
      ZAddCfg::default(),
    ),
  )
  .unwrap();
  let after_zset = block_on(store.db_memory_stat()).unwrap();
  assert!(after_zset.used_bytes > after_hash.used_bytes);
  assert_eq!(
    block_on(store.memory_usage(b"big-zset", 5))
      .unwrap()
      .unwrap() as u64,
    after_zset.used_bytes - after_hash.used_bytes
  );
  // A TTL rewrite keeps the fixed metadata width and the exact usage.
  let before_expire = block_on(store.db_memory_stat()).unwrap().used_bytes;
  block_on(store.expire_cond(b"big-hash", 60_000, ExpireCond::Always)).unwrap();
  let after_expire = block_on(store.db_memory_stat()).unwrap().used_bytes;
  assert_eq!(after_expire, before_expire);
  let usage_after = block_on(store.memory_usage(b"big-hash", 5))
    .unwrap()
    .unwrap() as u64;
  assert_eq!(
    usage_after,
    after_expire - (after_zset.used_bytes - after_hash.used_bytes)
  );
}

#[test]
fn copy_move_flush_and_restart_keep_counters_consistent() {
  let fx = fixture();
  let store = &fx.store;
  let payload = vec![b'y'; 70_000];
  block_on(store.set(b"src", &payload, SetCfg::default())).unwrap();
  let src_usage = block_on(store.memory_usage(b"src", 5)).unwrap().unwrap() as u64;
  assert!(block_on(store.copy(b"src", b"copy", false)).unwrap());
  let copy_usage = block_on(store.memory_usage(b"copy", 5)).unwrap().unwrap() as u64;
  let copied = block_on(store.db_memory_stat()).unwrap();
  assert_eq!(copied.key_cnt, 2);
  assert_eq!(copied.used_bytes, src_usage + copy_usage);
  assert_eq!(block_on(store.db_size()).unwrap(), 2);

  assert!(block_on(store.move_to_db(b"copy", DatabaseId::new(15), b"moved", false)).unwrap());
  assert_eq!(
    block_on(store.db_memory_stat()).unwrap().used_bytes,
    src_usage
  );
  let dst = fx.factory_store(DatabaseId::new(15));
  let dst_stat = block_on(dst.db_memory_stat()).unwrap();
  let moved_usage = block_on(dst.memory_usage(b"moved", 5)).unwrap().unwrap() as u64;
  assert_eq!(dst_stat.key_cnt, 1);
  assert_eq!(dst_stat.used_bytes, moved_usage);

  block_on(store.flush_db()).unwrap();
  let flushed = block_on(fx.factory_store(DatabaseId::new(2)).db_memory_stat()).unwrap();
  assert_eq!(flushed.used_bytes, 0);
  assert_eq!(flushed.key_cnt, 0);

  // A freshly built engine reads the persisted counters without a scan.
  let restarted = fx.factory_store(DatabaseId::new(15));
  assert_eq!(block_on(restarted.db_memory_stat()).unwrap(), dst_stat);
}

#[test]
fn expiry_keeps_metadata_size_accounted() {
  let fx = fixture();
  let store = &fx.store;
  block_on(store.set(
    b"k",
    b"value",
    SetCfg {
      expire: Some(Expire::Px(10_000)),
      ..SetCfg::default()
    },
  ))
  .unwrap();
  let first = block_on(store.db_memory_stat()).unwrap();
  block_on(store.persist(b"k")).unwrap();
  let second = block_on(store.db_memory_stat()).unwrap();
  assert_eq!(first.key_cnt, 1);
  assert_eq!(second.key_cnt, 1);
  assert_eq!(first.used_bytes, second.used_bytes);
  set_now(1_700_000_020_000);
  assert_eq!(block_on(store.db_size()).unwrap(), 1);
}
