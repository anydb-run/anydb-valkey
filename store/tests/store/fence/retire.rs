//! Retirement-path all-slot conflict protection tests for `r5v14`:
//! `DEL`, `EXPIRE`, lazy expiry, overwrite, `RENAME`, `MOVE`, `COPY`, and
//! `delta_by_slot.is_empty()` across Set, Hash, and ZSet sharded containers.

use core::slice;

use anydb_base::DatabaseId;
use anydb_kv::KvError;
use anydb_kv_mock::MockTiKvClient;
use anydb_valkey_store::{
  Error, MoveCfg, NoHook, SetCfg, TxnHook, ValkeyStore, ZAddCfg, ZAggregate, ZItem,
  counter_shard_of,
};
use hio::spawn_local;

use super::{wide_hash_seed, wide_set_seed, wide_zset_seed};
use crate::fixture::{block_on, db, fixture, now_ms, set_now};

/// Hook injecting a concurrent sharded `SADD` during `MOVE`/`COPY` publication.
struct AddRacer<'a> {
  store: &'a ValkeyStore<MockTiKvClient>,
  key: &'a [u8],
  member: Vec<u8>,
}

impl TxnHook<MockTiKvClient> for AddRacer<'_> {
  type Error = Error;

  async fn attach<'a>(
    &'a self,
    _txn: &'a mut anydb_kv::TiKvTxn<MockTiKvClient>,
    _key_li: &'a [&'a [u8]],
  ) -> Result<Vec<Box<str>>, Error> {
    self
      .store
      .sadd(self.key, slice::from_ref(&self.member))
      .await?;
    Ok(Vec::new())
  }

  async fn after_commit<'a>(&'a self, _name_li: &'a [Box<str>]) -> Result<(), Error> {
    Ok(())
  }
}

#[test]
fn retirement_paths_fence_concurrent_sharded_adds() {
  let fx = fixture();
  let node_b = &fx.store;

  // 1. Concurrent `DEL` vs `SADD` / `HSET` / `ZADD` (both orders conflict).
  for (kind_idx, key) in [b"s_del".as_slice(), b"h_del", b"z_del"]
    .into_iter()
    .enumerate()
  {
    let (node_a, client_a) = fx.tracing_store();
    match kind_idx {
      0 => {
        block_on(node_b.sadd(key, &wide_set_seed(65))).unwrap();
      }
      1 => {
        block_on(node_b.hset(key, &wide_hash_seed(65))).unwrap();
      }
      _ => {
        block_on(node_b.zadd(key, &wide_zset_seed(65), ZAddCfg::default())).unwrap();
      }
    }
    fx.force_promote(key, &[(0, 65)]);
    block_on(async {
      client_a.pause_next_prewrite();
      let fut_a = spawn_local(async move {
        match kind_idx {
          0 => node_a
            .sadd(key, &[b"late_member".to_vec()])
            .await
            .map(|_| ()),
          1 => node_a
            .hset(key, &[(b"late_field".to_vec(), b"v".to_vec())])
            .await
            .map(|_| ()),
          _ => node_a
            .zadd(
              key,
              &[ZItem::new(99.0, b"late_z".to_vec())],
              ZAddCfg::default(),
            )
            .await
            .map(|_| ()),
        }
      });
      client_a.wait_until_paused().await;
      assert_eq!(node_b.del(&[key.to_vec()]).await.unwrap(), 1);
      client_a.release_prewrite();
      assert!(matches!(
        fut_a.await.unwrap().unwrap_err(),
        Error::Kv(KvError::Conflict)
      ));
    });
    assert!(fx.meta(key).is_none());
  }

  // Reverse order: `DEL` paused before prewrite while `SADD` commits.
  let (node_a, client_a) = fx.tracing_store();
  block_on(node_b.sadd(b"s_del_rev", &wide_set_seed(65))).unwrap();
  fx.force_promote(b"s_del_rev", &[(0, 65)]);
  block_on(async {
    client_a.pause_next_prewrite();
    let fut_a = spawn_local(async move { node_a.del(&[b"s_del_rev".to_vec()]).await });
    client_a.wait_until_paused().await;
    assert_eq!(
      node_b
        .sadd(b"s_del_rev", &[b"winner".to_vec()])
        .await
        .unwrap(),
      1
    );
    client_a.release_prewrite();
    assert!(matches!(
      fut_a.await.unwrap().unwrap_err(),
      Error::Kv(KvError::Conflict)
    ));
  });
  assert!(block_on(node_b.sismember(b"s_del_rev", b"winner")).unwrap());

  // 2. Concurrent immediate `EXPIRE 0`, lazy expiry, `SET` overwrite, `*STORE` overwrite, and `RENAME`.
  let (node_a, client_a) = fx.tracing_store();
  block_on(node_b.sadd(b"s_exp", &wide_set_seed(65))).unwrap();
  fx.force_promote(b"s_exp", &[(0, 65)]);
  block_on(async {
    client_a.pause_next_prewrite();
    let fut_a = spawn_local(async move { node_a.sadd(b"s_exp", &[b"m".to_vec()]).await });
    client_a.wait_until_paused().await;
    assert!(node_b.expire(b"s_exp", 0).await.unwrap());
    client_a.release_prewrite();
    assert!(matches!(
      fut_a.await.unwrap().unwrap_err(),
      Error::Kv(KvError::Conflict)
    ));
  });

  // Lazy expiry purge vs concurrent `SADD`.
  let (node_a, client_a) = fx.tracing_store();
  block_on(node_b.sadd(b"s_lazy", &wide_set_seed(65))).unwrap();
  fx.force_promote(b"s_lazy", &[(0, 65)]);
  assert!(block_on(node_b.pexpire(b"s_lazy", 1_000)).unwrap());
  block_on(async {
    client_a.pause_next_prewrite();
    let fut_a = spawn_local(async move { node_a.sadd(b"s_lazy", &[b"m".to_vec()]).await });
    client_a.wait_until_paused().await;
    set_now(now_ms() + 2_000);
    assert_eq!(node_b.del(&[b"s_lazy".to_vec()]).await.unwrap(), 0);
    client_a.release_prewrite();
    assert!(matches!(
      fut_a.await.unwrap().unwrap_err(),
      Error::Kv(KvError::Conflict)
    ));
  });

  // `SET` overwrite vs `HSET` add, `SINTERSTORE` overwrite vs `SADD`, `RENAME` vs `ZADD`.
  let (node_a, client_a) = fx.tracing_store();
  block_on(node_b.hset(b"h_ovw", &wide_hash_seed(65))).unwrap();
  fx.force_promote(b"h_ovw", &[(0, 65)]);
  block_on(async {
    client_a.pause_next_prewrite();
    let fut_a = spawn_local(async move {
      node_a
        .hset(b"h_ovw", &[(b"new_f".to_vec(), b"v".to_vec())])
        .await
    });
    client_a.wait_until_paused().await;
    node_b
      .set(b"h_ovw", b"plain_str", SetCfg::default())
      .await
      .unwrap();
    client_a.release_prewrite();
    assert!(matches!(
      fut_a.await.unwrap().unwrap_err(),
      Error::Kv(KvError::Conflict)
    ));
  });

  let (node_a, client_a) = fx.tracing_store();
  block_on(node_b.sadd(b"s_ovw", &wide_set_seed(65))).unwrap();
  fx.force_promote(b"s_ovw", &[(0, 65)]);
  block_on(node_b.sadd(b"s_src", &[b"x".to_vec()])).unwrap();
  block_on(async {
    client_a.pause_next_prewrite();
    let fut_a = spawn_local(async move { node_a.sadd(b"s_ovw", &[b"m".to_vec()]).await });
    client_a.wait_until_paused().await;
    node_b
      .sinterstore(b"s_ovw", &[b"s_src".to_vec()])
      .await
      .unwrap();
    client_a.release_prewrite();
    assert!(matches!(
      fut_a.await.unwrap().unwrap_err(),
      Error::Kv(KvError::Conflict)
    ));
  });

  let (node_a, client_a) = fx.tracing_store();
  block_on(node_b.zadd(b"z_ren", &wide_zset_seed(65), ZAddCfg::default())).unwrap();
  fx.force_promote(b"z_ren", &[(0, 65)]);
  block_on(async {
    client_a.pause_next_prewrite();
    let fut_a = spawn_local(async move {
      node_a
        .zadd(
          b"z_ren",
          &[ZItem::new(1.0, b"m".to_vec())],
          ZAddCfg::default(),
        )
        .await
    });
    client_a.wait_until_paused().await;
    node_b.rename(b"z_ren", b"z_ren_dst").await.unwrap();
    client_a.release_prewrite();
    assert!(matches!(
      fut_a.await.unwrap().unwrap_err(),
      Error::Kv(KvError::Conflict)
    ));
  });
  assert_eq!(block_on(node_b.zcard(b"z_ren_dst")).unwrap(), 65);
}

#[test]
fn move_copy_and_zset_delta_empty_protect_sharded_updates() {
  let fx = fixture();
  let dst_db = DatabaseId::new(15);
  fx.seed_db_map(db().get());
  fx.seed_db_map(dst_db.get());
  let src = &fx.store;
  let dst = fx.plain_store(dst_db);

  // 1. Concurrent `SADD` inside `MOVE` commit window conflicts and is never lost.
  block_on(src.sadd(b"s_mv", &wide_set_seed(65))).unwrap();
  fx.force_promote(b"s_mv", &[(0, 65)]);
  let racer = AddRacer {
    store: src,
    key: b"s_mv",
    member: b"in_flight".to_vec(),
  };
  let cfg = MoveCfg {
    replace: true,
    src_hook: &racer,
    dst_hook: &NoHook,
  };
  let first: Result<bool, Error> =
    block_on(src.move_to_db_with_hook(b"s_mv", dst_db, b"s_mv", cfg));
  if first.is_err() {
    assert!(block_on(src.move_to_db(b"s_mv", dst_db, b"s_mv", true)).unwrap());
  }
  assert!(block_on(dst.sismember(b"s_mv", b"in_flight")).unwrap());
  assert_eq!(block_on(dst.scard(b"s_mv")).unwrap(), 66);

  // 2. Concurrent `SADD` between `COPY` read and commit is detected via slot snapshot.
  let (copy_store, copy_client) = fx.tracing_store();
  block_on(src.sadd(b"s_cp", &wide_set_seed(65))).unwrap();
  fx.force_promote(b"s_cp", &[(0, 65)]);
  block_on(async {
    copy_client.pause_next_prewrite();
    let fut = spawn_local(async move { copy_store.copy(b"s_cp", b"s_cp_dst", true).await });
    copy_client.wait_until_paused().await;
    // Note: `copy` prewrites each copied page first; this pauses the first page
    // commit, during which a concurrent `SADD` updates a counter slot on `s_cp`.
    assert_eq!(src.sadd(b"s_cp", &[b"mid_copy".to_vec()]).await.unwrap(), 1);
    copy_client.release_prewrite();
    let err = fut.await.unwrap().unwrap_err();
    assert!(matches!(err, Error::VersionReuse));
  });

  // 3. ZSet `delta_by_slot.is_empty()` (pure score update) reads 0 counter shards,
  //    writes `meta_key`, and conflicts with `DEL`.
  let (z_store, z_client) = fx.tracing_store();
  let seed = wide_zset_seed(65);
  let target_member = seed[0].member.clone();
  block_on(src.zadd(b"z_ovw", &seed, ZAddCfg::default())).unwrap();
  let z_ver = fx.meta(b"z_ovw").unwrap().version;
  fx.force_promote(b"z_ovw", &[(0, 65)]);
  z_client.reset_trace();
  let outcome = block_on(z_store.zadd(
    b"z_ovw",
    &[ZItem::new(777.0, target_member.clone())],
    ZAddCfg::default(),
  ))
  .unwrap();
  assert_eq!(outcome.added, 0);
  assert_eq!(outcome.changed, 1);
  assert_eq!(z_client.counter_read_cnt(z_ver), 0);
  assert!(z_client.has_meta_prewrite(b"z_ovw"));

  // Concurrent `DEL` vs pure score update conflicts.
  let (z_store, z_client) = fx.tracing_store();
  block_on(async {
    z_client.pause_next_prewrite();
    let member_copy = target_member.clone();
    let fut = spawn_local(async move {
      z_store
        .zadd(
          b"z_ovw",
          &[ZItem::new(888.0, member_copy)],
          ZAddCfg::default(),
        )
        .await
    });
    z_client.wait_until_paused().await;
    assert_eq!(src.del(&[b"z_ovw".to_vec()]).await.unwrap(), 1);
    z_client.release_prewrite();
    assert!(matches!(
      fut.await.unwrap().unwrap_err(),
      Error::Kv(KvError::Conflict)
    ));
  });
  let _ = (ZAggregate::Sum, counter_shard_of(&target_member));
}
