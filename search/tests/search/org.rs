use anydb_base::OrgId;
use anydb_kv_mock::MockTiKvClient;
use anydb_valkey_search::{Document, ParamBag, SearchEngine};
use anydb_valkey_store::{PhysDb, SYS_VALKEY_DB_MAP, SYS_VALKEY_GC, db_dir_key, db_map_key};

use crate::common::{Fixture, block_on, key_li, vector_schema};

type Engine = SearchEngine<MockTiKvClient>;

fn add(engine: &Engine, doc_id: u64, title: &str) {
  block_on(
    engine.add_document(
      "idx",
      Document::new(doc_id, "doc:1")
        .text("title", title)
        .vector("vec", vec![doc_id as f32, 1.0]),
    ),
  )
  .unwrap();
}

fn any_starts_with(key_li: &[Vec<u8>], prefix: &[u8]) -> bool {
  key_li.iter().any(|key| key.starts_with(prefix))
}

#[test]
fn same_name_indexes_are_isolated_across_org_and_database() {
  let fixture = Fixture::new();
  let org_one = fixture.engine_at(OrgId::new(1), 0, PhysDb::identity(0), 1);
  let org_two = fixture.engine_at(OrgId::new(2), 0, PhysDb::identity(0), 1);
  let other_db = fixture.engine_at(OrgId::new(1), 7, PhysDb::identity(7), 1);
  block_on(async {
    for engine in [&org_one, &org_two, &other_db] {
      engine.create_index(vector_schema()).await.unwrap();
    }
    add(&org_one, 1, "alpha org one");
    add(&org_two, 1, "beta org two");
    add(&other_db, 1, "gamma database seven");

    for (engine, expected) in [
      (&org_one, "alpha"),
      (&org_two, "beta"),
      (&other_db, "gamma"),
    ] {
      let reply = engine
        .ft_search("idx", "*", &[], &ParamBag::new())
        .await
        .unwrap();
      assert_eq!(key_li(&reply), vec!["doc:1"]);
      assert!(
        reply.hit_li[0].field_li[0]
          .1
          .as_text()
          .is_some_and(|title| title.starts_with(expected))
      );
      assert_eq!(engine.ft_info("idx").await.unwrap().doc_cnt, 1);
    }

    // Dropping one instance's index leaves the other scopes untouched.
    org_two.drop_index("idx").await.unwrap();
    assert!(org_two.ft_info("idx").await.is_err());
    for engine in [&org_one, &other_db] {
      assert_eq!(
        engine
          .ft_search("idx", "*", &[], &ParamBag::new())
          .await
          .unwrap()
          .total,
        1
      );
    }

    // Every row, including the GIN postings and the HNSW graph, lives under
    // its own versioned prefix. A first write to the non-zero database also
    // registers its identity map row and directory epoch, which are the only
    // unversioned system rows. No PostgreSQL physical table key exists.
    let index = org_one.index("idx").await.unwrap();
    let dir_key_li = [db_dir_key(OrgId::new(1)), db_dir_key(OrgId::new(2))];
    let key_li = fixture.key_li();
    // The first write to database 7 also stages its identity map row and the
    // org directory epoch, so a concurrent `FLUSHALL` discovers it.
    assert!(any_starts_with(
      &key_li,
      &fixture.physical(&db_map_key(OrgId::new(1), 7))
    ));
    assert!(any_starts_with(&key_li, &fixture.physical(&dir_key_li[0])));
    for logical in &key_li {
      let logical = fixture.keyspace.strip(logical).unwrap();
      assert!(
        logical.starts_with(b"v")
          || logical.starts_with(SYS_VALKEY_GC)
          || logical.starts_with(SYS_VALKEY_DB_MAP)
          || dir_key_li.iter().any(|key| key.as_slice() == logical)
      );
    }
    let data_prefix = fixture.physical(&index.key().version_prefix());
    assert!(any_starts_with(&key_li, &data_prefix));
    assert!(any_starts_with(
      &key_li,
      &fixture.physical(&index.text_prefix(0))
    ));
    assert!(any_starts_with(
      &key_li,
      &fixture.physical(&index.vector_prefix(1))
    ));
  });
}
