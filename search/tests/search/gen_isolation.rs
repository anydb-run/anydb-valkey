use anydb_base::OrgId;
use anydb_valkey_search::{Document, Error, ParamBag};
use anydb_valkey_store::{PhysDb, org_gen_encode, org_gen_key};

use crate::common::{Fixture, block_on, vector_schema};

#[test]
fn search_indexes_isolate_across_org_generations() {
  let fixture = Fixture::new();
  let oid = OrgId::new(1);
  let gen_key = fixture.physical(&org_gen_key(oid));
  let seed_gen = |org_gen: u64| {
    let ts = fixture.cluster.tso_one();
    fixture.cluster.commit_write(
      vec![(gen_key.clone(), Some(org_gen_encode(org_gen).to_vec()))],
      ts,
      ts,
      0,
    );
  };
  seed_gen(0);
  let eng_gen0 = fixture.engine_at(oid, 0, PhysDb::identity(0).with_gen(0), 1);
  let eng_gen1 = fixture.engine_at(oid, 0, PhysDb::identity(0).with_gen(1), 1);

  block_on(async {
    eng_gen0.create_index(vector_schema()).await.unwrap();
    eng_gen0
      .add_document(
        "idx",
        Document::new(1, "doc:1")
          .text("title", "generation zero")
          .vector("vec", vec![1.0, 0.0]),
      )
      .await
      .unwrap();

    seed_gen(1);
    assert!(matches!(
      eng_gen0.drop_index("idx").await,
      Err(Error::DbEpochMismatch)
    ));

    eng_gen1.create_index(vector_schema()).await.unwrap();
    eng_gen1
      .add_document(
        "idx",
        Document::new(1, "doc:1")
          .text("title", "generation one")
          .vector("vec", vec![0.0, 1.0]),
      )
      .await
      .unwrap();

    let r0 = eng_gen0
      .ft_search("idx", "zero", &[], &ParamBag::new())
      .await
      .unwrap();
    let r1 = eng_gen1
      .ft_search("idx", "zero", &[], &ParamBag::new())
      .await
      .unwrap();
    assert_eq!(r0.total, 1);
    assert_eq!(r1.total, 0);

    seed_gen(0);
    eng_gen0.drop_index("idx").await.unwrap();
    assert!(eng_gen0.ft_info("idx").await.is_err());
    assert_eq!(eng_gen1.ft_info("idx").await.unwrap().doc_cnt, 1);
  });
}
