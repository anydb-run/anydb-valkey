use anydb_base::OrgId;
use anydb_valkey_server::{DATA_CDC_RANGE_LI, PhysScope, meta_cdc_range};
use anydb_valkey_store::{PhysDb, SYS_VALKEY_DROP_TS, SYS_VALKEY_GC, meta_key};

#[test]
fn phys_scope_and_meta_cdc_range_isolate_generations_and_control_domain() {
  let oid = OrgId::new(12);
  let phys_g6 = PhysDb::identity(5).with_gen(6);
  let phys_g7 = PhysDb::identity(5).with_gen(7);

  let scope_g6 = PhysScope::new(phys_g6);
  let scope_g7 = PhysScope::new(phys_g7);
  assert_ne!(scope_g6, scope_g7);
  assert_eq!(scope_g7.phys_db(), phys_g7);

  let (begin, end) = meta_cdc_range(oid, scope_g7);
  let mk_g6 = meta_key(oid, phys_g6, b"q");
  let mk_g7 = meta_key(oid, phys_g7, b"q");
  assert!(mk_g7 >= begin && mk_g7 < end);
  assert!(!(mk_g6 >= begin && mk_g6 < end));

  assert!(!(SYS_VALKEY_GC.to_vec() >= begin && SYS_VALKEY_GC.to_vec() < end));
  assert!(!(SYS_VALKEY_DROP_TS.to_vec() >= begin && SYS_VALKEY_DROP_TS.to_vec() < end));
  for (sys_begin, sys_end) in DATA_CDC_RANGE_LI {
    assert!(!(mk_g7.as_slice() >= sys_begin && mk_g7.as_slice() < sys_end));
  }
}
