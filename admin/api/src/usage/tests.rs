use hio::buf::LocalBuf;

use super::model::{Detail, GapStatus, Manifest, Usage, Version, detail_needs_update};
use crate::error::Error;

fn reading(as_of_ms: u64, cpu_us: u128) -> Usage {
  Usage {
    as_of_ms,
    cpu_us,
    storage_byte: 1,
    storage_byte_day: 2,
    gap: GapStatus::Confirmed,
  }
}

#[test]
fn detail_readings_ignore_names_and_keep_older_cutoffs() {
  assert!(!detail_needs_update(reading(100, 7), reading(100, 7)).unwrap());
  assert!(!detail_needs_update(reading(100, 7), reading(200, 7)).unwrap());
  assert!(detail_needs_update(reading(100, 7), reading(200, 8)).unwrap());
  assert!(matches!(
    detail_needs_update(reading(100, 7), reading(100, 8)),
    Err(Error::Conflict)
  ));
  assert!(matches!(
    detail_needs_update(reading(200, 7), reading(100, 7)),
    Err(Error::Conflict)
  ));
}

#[test]
fn later_reading_rejects_regression() {
  assert!(matches!(
    detail_needs_update(reading(100, 7), reading(200, 6)),
    Err(Error::Regression)
  ));
  assert!(detail_needs_update(reading(100, 7), reading(200, 8)).unwrap());
}

#[test]
fn old_detail_format_with_duplicate_name_is_rejected() {
  let legacy = LocalBuf::from_static(
    br#"{"name":"shop","usage":{"as_of_ms":100,"cpu_us":7,"storage_byte":1,"storage_byte_day":2,"gap":"confirmed"}}"#,
  );
  assert!(Detail::decode(&legacy).is_err());
  let current = LocalBuf::from_static(
    br#"{"usage":{"as_of_ms":100,"cpu_us":7,"storage_byte":1,"storage_byte_day":2,"gap":"confirmed"}}"#,
  );
  let decoded = Detail::decode(&current).unwrap().usage;
  assert_eq!(decoded, reading(100, 7));
  assert_eq!(decoded.gap, GapStatus::Confirmed);
  assert_eq!(
    GapStatus::Unconfirmed.merge(GapStatus::Missing),
    GapStatus::Missing
  );
  assert!(GapStatus::Missing.rejects_zero());
  assert!(!GapStatus::Confirmed.rejects_zero());
}

#[test]
fn manifest_revision_changes_the_publication_version() {
  let manifest = Manifest {
    name: "shop".into(),
    usage: Some(reading(100, 7)),
    user_li: vec![7],
    source: 1,
    revision: 0,
  };
  let renamed = Manifest {
    name: "market".into(),
    revision: 1,
    ..manifest.clone()
  };
  assert_eq!(
    manifest.version(42, 202612),
    Version::new(1, 42, 202612, 100)
  );
  assert_ne!(manifest.version(42, 202612), renamed.version(42, 202612));
  assert_eq!(renamed.usage, manifest.usage);
}

#[test]
fn closing_boundary_is_recognized_once() {
  let boundary = reading(1_798_761_600_000, 7);
  assert!(boundary.closes_month(202612).unwrap());
  assert!(!boundary.closes_month(202701).unwrap());
  assert!(!reading(100, 7).closes_month(202612).unwrap());
  assert!(!reading(1_793_500_000_000, 7).closes_month(202611).unwrap());
}
