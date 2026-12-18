//! CPU budget enforcement on the search command and scan paths.

use core::cell::Cell;
use std::num::NonZeroU32;

use anydb_base::{
  Error as BaseError,
  cpu::{CpuClock, CpuMeter},
};
use anydb_fts_core::TsConfig;
use anydb_valkey_search::{Document, Error, IndexSchema, ParamBag};

use crate::common::{Fixture, block_on};

struct StepClock;

thread_local! {
  static TICK: Cell<u64> = const { Cell::new(0) };
}

impl CpuClock for StepClock {
  fn thread_ns() -> anydb_base::Result<u64> {
    TICK.with(|tick| {
      let next = tick.get().saturating_add(100_000);
      tick.set(next);
      Ok(next)
    })
  }
}

#[test]
fn search_scan_loop_honors_the_cpu_budget() {
  let fixture = Fixture::new();
  let engine = fixture.engine();
  block_on(async {
    let mut schema = IndexSchema::new("idx", TsConfig::Auto).unwrap();
    schema.add_text("title", 1.0).unwrap();
    engine.create_index(schema).await.unwrap();
    for idx in 0..32_u64 {
      engine
        .add_document(
          "idx",
          Document::new_raw(idx, format!("doc:{idx}").into_bytes()).text("title", "hello world"),
        )
        .await
        .unwrap();
    }
  });

  let mut meter = CpuMeter::with_clock::<StepClock>(NonZeroU32::new(1));
  let err =
    block_on(meter.track(async { engine.ft_search("idx", "*", &[], &ParamBag::new()).await }))
      .unwrap()
      .unwrap_err();
  assert!(matches!(err, Error::Base(BaseError::CpuLimit)), "{err:?}");
  assert!(meter.used_ns() >= 1_000_000);
}
