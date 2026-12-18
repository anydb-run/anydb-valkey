//! Idle slot layout bounds.

use core::mem::size_of;

use anydb_valkey_server::ValkeyIdle;

/// The driver parks one idle socket per `IdleParkReq`, so the slot size stays
/// inside the idle overlay budget; the crate also carries the same bound as a
/// compile-time assertion.
#[test]
fn idle_slot_stays_inside_the_driver_budget() {
  const _: () = assert!(size_of::<ValkeyIdle>() <= 112);
  assert!(size_of::<ValkeyIdle>() <= 112);
}
