//! Snapshot row model layout guarantees.

use core::mem::size_of;

use anydb_valkey_repl::SnapshotValue;

#[test]
fn heavy_stream_body_is_boxed() {
  // A `Vec` payload already occupies 24 bytes, so boxing the stream body
  // keeps the whole enum within one cache-line sized value.
  assert!(size_of::<SnapshotValue>() <= 32);
}
