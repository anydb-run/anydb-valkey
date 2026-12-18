//! Valkey server fixtures driven by the deterministic hio runtime.
pub mod batch;
pub mod change;
pub mod cluster;
pub mod command;
pub mod peer;
pub mod proxy;
pub mod snapshot;

use core::future::Future;

use hio::MockRuntime;

/// Drives one future on the deterministic runtime.
///
/// The runtime owns the simulated clock and driver, so a future awaiting a
/// store read or a timer makes progress instead of being repolled in a busy
/// loop with a no-op waker.
pub fn block_on<F: Future>(fut: F) -> F::Output {
  MockRuntime::new()
    .expect("deterministic runtime")
    .block_on(fut)
}
