//! Exact storage transition channel from Valkey workers to the usage collector.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_base::{EngineKind, UserId};
use anydb_usage::{
  HOUR_MS, StorageBatch, StorageGapKind, StorageObject, StorageTransition, UsageOwner,
};
use anydb_valkey_store::{StorageOwnerByte, ValkeyStorageTransition};
use hio::chan::{MAsyncRx, MAsyncTx, TrySendErr, mpmc};

/// One committed batch of exact object transitions sent to the Infra core.
pub type StorageTransitionBatch = Vec<StorageTransition>;
/// Worker endpoint of the exact storage transition ring.
pub type StorageTransitionTx = MAsyncTx<mpmc::Ring<StorageTransitionBatch>>;
/// Infra endpoint of the exact storage transition ring.
pub type StorageTransitionRx = MAsyncRx<mpmc::Ring<StorageTransitionBatch>>;

/// Creates one bounded worker-to-Infra exact storage transition ring.
#[must_use]
pub fn storage_transition_channel(cap: usize) -> (StorageTransitionTx, StorageTransitionRx) {
  mpmc::bounded_async(cap.max(1))
}

/// Converts one Valkey store transition into the shared usage representation.
#[must_use]
pub fn convert_valkey_transition(item: &ValkeyStorageTransition) -> StorageTransition {
  let convert = |object: StorageOwnerByte| StorageObject {
    owner: UsageOwner {
      org_id: item.org_id,
      engine: EngineKind::Valkey,
      db_id: item.db_id,
      user_id: object.owner.filter(|&id| id != 0).map(UserId::new),
    },
    byte: object.byte,
  };
  StorageTransition {
    at_ms: item.at_ms,
    before: item.before.map(convert),
    after: item.after.map(convert),
  }
}

/// Converts every non-empty store transition in `transition_li`.
#[must_use]
pub fn convert_valkey_transition_li(
  transition_li: &[ValkeyStorageTransition],
) -> Vec<StorageTransition> {
  transition_li
    .iter()
    .map(convert_valkey_transition)
    .filter(|transition| transition.before != transition.after)
    .collect()
}

/// Submits one converted batch to the ring, parking it when the ring is full
/// or not installed yet.
pub(crate) fn submit_storage_transition_batch(
  pending_li: &Rc<RefCell<Vec<StorageTransition>>>,
  tx_slot: &Rc<RefCell<Option<StorageTransitionTx>>>,
  batch: StorageTransitionBatch,
) {
  if batch.is_empty() {
    return;
  }
  let Some(tx) = tx_slot.borrow().clone() else {
    let mut pending = pending_li.borrow_mut();
    pending.splice(0..0, batch);
    return;
  };
  if let Err(err) = tx.try_send(batch) {
    let rejected = match err {
      TrySendErr::Full(batch) | TrySendErr::Closed(batch) => batch,
    };
    let mut pending = pending_li.borrow_mut();
    pending.splice(0..0, rejected);
  }
}

/// Drains committed batches from one ring into the exact storage batch.
pub fn drain_storage_transition_rx(rx: &mut StorageTransitionRx, batch: &mut StorageBatch) {
  while let Ok(transition_li) = rx.try_recv() {
    for transition in transition_li {
      if batch.record(transition).is_ok() {
        continue;
      }
      log::warn!("anydb: exact valkey storage transition rejected");
      if let Some(object) = transition.before.or(transition.after) {
        let _ = batch.record_gap(
          object.owner,
          transition.at_ms / HOUR_MS,
          StorageGapKind::Rejected,
        );
      }
    }
  }
}
