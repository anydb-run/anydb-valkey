//! Inbound PSYNC2 applier and replication identity.
//!
//! [`ValkeyReplSource`] owns the real [`ValkeyStore`] that receives every
//! inbound CDC batch. Each batch commits as one transaction whose
//! `txn_source` is [`REPL_SOURCE_TAG`], so a downstream change stream can drop
//! the write and two-way replication can never echo.

use core::result::Result as CoreResult;

use anydb_base::{EngineKind, Error, OrgId, Tso, cpu};
use anydb_cdc::PipelineCfg;
use anydb_engine_spi::{
  CdcOrigin, ChangeOp, LogicalBatch, LogicalMutation, ReplSourceSpi, ReplicaTag,
};
use anydb_kv::{KvClient, MutationEntry, TiKvClient};
use anydb_valkey_store::{PhysDb, SubTag, ValkeyKeyspace, ValkeyStore, sub_key};
use hio_sync::AbortToken;

use crate::error::{Error as ReplError, Result};

/// Width of a Valkey replication identifier.
pub const REPL_ID_LEN: usize = 40;
/// Fixed TiKV `txn_source` low byte of every inbound Valkey replication write.
pub const REPL_SOURCE_TAG: u8 = ReplicaTag::MIN.get();

/// Durable Valkey `(replid, offset)` checkpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplPos {
  /// Replication identifier.
  pub repl_id: [u8; REPL_ID_LEN],
  /// Stream offset inside the identifier.
  pub offset: u64,
}

impl Default for ReplPos {
  #[inline]
  fn default() -> Self {
    Self {
      repl_id: [0; REPL_ID_LEN],
      offset: 0,
    }
  }
}

impl ReplPos {
  /// Builds one checkpoint.
  #[inline]
  #[must_use]
  pub const fn new(repl_id: [u8; REPL_ID_LEN], offset: u64) -> Self {
    Self { repl_id, offset }
  }

  /// Validates and builds a checkpoint from a 40-byte hexadecimal replication id.
  pub fn parse(repl_id: &[u8], offset: u64) -> Result<Self> {
    let arr: [u8; REPL_ID_LEN] = repl_id.try_into().map_err(|_| ReplError::ReplId)?;
    if !arr.iter().all(u8::is_ascii_hexdigit) {
      return Err(ReplError::ReplId);
    }
    Ok(Self::new(arr, offset))
  }
}

/// Anti-loop tag written by Valkey inbound replication.
///
/// [`REPL_SOURCE_TAG`] is the smallest valid tag, so the constant constructor
/// [`ReplicaTag::MIN`] needs no runtime validation.
#[inline]
#[must_use]
pub const fn source_tag() -> ReplicaTag {
  ReplicaTag::MIN
}

/// Inbound Valkey replication applier over one physical store.
///
/// The store is rebound to [`REPL_SOURCE_TAG`] by [`Self::new`], so every
/// commit it performs carries the anti-loop marker regardless of how the
/// caller built the store.
pub struct ValkeyReplSource<B: KvClient = TiKvClient> {
  store: ValkeyStore<B>,
  checkpoint: ReplPos,
}

impl<B: KvClient> ValkeyReplSource<B> {
  /// Builds an applier starting at `checkpoint` over `store`.
  #[must_use]
  pub fn new(store: ValkeyStore<B>, checkpoint: ReplPos) -> Self {
    Self {
      store: store.with_txn_source(u64::from(REPL_SOURCE_TAG)),
      checkpoint,
    }
  }

  /// Physical store receiving inbound batches.
  #[inline]
  #[must_use]
  pub const fn store(&self) -> &ValkeyStore<B> {
    &self.store
  }
}

impl<B: KvClient> ReplSourceSpi for ValkeyReplSource<B> {
  const ENGINE: EngineKind = EngineKind::Valkey;
  type Batch<'b> = LogicalBatch<'b>;
  type Checkpoint = ReplPos;

  fn txn_source_tag(&self) -> ReplicaTag {
    source_tag()
  }

  async fn apply_batch<'b>(
    &mut self,
    batch: &'b Self::Batch<'b>,
    abort: &'b AbortToken,
  ) -> CoreResult<Self::Checkpoint, Error> {
    cpu::checkpoint()?;
    abort.check().map_err(|_| Error::Canceled)?;
    if batch.engine != EngineKind::Valkey {
      return Err(Error::Scope("inbound batch belongs to another engine"));
    }
    // Every upstream write must carry this applier's anti-loop tag. A local
    // origin here would be replayed by the outbound CDC feed and echo back to
    // the primary, so the batch is rejected instead of applied untagged.
    let tagged = CdcOrigin::Replica(self.txn_source_tag());
    if batch
      .mutation_li
      .iter()
      .any(|mutation| mutation.origin != tagged)
    {
      return Err(Error::Scope(
        "inbound valkey batch is missing its replica anti-loop tag",
      ));
    }
    let mutation_li = physical_mutation_li(batch.mutation_li)?;
    if !mutation_li.is_empty() {
      let txn = self.store.begin_txn().await.map_err(ReplError::from)?;
      self
        .store
        .finish_txn(txn, mutation_li)
        .await
        .map_err(ReplError::from)?;
    }
    // Only a durable commit advances the checkpoint, so a failed write never
    // reports a position the local store has not reached.
    self.checkpoint.offset = self.checkpoint.offset.max(batch.resolved_ts.get());
    Ok(self.checkpoint)
  }

  fn checkpoint(&self) -> Self::Checkpoint {
    self.checkpoint
  }
}

/// Projects one logical batch onto physical TiKV mutations.
fn physical_mutation_li(mutation_li: &[LogicalMutation<'_>]) -> Result<Vec<MutationEntry>> {
  let mut out = Vec::with_capacity(mutation_li.len());
  for mutation in mutation_li {
    cpu::checkpoint()?;
    match mutation.op() {
      ChangeOp::Put => {
        let value = mutation.value().ok_or(ReplError::Corrupt)?;
        out.push(MutationEntry::put(mutation.key, value));
      }
      ChangeOp::Delete => out.push(MutationEntry::delete(mutation.key)),
    }
  }
  Ok(out)
}

/// CDC configuration for the Valkey engine keyspace.
#[inline]
#[must_use]
pub const fn pipeline_cfg(start_ts: Tso) -> PipelineCfg {
  PipelineCfg::new(EngineKind::Valkey, start_ts)
}

/// Replay log row key of one checkpoint inside the Valkey keyspace.
#[must_use]
pub fn replay_key(
  keyspace: &ValkeyKeyspace,
  org_id: OrgId,
  phys_db: PhysDb,
  pos: ReplPos,
) -> Vec<u8> {
  let mut payload = Vec::with_capacity(REPL_ID_LEN + 8);
  payload.extend_from_slice(&pos.repl_id);
  payload.extend_from_slice(&pos.offset.to_be_bytes());
  keyspace.pack(&sub_key(org_id, phys_db, 0, SubTag::Group, &payload))
}
