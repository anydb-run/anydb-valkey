//! Epoch-fenced `SYS_GC_LEASE` guard and durable lock-resolution progress
//! store for the Valkey keyspace.

use std::time::Instant;

use anydb_base::{TimeoutBudget, tso_physical_ms};
use anydb_catalog::{
  GcLease, SYS_GC_LEASE, commit_mutation_li_at, gc_lease_key, table_prefix_with,
};
use anydb_kv::{
  ConfirmedEnd, GcLeaseGuard, GcLeaseStamp, GcLockMetric, GcLockProgress, GcLockProof, GcLockStore,
  GetReq, KvClient, KvError, KvResult, MutationEntry, ReadMode,
};

const GC_LOCK_PROGRESS_ROW_TAG: u8 = b'p';
const GC_LOCK_PROOF_ROW_TAG: u8 = b'c';
const STATE_CODEC_VERSION: u8 = 1;
const INTERNAL_VALKEY_GC_SOURCE: &str = "internal_valkey_gc";

/// Catalog key storing lock-resolution progress for `keyspace_id`.
#[must_use]
pub(crate) fn valkey_gc_lock_progress_key(keyspace_id: u32) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_GC_LEASE, 1 + 4);
  out.push(GC_LOCK_PROGRESS_ROW_TAG);
  out.extend_from_slice(&keyspace_id.to_be_bytes());
  out
}

/// Catalog key storing lock-resolution completion proof for `keyspace_id`.
#[must_use]
pub(crate) fn valkey_gc_lock_proof_key(keyspace_id: u32) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_GC_LEASE, 1 + 4);
  out.push(GC_LOCK_PROOF_ROW_TAG);
  out.extend_from_slice(&keyspace_id.to_be_bytes());
  out
}

/// Verifies `SYS_GC_LEASE` ownership and liveness through the control plane.
pub(crate) struct ValkeyGcLeaseGuard<'a, B: KvClient> {
  control: &'a B,
}

impl<'a, B: KvClient> ValkeyGcLeaseGuard<'a, B> {
  pub(crate) const fn new(control: &'a B) -> Self {
    Self { control }
  }
}

impl<B: KvClient> GcLeaseGuard for ValkeyGcLeaseGuard<'_, B> {
  async fn verify_lease(&self, stamp: GcLeaseStamp, budget: TimeoutBudget) -> KvResult<bool> {
    if stamp.lease_epoch == 0 {
      return Ok(false);
    }
    let now_ts = self.control.tso().await?;
    let now_ms = tso_physical_ms(now_ts);
    let lease_key = gc_lease_key(stamp.keyspace_id);
    let raw = self
      .control
      .get(GetReq {
        key_li: vec![lease_key],
        ts: now_ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some(INTERNAL_VALKEY_GC_SOURCE.into()),
      })
      .await?
      .into_iter()
      .next()
      .flatten();
    match raw {
      Some(bytes) => {
        let lease =
          GcLease::decode(&bytes).map_err(|_| KvError::RegionError("corrupt SYS_GC_LEASE row"))?;
        Ok(
          lease.is_live(now_ms)
            && lease.lease_epoch == stamp.lease_epoch
            && lease.owner_id.get() == stamp.owner_id,
        )
      }
      None => Ok(false),
    }
  }
}

/// Durable epoch-fenced store persisting Valkey lock progress and proofs in `SYS_GC_LEASE`.
pub(crate) struct ValkeyGcLockStore<'a, B: KvClient> {
  control: &'a B,
  budget: TimeoutBudget,
}

impl<'a, B: KvClient> ValkeyGcLockStore<'a, B> {
  pub(crate) const fn new(control: &'a B, budget: TimeoutBudget) -> Self {
    Self { control, budget }
  }

  async fn read_latest(&self, key: &[u8]) -> KvResult<Option<Vec<u8>>> {
    let ts = self.control.tso().await?;
    Ok(
      self
        .control
        .get(GetReq {
          key_li: vec![key.to_vec()],
          ts,
          mode: ReadMode::Leader,
          budget: self.budget,
          now: Instant::now(),
          request_source: Some(INTERNAL_VALKEY_GC_SOURCE.into()),
        })
        .await?
        .into_iter()
        .next()
        .flatten(),
    )
  }

  async fn save_fenced(
    &self,
    key: &[u8],
    keyspace_id: u32,
    lease_epoch: u64,
    owner_id: [u8; 16],
    encoded: Vec<u8>,
  ) -> KvResult<()> {
    if lease_epoch == 0 {
      return Err(KvError::RegionError("gc lease epoch must be positive"));
    }
    let lease_key = gc_lease_key(keyspace_id);
    let start_ts = self.control.tso().await?;
    let now_ms = tso_physical_ms(start_ts);
    let mut val_li = self
      .control
      .get(GetReq {
        key_li: vec![lease_key.clone(), key.to_vec()],
        ts: start_ts,
        mode: ReadMode::Leader,
        budget: self.budget,
        now: Instant::now(),
        request_source: Some(INTERNAL_VALKEY_GC_SOURCE.into()),
      })
      .await?
      .into_iter();
    let lease_raw = val_li.next().flatten();
    let prev_raw = val_li.next().flatten();

    let Some(raw) = lease_raw else {
      return Err(KvError::RegionError("missing SYS_GC_LEASE row"));
    };
    let lease =
      GcLease::decode(&raw).map_err(|_| KvError::RegionError("corrupt SYS_GC_LEASE row"))?;
    if !lease.is_live(now_ms)
      || lease.lease_epoch != lease_epoch
      || lease.owner_id.get() != owner_id
    {
      return Err(KvError::RegionError("stale or expired SYS_GC_LEASE"));
    }

    if let Some(raw) = prev_raw {
      let prev = decode_progress(&raw)?;
      if prev.lease_epoch > lease_epoch {
        return Err(KvError::RegionError("stale gc lock state epoch"));
      }
    }

    let mutation_li = vec![
      MutationEntry::put(key, &encoded),
      MutationEntry::lock(&lease_key),
    ];
    commit_mutation_li_at(
      self.control,
      start_ts,
      mutation_li,
      key,
      self.budget,
      INTERNAL_VALKEY_GC_SOURCE,
    )
    .await?;
    Ok(())
  }
}

impl<B: KvClient> GcLockStore for ValkeyGcLockStore<'_, B> {
  async fn load_progress(&self, keyspace_id: u32) -> KvResult<Option<GcLockProgress>> {
    let raw = self
      .read_latest(&valkey_gc_lock_progress_key(keyspace_id))
      .await?;
    raw.map(|bytes| decode_progress(&bytes)).transpose()
  }

  async fn save_progress(&self, progress: &GcLockProgress) -> KvResult<()> {
    let key = valkey_gc_lock_progress_key(progress.keyspace_id);
    let encoded = encode_progress(progress)?;
    self
      .save_fenced(
        &key,
        progress.keyspace_id,
        progress.lease_epoch,
        progress.owner_id,
        encoded,
      )
      .await
  }

  async fn save_proof(&self, proof: &GcLockProof) -> KvResult<()> {
    if !proof.is_complete() {
      return Err(KvError::RegionError("incomplete gc lock proof rejected"));
    }
    let key = valkey_gc_lock_proof_key(proof.keyspace_id);
    let encoded = encode_proof(proof)?;
    self
      .save_fenced(
        &key,
        proof.keyspace_id,
        proof.lease_epoch,
        proof.owner_id,
        encoded,
      )
      .await
  }

  async fn load_proof(&self, keyspace_id: u32) -> KvResult<Option<GcLockProof>> {
    let raw = self
      .read_latest(&valkey_gc_lock_proof_key(keyspace_id))
      .await?;
    raw.map(|bytes| decode_proof(&bytes)).transpose()
  }
}

fn push_bytes(out: &mut Vec<u8>, slice: &[u8]) -> KvResult<()> {
  let len = u32::try_from(slice.len())
    .map_err(|_| KvError::RegionError("gc lock range bound exceeds u32"))?;
  out.extend_from_slice(&len.to_be_bytes());
  out.extend_from_slice(slice);
  Ok(())
}

fn push_usize_u64(out: &mut Vec<u8>, value: usize) {
  let raw = u64::try_from(value).unwrap_or(u64::MAX);
  out.extend_from_slice(&raw.to_be_bytes());
}

fn encode_progress(progress: &GcLockProgress) -> KvResult<Vec<u8>> {
  let mut out = Vec::with_capacity(
    1 + 4 + 8 + 16 + 8 + 8 + 8 + progress.range_start.len() + progress.range_end.len() + 48,
  );
  out.push(STATE_CODEC_VERSION);
  out.extend_from_slice(&progress.keyspace_id.to_be_bytes());
  out.extend_from_slice(&progress.lease_epoch.to_be_bytes());
  out.extend_from_slice(&progress.owner_id);
  out.extend_from_slice(&progress.txn_safe_point.to_be_bytes());
  out.extend_from_slice(&progress.max_version.to_be_bytes());
  push_bytes(&mut out, &progress.range_start)?;
  push_bytes(&mut out, &progress.range_end)?;
  match &progress.confirmed_end {
    ConfirmedEnd::Empty => out.push(0),
    ConfirmedEnd::Key(key) => {
      out.push(1);
      push_bytes(&mut out, key)?;
    }
    ConfirmedEnd::Complete => out.push(2),
  }
  push_usize_u64(&mut out, progress.metric.scanned_region_cnt);
  push_usize_u64(&mut out, progress.metric.rpc_round_cnt);
  push_usize_u64(&mut out, progress.metric.resolved_lock_cnt);
  push_usize_u64(&mut out, progress.metric.peak_batch_byte);
  push_usize_u64(&mut out, progress.metric.peak_batch_lock_cnt);
  Ok(out)
}

fn encode_proof(proof: &GcLockProof) -> KvResult<Vec<u8>> {
  encode_progress(&GcLockProgress {
    keyspace_id: proof.keyspace_id,
    lease_epoch: proof.lease_epoch,
    owner_id: proof.owner_id,
    txn_safe_point: proof.txn_safe_point,
    max_version: proof.max_version,
    range_start: proof.range_start.clone(),
    range_end: proof.range_end.clone(),
    confirmed_end: proof.confirmed_end.clone(),
    metric: proof.metric,
  })
}

struct Cursor<'a> {
  raw: &'a [u8],
}

impl<'a> Cursor<'a> {
  fn take(&mut self, n: usize) -> KvResult<&'a [u8]> {
    if self.raw.len() < n {
      return Err(KvError::RegionError("corrupt gc lock state"));
    }
    let (head, tail) = self.raw.split_at(n);
    self.raw = tail;
    Ok(head)
  }

  fn u8(&mut self) -> KvResult<u8> {
    Ok(self.take(1)?[0])
  }

  fn u32(&mut self) -> KvResult<u32> {
    let raw = self.take(4)?;
    Ok(u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]))
  }

  fn u64(&mut self) -> KvResult<u64> {
    let raw = self.take(8)?;
    Ok(u64::from_be_bytes([
      raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
    ]))
  }

  fn usize(&mut self) -> KvResult<usize> {
    let val = self.u64()?;
    Ok(usize::try_from(val).unwrap_or(usize::MAX))
  }

  fn bytes(&mut self) -> KvResult<Vec<u8>> {
    let len = usize::try_from(self.u32()?).unwrap_or(usize::MAX);
    Ok(self.take(len)?.to_vec())
  }
}

fn decode_progress(raw: &[u8]) -> KvResult<GcLockProgress> {
  let mut c = Cursor { raw };
  if c.u8()? != STATE_CODEC_VERSION {
    return Err(KvError::RegionError("unsupported gc lock state version"));
  }
  let keyspace_id = c.u32()?;
  let lease_epoch = c.u64()?;
  let owner_slice = c.take(16)?;
  let mut owner_id = [0_u8; 16];
  owner_id.copy_from_slice(owner_slice);
  let txn_safe_point = c.u64()?;
  let max_version = c.u64()?;
  let range_start = c.bytes()?;
  let range_end = c.bytes()?;
  let confirmed_end = match c.u8()? {
    0 => ConfirmedEnd::Empty,
    1 => ConfirmedEnd::Key(c.bytes()?),
    2 => ConfirmedEnd::Complete,
    _ => return Err(KvError::RegionError("corrupt gc lock confirmed_end")),
  };
  let metric = GcLockMetric {
    scanned_region_cnt: c.usize()?,
    rpc_round_cnt: c.usize()?,
    resolved_lock_cnt: c.usize()?,
    peak_batch_byte: c.usize()?,
    peak_batch_lock_cnt: c.usize()?,
  };
  if !c.raw.is_empty() {
    return Err(KvError::RegionError("trailing bytes in gc lock state"));
  }
  Ok(GcLockProgress {
    keyspace_id,
    lease_epoch,
    owner_id,
    txn_safe_point,
    max_version,
    range_start,
    range_end,
    confirmed_end,
    metric,
  })
}

fn decode_proof(raw: &[u8]) -> KvResult<GcLockProof> {
  let p = decode_progress(raw)?;
  let proof = GcLockProof {
    keyspace_id: p.keyspace_id,
    lease_epoch: p.lease_epoch,
    owner_id: p.owner_id,
    txn_safe_point: p.txn_safe_point,
    max_version: p.max_version,
    range_start: p.range_start,
    range_end: p.range_end,
    confirmed_end: p.confirmed_end,
    metric: p.metric,
  };
  if !proof.is_complete() {
    return Err(KvError::RegionError("corrupt incomplete gc lock proof"));
  }
  Ok(proof)
}
