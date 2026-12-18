//! Single-snapshot batched point reads (`GET`, `EXISTS`, `TTL`, `PTTL`, `HGET`,
//! `STRLEN`, `HEXISTS`, `HLEN`, `SISMEMBER`, `SCARD`, `ZSCORE`, `ZCARD`).

use anydb_kv::KvClient;
use ihash::{HashMap, HashMapExt};

use crate::{
  Error, Result, ValkeyStore, ValkeyType,
  hash::{
    hash_check_meta, hash_inline_decode, hash_inline_has, hash_inline_live, hash_is_inline,
    hash_live, hash_row_decode, hash_row_live,
  },
  key::{STRING_CHUNK_BYTES, chunk_key},
  meta::STRING_ENC_CHUNKED,
  set::{set_check_meta, set_inline_contains, set_is_inline},
  string::string_len_of,
  zset::{zset_check_meta, zset_inline_score, zset_is_inline, zset_score_decode},
};

/// One read operation inside a pipelined read batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatchReadCmd<'a> {
  /// `GET key`.
  Get {
    /// Target key.
    key: &'a [u8],
  },
  /// `EXISTS key`.
  Exists {
    /// Target key.
    key: &'a [u8],
  },
  /// `TTL key`.
  Ttl {
    /// Target key.
    key: &'a [u8],
  },
  /// `PTTL key`.
  Pttl {
    /// Target key.
    key: &'a [u8],
  },
  /// `HGET key field`.
  Hget {
    /// Target hash key.
    key: &'a [u8],
    /// Target hash field.
    field: &'a [u8],
  },
  /// `STRLEN key`.
  Strlen {
    /// Target key.
    key: &'a [u8],
  },
  /// `HEXISTS key field`.
  Hexists {
    /// Target hash key.
    key: &'a [u8],
    /// Target hash field.
    field: &'a [u8],
  },
  /// `HLEN key`.
  Hlen {
    /// Target hash key.
    key: &'a [u8],
  },
  /// `SISMEMBER key member`.
  Sismember {
    /// Target set key.
    key: &'a [u8],
    /// Target set member.
    member: &'a [u8],
  },
  /// `SCARD key`.
  Scard {
    /// Target set key.
    key: &'a [u8],
  },
  /// `ZSCORE key member`.
  Zscore {
    /// Target sorted-set key.
    key: &'a [u8],
    /// Target sorted-set member.
    member: &'a [u8],
  },
  /// `ZCARD key`.
  Zcard {
    /// Target sorted-set key.
    key: &'a [u8],
  },
}

impl<'a> BatchReadCmd<'a> {
  /// Primary key read by this operation.
  #[inline]
  #[must_use]
  pub const fn key(&self) -> &'a [u8] {
    match *self {
      Self::Get { key }
      | Self::Exists { key }
      | Self::Ttl { key }
      | Self::Pttl { key }
      | Self::Hget { key, .. }
      | Self::Strlen { key }
      | Self::Hexists { key, .. }
      | Self::Hlen { key }
      | Self::Sismember { key, .. }
      | Self::Scard { key }
      | Self::Zscore { key, .. }
      | Self::Zcard { key } => key,
    }
  }
}

/// Typed reply of one [`BatchReadCmd`] inside a pipelined read batch.
#[derive(Debug, Clone, PartialEq)]
pub enum BatchReadVal {
  /// Bulk string or nil (`GET`, `HGET`).
  Bulk(Option<Vec<u8>>),
  /// Signed integer (`EXISTS`, `TTL`, `PTTL`, `STRLEN`, `HEXISTS`, `HLEN`,
  /// `SISMEMBER`, `SCARD`, `ZCARD`).
  Int(i64),
  /// Floating-point score (`ZSCORE`), `None` when the member is missing.
  Float(Option<f64>),
}

/// Deferred chunked-string assembly plan.
struct ChunkPlan {
  out_idx: usize,
  slot_li: Vec<usize>,
  len: usize,
}

/// Deferred external-hash field read plan.
struct HgetPlan {
  out_idx: usize,
  slot: usize,
}

/// Deferred external-hash membership plan.
struct HexistsPlan {
  out_idx: usize,
  slot: usize,
}

/// Deferred external-set membership plan.
struct SismemberPlan {
  out_idx: usize,
  slot: usize,
}

/// Deferred external-sorted-set score plan.
struct ZscorePlan {
  out_idx: usize,
  slot: usize,
}

fn intern_extra_key(
  extra_key_li: &mut Vec<Vec<u8>>,
  extra_idx_map: &mut HashMap<Vec<u8>, usize>,
  key: Vec<u8>,
) -> usize {
  if let Some(&slot) = extra_idx_map.get(&key) {
    return slot;
  }
  let slot = extra_key_li.len();
  extra_idx_map.insert(key.clone(), slot);
  extra_key_li.push(key);
  slot
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Executes a heterogeneous batch of point-read commands over one snapshot.
  ///
  /// Metadata rows for all unique keys are fetched in a single `view_get_li`
  /// round trip. Any chunked string rows and external hash field rows are
  /// batched into one second round trip. Expired keys discovered during the
  /// load are deferred to the background GC queue.
  pub async fn read_batch_typed(
    &self,
    cmd_li: &[BatchReadCmd<'_>],
  ) -> Result<Vec<Result<BatchReadVal>>> {
    if cmd_li.is_empty() {
      return Ok(Vec::new());
    }
    let key_li: Vec<Vec<u8>> = cmd_li.iter().map(|cmd| cmd.key().to_vec()).collect();

    let view = self.point_view().await?;
    let ((meta_li, expired_li), now_ms) = self.load_meta_view_with_now(&view, &key_li).await?;

    let mut out: Vec<Result<BatchReadVal>> = Vec::with_capacity(cmd_li.len());
    let mut extra_key_li: Vec<Vec<u8>> = Vec::new();
    let mut extra_idx_map: HashMap<Vec<u8>, usize> = HashMap::new();
    let mut chunk_plan_li: Vec<ChunkPlan> = Vec::new();
    let mut hget_plan_li: Vec<HgetPlan> = Vec::new();
    let mut hexists_plan_li: Vec<HexistsPlan> = Vec::new();
    let mut sismember_plan_li: Vec<SismemberPlan> = Vec::new();
    let mut zscore_plan_li: Vec<ZscorePlan> = Vec::new();

    for (out_idx, (cmd, meta_opt)) in cmd_li.iter().zip(meta_li.iter()).enumerate() {
      let meta_opt = meta_opt.as_ref();
      match *cmd {
        BatchReadCmd::Exists { .. } => {
          out.push(Ok(BatchReadVal::Int(i64::from(meta_opt.is_some()))));
        }
        BatchReadCmd::Ttl { .. } | BatchReadCmd::Pttl { .. } => {
          let is_pttl = matches!(cmd, BatchReadCmd::Pttl { .. });
          let val = match meta_opt {
            None => -2,
            Some(meta) if meta.expire_at_ms == 0 => -1,
            Some(meta) => {
              let remaining = meta.expire_at_ms.saturating_sub(now_ms);
              let pttl = i64::try_from(remaining).unwrap_or(i64::MAX);
              if is_pttl {
                pttl
              } else {
                pttl.saturating_add(500) / 1000
              }
            }
          };
          out.push(Ok(BatchReadVal::Int(val)));
        }
        BatchReadCmd::Get { .. } => {
          let Some(meta) = meta_opt else {
            out.push(Ok(BatchReadVal::Bulk(None)));
            continue;
          };
          if meta.kind != ValkeyType::String {
            out.push(Err(Error::WrongType));
            continue;
          }
          if meta.encoding_tag() == STRING_ENC_CHUNKED {
            let len = usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?;
            if len == 0 {
              out.push(Err(Error::CorruptMeta));
              continue;
            }
            let total = len.div_ceil(STRING_CHUNK_BYTES);
            let mut slot_li = Vec::with_capacity(total);
            for chunk_idx in 0..total {
              let idx = u32::try_from(chunk_idx).map_err(|_| Error::TooLarge)?;
              let raw_key = chunk_key(self.org_id, self.phys_db.get(), meta.version, idx);
              let slot = intern_extra_key(&mut extra_key_li, &mut extra_idx_map, raw_key);
              slot_li.push(slot);
            }
            chunk_plan_li.push(ChunkPlan {
              out_idx,
              slot_li,
              len,
            });
            out.push(Ok(BatchReadVal::Bulk(None)));
          } else {
            out.push(Ok(BatchReadVal::Bulk(Some(
              self.read_value_view(&view, meta).await?,
            ))));
          }
        }
        BatchReadCmd::Hget { field, .. } => {
          let Some(meta) = meta_opt else {
            out.push(Ok(BatchReadVal::Bulk(None)));
            continue;
          };
          if let Err(err) = hash_check_meta(meta) {
            out.push(Err(err));
            continue;
          }
          if hash_is_inline(meta) {
            let (field_li, _) = hash_inline_live(hash_inline_decode(&meta.ext_header)?, now_ms);
            let found = field_li
              .into_iter()
              .find(|item| item.field.as_slice() == field)
              .map(|item| item.value);
            out.push(Ok(BatchReadVal::Bulk(found)));
          } else {
            let row_key = self.hash_field_key_of(meta.version, field);
            let slot = intern_extra_key(&mut extra_key_li, &mut extra_idx_map, row_key);
            hget_plan_li.push(HgetPlan { out_idx, slot });
            out.push(Ok(BatchReadVal::Bulk(None)));
          }
        }
        BatchReadCmd::Strlen { .. } => {
          let len = match meta_opt {
            None => 0,
            Some(meta) => match string_len_of(meta) {
              Ok(len) => i64::try_from(len).unwrap_or(i64::MAX),
              Err(err) => {
                out.push(Err(err));
                continue;
              }
            },
          };
          out.push(Ok(BatchReadVal::Int(len)));
        }
        BatchReadCmd::Hexists { field, .. } => {
          let Some(meta) = meta_opt else {
            out.push(Ok(BatchReadVal::Int(0)));
            continue;
          };
          if let Err(err) = hash_check_meta(meta) {
            out.push(Err(err));
            continue;
          }
          if hash_is_inline(meta) {
            match hash_inline_has(meta, field, now_ms) {
              Ok(found) => out.push(Ok(BatchReadVal::Int(i64::from(found)))),
              Err(err) => out.push(Err(err)),
            }
          } else {
            let row_key = self.hash_field_key_of(meta.version, field);
            let slot = intern_extra_key(&mut extra_key_li, &mut extra_idx_map, row_key);
            hexists_plan_li.push(HexistsPlan { out_idx, slot });
            out.push(Ok(BatchReadVal::Int(0)));
          }
        }
        BatchReadCmd::Hlen { .. } => {
          let Some(meta) = meta_opt else {
            out.push(Ok(BatchReadVal::Int(0)));
            continue;
          };
          match self.hlen_view(&view, meta, now_ms).await {
            Ok(cnt) => out.push(Ok(BatchReadVal::Int(
              i64::try_from(cnt).unwrap_or(i64::MAX),
            ))),
            Err(err) => out.push(Err(err)),
          }
        }
        BatchReadCmd::Sismember { member, .. } => {
          let Some(meta) = meta_opt else {
            out.push(Ok(BatchReadVal::Int(0)));
            continue;
          };
          if let Err(err) = set_check_meta(meta) {
            out.push(Err(err));
            continue;
          }
          if set_is_inline(meta) {
            match set_inline_contains(meta, member) {
              Ok(found) => out.push(Ok(BatchReadVal::Int(i64::from(found)))),
              Err(err) => out.push(Err(err)),
            }
          } else {
            let row_key = self.set_data_key_of(meta.version, member);
            let slot = intern_extra_key(&mut extra_key_li, &mut extra_idx_map, row_key);
            sismember_plan_li.push(SismemberPlan { out_idx, slot });
            out.push(Ok(BatchReadVal::Int(0)));
          }
        }
        BatchReadCmd::Scard { .. } => {
          let Some(meta) = meta_opt else {
            out.push(Ok(BatchReadVal::Int(0)));
            continue;
          };
          if let Err(err) = set_check_meta(meta) {
            out.push(Err(err));
            continue;
          }
          match self.set_card_view(&view, meta).await {
            Ok(cnt) => out.push(Ok(BatchReadVal::Int(
              i64::try_from(cnt).unwrap_or(i64::MAX),
            ))),
            Err(err) => out.push(Err(err)),
          }
        }
        BatchReadCmd::Zscore { member, .. } => {
          let Some(meta) = meta_opt else {
            out.push(Ok(BatchReadVal::Float(None)));
            continue;
          };
          if let Err(err) = zset_check_meta(meta) {
            out.push(Err(err));
            continue;
          }
          if zset_is_inline(meta) {
            match zset_inline_score(meta, member) {
              Ok(score) => out.push(Ok(BatchReadVal::Float(score))),
              Err(err) => out.push(Err(err)),
            }
          } else {
            let row_key = self.zset_data_key_of(meta.version, member);
            let slot = intern_extra_key(&mut extra_key_li, &mut extra_idx_map, row_key);
            zscore_plan_li.push(ZscorePlan { out_idx, slot });
            out.push(Ok(BatchReadVal::Float(None)));
          }
        }
        BatchReadCmd::Zcard { .. } => {
          let Some(meta) = meta_opt else {
            out.push(Ok(BatchReadVal::Int(0)));
            continue;
          };
          if let Err(err) = zset_check_meta(meta) {
            out.push(Err(err));
            continue;
          }
          match self.zset_card_view(&view, meta).await {
            Ok(cnt) => out.push(Ok(BatchReadVal::Int(
              i64::try_from(cnt).unwrap_or(i64::MAX),
            ))),
            Err(err) => out.push(Err(err)),
          }
        }
      }
    }

    if !extra_key_li.is_empty() {
      let extra_val_li = self.view_get_li(&view, extra_key_li).await?;
      for plan in chunk_plan_li {
        let total = plan.slot_li.len();
        let mut value = Vec::with_capacity(plan.len);
        let mut chunk_err = None;
        for (chunk_idx, slot) in plan.slot_li.into_iter().enumerate() {
          let expected = if chunk_idx + 1 == total {
            plan.len - chunk_idx * STRING_CHUNK_BYTES
          } else {
            STRING_CHUNK_BYTES
          };
          match extra_val_li.get(slot).and_then(Option::as_ref) {
            Some(raw) => {
              if raw.len() != expected {
                chunk_err = Some(Error::CorruptChunk);
                break;
              }
              value.extend_from_slice(raw);
            }
            None => value.resize(value.len() + expected, 0),
          }
        }
        out[plan.out_idx] = match chunk_err {
          Some(err) => Err(err),
          None => Ok(BatchReadVal::Bulk(Some(value))),
        };
      }
      for plan in hget_plan_li {
        out[plan.out_idx] = match extra_val_li.get(plan.slot).and_then(Option::as_ref) {
          Some(raw) => match hash_row_decode(raw) {
            Ok((expire, value)) if hash_live(expire, now_ms) => Ok(BatchReadVal::Bulk(Some(value))),
            Ok(_) => Ok(BatchReadVal::Bulk(None)),
            Err(err) => Err(err),
          },
          None => Ok(BatchReadVal::Bulk(None)),
        };
      }
      for plan in hexists_plan_li {
        let live = extra_val_li
          .get(plan.slot)
          .and_then(Option::as_ref)
          .is_some_and(|raw| hash_row_live(raw, now_ms));
        out[plan.out_idx] = Ok(BatchReadVal::Int(i64::from(live)));
      }
      for plan in sismember_plan_li {
        let found = extra_val_li
          .get(plan.slot)
          .and_then(Option::as_ref)
          .is_some();
        out[plan.out_idx] = Ok(BatchReadVal::Int(i64::from(found)));
      }
      for plan in zscore_plan_li {
        out[plan.out_idx] = match extra_val_li.get(plan.slot).and_then(Option::as_ref) {
          Some(raw) => zset_score_decode(raw).map(|score| BatchReadVal::Float(Some(score))),
          None => Ok(BatchReadVal::Float(None)),
        };
      }
    }

    self.defer_expired(expired_li);
    Ok(out)
  }
}
