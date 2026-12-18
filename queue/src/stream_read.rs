//! `XREAD` and `XREADGROUP` with zero-poll blocking wake-ups.
//!
//! A blocked reader registers one waiter on every requested key, rechecks once
//! to close the lost-wake window, then awaits the one-shot wake raced against
//! its absolute deadline. Producers wake the owner core through the shared key
//! inbox, so an idle stream never polls.

use anydb_base::cpu;
use anydb_kv::KvClient;
use anydb_valkey_store::ValkeyMeta;
use hio::r#trait::RemoteWake;
use ihash::{HashMap, HashMapExt, HashSet};

use crate::{
  block::deadline_of,
  engine::{TxnCtx, ValkeyQueue},
  error::{Error, Result},
  stream::{
    GroupMeta, GroupReadId, PendingMeta, StreamEntry, StreamId, StreamRead, StreamReadId, XReadCfg,
    XReadGroupCfg, add_consumer_delta, check_count, saturate_i64,
  },
  stream_group_store::{ConsumerRef, ConsumerSlot, GroupRef, pending_owner_version, shift_count},
  stream_key::{NAME_PAGE_NONE, bucket_record_head, group_meta_head_key},
  stream_meta::{STREAM_SWEEP_PAGE_USIZE, stream_check},
};

/// Borrowed group and consumer pair of one group read.
#[derive(Clone, Copy)]
struct GroupConsumer<'a> {
  /// Group name.
  group: &'a [u8],
  /// Consumer name.
  consumer: &'a [u8],
}

/// Records one attempted interaction on a consumer row, and one successful
/// delivery when the read returned entries.
fn touch_slot(slot: &mut ConsumerSlot, now_ms: u64, delivered: bool) {
  slot.meta.seen_ms = now_ms;
  if delivered {
    slot.meta.active_ms = now_ms;
  }
}

/// One key already validated inside a multi-key group read.
struct GroupReadArg<'a> {
  /// Stream key.
  key: &'a [u8],
  /// Stream metadata loaded by the shared transaction.
  meta: &'a ValkeyMeta,
  /// Group metadata advanced by this command.
  group_meta: GroupMeta,
  /// Group name.
  group: &'a [u8],
  /// Consumer name.
  consumer: &'a [u8],
  /// Consumer row shared across duplicate keys of the same group version.
  slot: Option<ConsumerSlot>,
}

impl<B: KvClient + 'static, W: RemoteWake> ValkeyQueue<B, W> {
  /// `XREAD`: reads entries strictly after one identifier per key.
  ///
  /// A non-blocking read resolves every `$` sentinel and reads its entries in
  /// one transaction. A blocking read resolves `$` once before parking, so an
  /// append that lands after the command starts is never skipped.
  pub async fn xread(
    &self,
    key_li: &[Vec<u8>],
    read_id_li: &[StreamReadId],
    cfg: &XReadCfg,
  ) -> Result<Option<Vec<StreamRead>>> {
    if key_li.is_empty() || key_li.len() != read_id_li.len() {
      return Err(Error::BadOption);
    }
    let count = check_count(cfg.count, self.cfg.max_item_cnt)?;
    if count == 0 {
      return Ok(None);
    }
    let deadline = deadline_of(cfg.block);
    if cfg.block.is_none() {
      return self.stream_read_any(key_li, read_id_li, count).await;
    }
    let last_id_li = self.resolve_read_id_li(key_li, read_id_li).await?;
    self
      .wait_for_key_change(key_li, deadline, async || {
        self.stream_read_ids(key_li, &last_id_li, count).await
      })
      .await
  }

  /// Resolves every `$` sentinel against one snapshot.
  async fn resolve_read_id_li(
    &self,
    key_li: &[Vec<u8>],
    read_id_li: &[StreamReadId],
  ) -> Result<Vec<StreamId>> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let (meta_li, expired_li) = self.store.load_meta_view(&ctx.view(), key_li).await?;
    self.drop_expired(&mut ctx, &expired_li).await?;
    let mut out = Vec::with_capacity(read_id_li.len());
    for (read_id, meta) in read_id_li.iter().zip(meta_li) {
      out.push(match read_id {
        StreamReadId::Id(id) => *id,
        StreamReadId::Last => match meta {
          Some(meta) => {
            stream_check(&meta)?;
            self.stream_state(&meta)?.last_id
          }
          None => StreamId::ZERO,
        },
      });
    }
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(out)
  }

  /// Reads entries after the supplied identifiers in one transaction.
  async fn stream_read_ids(
    &self,
    key_li: &[Vec<u8>],
    last_id_li: &[StreamId],
    count: usize,
  ) -> Result<Option<Vec<StreamRead>>> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let (meta_li, expired_li) = self.store.load_meta_view(&ctx.view(), key_li).await?;
    self.drop_expired(&mut ctx, &expired_li).await?;
    let out = self
      .stream_read_pair(&mut ctx, key_li, last_id_li, meta_li, count)
      .await?;
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(out)
  }

  /// Resolves `$` and reads entries inside one transaction.
  async fn stream_read_any(
    &self,
    key_li: &[Vec<u8>],
    read_id_li: &[StreamReadId],
    count: usize,
  ) -> Result<Option<Vec<StreamRead>>> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let (meta_li, expired_li) = self.store.load_meta_view(&ctx.view(), key_li).await?;
    self.drop_expired(&mut ctx, &expired_li).await?;
    let mut last_id_li = Vec::with_capacity(read_id_li.len());
    for (read_id, meta) in read_id_li.iter().zip(&meta_li) {
      last_id_li.push(match read_id {
        StreamReadId::Id(id) => *id,
        StreamReadId::Last => match meta {
          Some(meta) => {
            stream_check(meta)?;
            self.stream_state(meta)?.last_id
          }
          None => StreamId::ZERO,
        },
      });
    }
    let out = self
      .stream_read_pair(&mut ctx, key_li, &last_id_li, meta_li, count)
      .await?;
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(out)
  }

  async fn stream_read_pair(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key_li: &[Vec<u8>],
    last_id_li: &[StreamId],
    meta_li: Vec<Option<ValkeyMeta>>,
    count: usize,
  ) -> Result<Option<Vec<StreamRead>>> {
    let mut out = Vec::new();
    for ((key, last_id), meta) in key_li.iter().zip(last_id_li).zip(meta_li) {
      let Some(meta) = meta else {
        continue;
      };
      stream_check(&meta)?;
      let entry_li = self.stream_read_after(ctx, &meta, *last_id, count).await?;
      if !entry_li.is_empty() {
        out.push(StreamRead {
          key: key.clone(),
          entry_li,
        });
      }
    }
    Ok(if out.is_empty() { None } else { Some(out) })
  }

  /// `XREADGROUP`: delivers new entries or one consumer pending history.
  pub async fn xreadgroup(
    &self,
    group: &[u8],
    consumer: &[u8],
    key_li: &[Vec<u8>],
    id_li: &[GroupReadId],
    cfg: &XReadGroupCfg,
  ) -> Result<Option<Vec<StreamRead>>> {
    if key_li.is_empty() || key_li.len() != id_li.len() {
      return Err(Error::BadOption);
    }
    let count = check_count(cfg.count, self.cfg.max_item_cnt)?;
    if count == 0 {
      return Ok(None);
    }
    let blocking = cfg.block.is_some() && id_li.iter().all(|id| matches!(id, GroupReadId::New));
    let deadline = deadline_of(cfg.block);
    let group_consumer = GroupConsumer { group, consumer };
    if !blocking {
      return self
        .stream_group_read_any(group_consumer, key_li, id_li, count, cfg.noack)
        .await;
    }
    self
      .wait_for_key_change(key_li, deadline, async || {
        self
          .stream_group_read_any(group_consumer, key_li, id_li, count, cfg.noack)
          .await
      })
      .await
  }

  /// Reads every requested key against one transaction.
  ///
  /// All metadata rows and group rows are loaded and validated before the first
  /// mutation is buffered, so a missing key or group rejects the whole command
  /// instead of committing a partial multi-key delivery. Every group row and
  /// consumer row is loaded by one `BatchGet` per class, and a duplicate key such
  /// as `STREAMS s s > >` shares the in-memory rows instead of overwriting the
  /// first update with a stale snapshot.
  async fn stream_group_read_any(
    &self,
    group_consumer: GroupConsumer<'_>,
    key_li: &[Vec<u8>],
    id_li: &[GroupReadId],
    count: usize,
    noack: bool,
  ) -> Result<Option<Vec<StreamRead>>> {
    let GroupConsumer { group, consumer } = group_consumer;
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let (meta_li, expired_li) = self.store.load_meta_view(&ctx.view(), key_li).await?;
    self.drop_expired(&mut ctx, &expired_li).await?;
    let mut seen: HashSet<&[u8]> = HashSet::default();
    let mut unique_arg_li = Vec::with_capacity(key_li.len());
    for (key, meta) in key_li.iter().zip(&meta_li) {
      let Some(meta) = meta else {
        return Err(Error::NoGroup);
      };
      stream_check(meta)?;
      if seen.insert(key.as_slice()) {
        unique_arg_li.push((key.as_slice(), meta.version));
      }
    }
    let mut head_key_li = Vec::with_capacity(unique_arg_li.len());
    for (_, version) in &unique_arg_li {
      head_key_li.push(group_meta_head_key(
        self.org_id(),
        self.phys_db(),
        *version,
        group,
      ));
    }
    let value_li = self.store.view_get_li(&ctx.view(), head_key_li).await?;
    let mut group_meta_by_key: HashMap<Vec<u8>, GroupMeta> = HashMap::with_capacity(key_li.len());
    for ((key, version), raw_opt) in unique_arg_li.into_iter().zip(value_li) {
      let group_meta = match raw_opt {
        None => return Err(Error::NoGroup),
        Some(raw) => {
          let record = bucket_record_head(&raw)?;
          if record.name == group {
            let mut meta = GroupMeta::decode(record.body)?;
            meta.page = 0;
            meta
          } else {
            self
              .stream_group_get(&mut ctx, version, group)
              .await?
              .ok_or(Error::NoGroup)?
          }
        }
      };
      group_meta_by_key.insert(key.to_vec(), group_meta);
    }
    let mut slot_by_version: HashMap<u64, ConsumerSlot> = HashMap::with_capacity(key_li.len());
    let mut out = Vec::new();
    for ((key, read_id), meta) in key_li.iter().zip(id_li).zip(meta_li) {
      let Some(meta) = meta else {
        return Err(Error::NoGroup);
      };
      let group_meta = group_meta_by_key.remove(key).ok_or(Error::NoGroup)?;
      let group_version = group_meta.version;
      let arg = GroupReadArg {
        key,
        meta: &meta,
        group_meta,
        group,
        consumer,
        slot: slot_by_version.remove(&group_version),
      };
      let (entry_li, group_meta, slot) = match read_id {
        GroupReadId::New => {
          self
            .stream_group_read_new(&mut ctx, arg, count, noack)
            .await?
        }
        GroupReadId::History(after) => {
          self
            .stream_group_read_history(&mut ctx, arg, *after, count)
            .await?
        }
      };
      slot_by_version.insert(group_version, slot);
      group_meta_by_key.insert(key.clone(), group_meta);
      if !entry_li.is_empty() {
        out.push(StreamRead {
          key: key.clone(),
          entry_li,
        });
      }
    }
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(if out.is_empty() { None } else { Some(out) })
  }

  async fn stream_group_read_new(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    arg: GroupReadArg<'_>,
    count: usize,
    noack: bool,
  ) -> Result<(Vec<StreamEntry>, GroupMeta, ConsumerSlot)> {
    let GroupReadArg {
      key,
      meta,
      mut group_meta,
      group,
      consumer,
      slot,
    } = arg;
    let entry_li = self
      .stream_read_after(ctx, meta, group_meta.last_id, count)
      .await?;
    self.store.share_meta(key, ctx.mutation_li);
    let now = self.store.now_ms(&ctx.view());
    let group_ref = GroupRef {
      version: group_meta.version,
    };
    let mut slot = match slot {
      Some(slot) => slot,
      None => {
        self
          .consumer_slot(ctx, group_ref, consumer, now, !entry_li.is_empty())
          .await?
      }
    };
    // A slot reused from another occurrence of the same group version carries
    // the timestamps of that earlier read, so they are refreshed here.
    touch_slot(&mut slot, now, !entry_li.is_empty());
    // `XREADGROUP` always writes the consumer row, so its index version is
    // allocated even when this attempt delivers nothing.
    self.consumer_slot_version(ctx, &mut slot).await?;
    let mut delta: HashMap<Vec<u8>, i64> = HashMap::with_capacity(4);
    let mut added = 0_i64;
    if let Some(last) = entry_li.last() {
      if !noack {
        let id_li: Vec<StreamId> = entry_li.iter().map(|entry| entry.id).collect();
        let pending_li = self.pel_li(ctx, group_meta.version, &id_li).await?;
        let owner_li: Vec<Vec<u8>> = pending_li
          .iter()
          .flatten()
          .map(|pending| pending.consumer.clone())
          .filter(|owner| owner.as_slice() != consumer)
          .collect();
        let version_by_owner = self
          .consumer_version_map(ctx, group_meta.version, &owner_li)
          .await?;
        for (entry, pending) in entry_li.iter().zip(pending_li) {
          let delivery_cnt = match pending {
            Some(pending) => {
              if pending.consumer.as_slice() == consumer {
                if !slot.created && pending.consumer_version == slot.meta.version {
                  pending.delivery_cnt.saturating_add(1)
                } else {
                  // A row left by a deleted consumer with the same name is a
                  // tombstone: drop it and deliver the entry as new.
                  self.pel_delete_group(ctx, group_meta.version, entry.id)?;
                  added = added.saturating_add(1);
                  add_consumer_delta(&mut delta, consumer, 1);
                  1
                }
              } else {
                match pending_owner_version(&version_by_owner, &pending) {
                  Some(owner_version) => {
                    self.pel_delete(
                      ctx,
                      group_ref,
                      ConsumerRef {
                        version: owner_version,
                      },
                      entry.id,
                    )?;
                    add_consumer_delta(&mut delta, pending.consumer.as_slice(), -1);
                    add_consumer_delta(&mut delta, consumer, 1);
                    pending.delivery_cnt.saturating_add(1)
                  }
                  None => {
                    // The previous owner was deleted, so the stale group row is
                    // dropped and the entry counts as newly delivered.
                    self.pel_delete_group(ctx, group_meta.version, entry.id)?;
                    added = added.saturating_add(1);
                    add_consumer_delta(&mut delta, consumer, 1);
                    1
                  }
                }
              }
            }
            None => {
              added = added.saturating_add(1);
              add_consumer_delta(&mut delta, consumer, 1);
              1
            }
          };
          let pending = PendingMeta {
            consumer: consumer.to_vec(),
            consumer_version: slot.meta.version,
            delivery_ms: now,
            delivery_cnt,
          };
          self.pel_store(
            ctx,
            group_ref,
            ConsumerRef {
              version: slot.meta.version,
            },
            entry.id,
            &pending,
          )?;
        }
      }
      group_meta.last_id = last.id;
      let state = self.stream_state(meta)?;
      let delivered = i64::try_from(entry_li.len()).map_err(|_| Error::BadCount)?;
      group_meta.entries_read = if last.id == state.last_id {
        saturate_i64(state.entries_added)
      } else {
        group_meta.entries_read.saturating_add(delivered)
      };
      group_meta.pel_cnt = shift_count(group_meta.pel_cnt, added);
    }
    if let Some(acting) = delta.remove(consumer) {
      slot.meta.pel_cnt = shift_count(slot.meta.pel_cnt, acting);
    }
    let delta_li: Vec<(Vec<u8>, i64)> = delta.into_iter().collect();
    self
      .consumer_adjust_li(ctx, group_meta.version, &delta_li)
      .await?;
    if slot.meta.page == NAME_PAGE_NONE {
      self
        .consumer_slot_page(ctx, group_meta.version, consumer, &mut slot)
        .await?;
    }
    self.consumer_store(ctx, group_meta.version, consumer, &slot.meta)?;
    let created = slot.created;
    if slot.created {
      group_meta.consumer_cnt = group_meta.consumer_cnt.saturating_add(1);
      group_meta.consumer_version_li.push(slot.meta.version);
      // The row is inserted once by this transaction, so a later occurrence of
      // the same key must not register it again.
      slot.created = false;
    }
    if created || !entry_li.is_empty() {
      self.store.push_meta(key, meta, ctx.mutation_li)?;
    }
    self.group_store(ctx, meta.version, group, &group_meta)?;
    Ok((entry_li, group_meta, slot))
  }

  async fn stream_group_read_history(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    arg: GroupReadArg<'_>,
    after: StreamId,
    count: usize,
  ) -> Result<(Vec<StreamEntry>, GroupMeta, ConsumerSlot)> {
    let GroupReadArg {
      key,
      meta,
      mut group_meta,
      group,
      consumer,
      slot,
    } = arg;
    let group_ref = GroupRef {
      version: group_meta.version,
    };
    self.store.share_meta(key, ctx.mutation_li);
    let now = self.store.now_ms(&ctx.view());
    let mut slot = match slot {
      Some(slot) => slot,
      None => {
        self
          .consumer_slot(ctx, group_ref, consumer, now, false)
          .await?
      }
    };
    self.consumer_slot_version(ctx, &mut slot).await?;
    if slot.meta.page == NAME_PAGE_NONE {
      self
        .consumer_slot_page(ctx, group_meta.version, consumer, &mut slot)
        .await?;
    }
    let mut cursor = after;
    let mut entry_li = Vec::new();
    loop {
      cpu::checkpoint()?;
      if entry_li.len() >= count {
        break;
      }
      let want = (count - entry_li.len()).min(STREAM_SWEEP_PAGE_USIZE);
      let limit = u32::try_from(want).map_err(|_| Error::BadCount)?;
      let id_li = self
        .consumer_pel_page(
          ctx,
          ConsumerRef {
            version: slot.meta.version,
          },
          cursor,
          limit,
        )
        .await?;
      if id_li.is_empty() {
        break;
      }
      let page_len = id_li.len();
      let last = *id_li.last().ok_or(Error::CorruptStream)?;
      let pending_li = self.pel_li(ctx, group_meta.version, &id_li).await?;
      let mut owned_id_li = Vec::with_capacity(id_li.len());
      for (id, pending) in id_li.iter().zip(pending_li) {
        cpu::checkpoint()?;
        if pending.is_some_and(|pending| {
          pending.consumer.as_slice() == consumer
            && !slot.created
            && pending.consumer_version == slot.meta.version
        }) {
          owned_id_li.push(*id);
        }
      }
      let entry_page = self
        .stream_entry_li(ctx, meta.version, &owned_id_li)
        .await?;
      let mut full = false;
      for (id, entry) in owned_id_li.into_iter().zip(entry_page) {
        // A pending identifier whose entry row is gone is reported as `nil`
        // with the identifier preserved, and it still spends the count.
        entry_li.push(match entry {
          Some(entry) => entry,
          None => StreamEntry {
            id,
            field_li: Vec::new(),
            deleted: true,
          },
        });
        if entry_li.len() >= count {
          full = true;
          break;
        }
      }
      if full || page_len < want {
        break;
      }
      cursor = last;
    }
    touch_slot(&mut slot, now, !entry_li.is_empty());
    self.consumer_store(ctx, group_ref.version, consumer, &slot.meta)?;
    if slot.created {
      group_meta.consumer_cnt = group_meta.consumer_cnt.saturating_add(1);
      group_meta.consumer_version_li.push(slot.meta.version);
      slot.created = false;
      self.store.push_meta(key, meta, ctx.mutation_li)?;
      self.group_store(ctx, meta.version, group, &group_meta)?;
    }
    Ok((entry_li, group_meta, slot))
  }
}
