//! `LPOS` scan helpers over inline, chunked and auto-id lists.

use anydb_base::cpu;
use anydb_kv::KvClient;
use anydb_valkey_store::ValkeyMeta;
use hio::r#trait::RemoteWake;

use crate::{
  cfg::LIST_ENC_INLINE,
  engine::{TxnCtx, ValkeyQueue},
  error::{Error, Result},
};

impl<B: KvClient + 'static, W: RemoteWake> ValkeyQueue<B, W> {
  /// `LPOS`: positions of matching elements under `RANK`/`COUNT`/`MAXLEN`.
  pub async fn lpos(
    &self,
    key: &[u8],
    element: &[u8],
    rank: i64,
    count: Option<usize>,
    maxlen: usize,
  ) -> Result<Vec<usize>> {
    if rank == 0 {
      return Err(Error::BadOption);
    }
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(meta) = self.list_load_meta(&mut ctx, key).await? else {
      self.store.finish_txn(txn, mutation_li).await?;
      return Ok(Vec::new());
    };
    let out = if meta.encoding_tag() == LIST_ENC_INLINE {
      let item_li = self.list_read_all(&mut ctx, &meta).await?;
      lpos_scan(&item_li, element, rank, count, maxlen)
    } else {
      self
        .lpos_paged(
          &mut ctx,
          &meta,
          LposArgs {
            element,
            rank,
            count,
            maxlen,
          },
        )
        .await?
    };
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(out)
  }

  /// `LPOS` over chunked or auto-id storage without materializing the list.
  ///
  /// The scan pages through the ordered chunk rows once in the requested
  /// direction, so it never decodes the chunk directory per page. `MAXLEN`
  /// counts the elements actually visited rather than the whole list.
  async fn lpos_paged(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    meta: &ValkeyMeta,
    args: LposArgs<'_>,
  ) -> Result<Vec<usize>> {
    const CHUNK_PAGE: u32 = 64;
    let LposArgs {
      element,
      rank,
      count,
      maxlen,
    } = args;
    let len = self.list_len_view(ctx, meta).await?;
    if len == 0 {
      return Ok(Vec::new());
    }
    let all = count == Some(0);
    let want = match count {
      Some(0) => 1,
      Some(count) => count,
      None => 1,
    };
    let mut skip = match usize::try_from(rank.unsigned_abs()) {
      Ok(value) => value,
      Err(_) => usize::MAX,
    }
    .saturating_sub(1);
    let forward = rank > 0;
    let mut cursor = if forward {
      self.list_chunk_begin(meta.version)
    } else {
      self.list_chunk_end(meta.version)
    };
    let mut pos_base = if forward { 0_usize } else { len };
    let mut scanned = 0_usize;
    let mut out = Vec::new();
    loop {
      cpu::checkpoint()?;
      if maxlen != 0 && scanned >= maxlen {
        break;
      }
      let page_limit = if maxlen == 0 {
        CHUNK_PAGE
      } else {
        match u32::try_from(maxlen.saturating_sub(scanned)) {
          Ok(remain) => remain.clamp(1, CHUNK_PAGE),
          Err(_) => CHUNK_PAGE,
        }
      };
      let row_li = self
        .list_chunk_page(ctx, meta.version, forward, &mut cursor, page_limit)
        .await?;
      if row_li.is_empty() {
        break;
      }
      let page_len = row_li.len();
      for row in row_li {
        cpu::checkpoint()?;
        let chunk = row.chunk.item_li;
        let chunk_len = chunk.len();
        let chunk_start = if forward {
          let start = pos_base;
          let next = start.checked_add(chunk_len).ok_or(Error::CorruptList)?;
          if next > len {
            return Err(Error::CorruptList);
          }
          pos_base = next;
          start
        } else {
          let start = pos_base.checked_sub(chunk_len).ok_or(Error::CorruptList)?;
          pos_base = start;
          start
        };
        if forward {
          for (offset, item) in chunk.iter().enumerate() {
            scanned = scanned.saturating_add(1);
            if item.as_slice() == element {
              if skip > 0 {
                skip -= 1;
              } else {
                out.push(chunk_start.saturating_add(offset));
                if !all && out.len() >= want {
                  return Ok(out);
                }
              }
            }
            if maxlen != 0 && scanned >= maxlen {
              return Ok(out);
            }
          }
        } else {
          for (offset, item) in chunk.iter().enumerate().rev() {
            scanned = scanned.saturating_add(1);
            if item.as_slice() == element {
              if skip > 0 {
                skip -= 1;
              } else {
                out.push(chunk_start.saturating_add(offset));
                if !all && out.len() >= want {
                  return Ok(out);
                }
              }
            }
            if maxlen != 0 && scanned >= maxlen {
              return Ok(out);
            }
          }
        }
      }
      if page_len < page_limit as usize {
        break;
      }
    }
    if (forward && pos_base != len) || (!forward && pos_base != 0) {
      return Err(Error::CorruptList);
    }
    Ok(out)
  }
}

/// Options of one paged `LPOS` scan.
struct LposArgs<'a> {
  /// Element to match.
  element: &'a [u8],
  /// One-based rank; a negative value scans from the tail.
  rank: i64,
  /// Requested match count; `Some(0)` returns every match.
  count: Option<usize>,
  /// Maximum number of elements to visit; zero means unlimited.
  maxlen: usize,
}

fn lpos_scan(
  item_li: &[Vec<u8>],
  element: &[u8],
  rank: i64,
  count: Option<usize>,
  maxlen: usize,
) -> Vec<usize> {
  let all = count == Some(0);
  let want = match count {
    Some(0) => 1,
    Some(count) => count,
    None => 1,
  };
  let limit = match usize::try_from(rank.unsigned_abs()) {
    Ok(value) => value,
    Err(_) => usize::MAX,
  };
  let mut skip = limit.saturating_sub(1);
  let mut seen = 0_usize;
  let mut out = Vec::new();
  let len = item_li.len();
  let step_li: Vec<usize> = if rank > 0 {
    (0..len).collect()
  } else {
    (0..len).rev().collect()
  };
  for (scanned, idx) in step_li.into_iter().enumerate() {
    if maxlen != 0 && scanned >= maxlen {
      break;
    }
    let Some(item) = item_li.get(idx) else {
      continue;
    };
    if item.as_slice() != element {
      continue;
    }
    if skip > 0 {
      skip -= 1;
      continue;
    }
    out.push(idx);
    seen += 1;
    if !all && seen >= want {
      break;
    }
  }
  out
}
