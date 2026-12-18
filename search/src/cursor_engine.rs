//! Bounded `WITHCURSOR` pagination for search and aggregate replies.
//!
//! The first call stores only the query, the option tail and the next offset in
//! the same transaction that serves the first page. Every later read re-executes
//! at most one page, advances the offset and refreshes the idle deadline; the
//! remaining results are never serialized or rewritten.

use anydb_base::{TimeoutBudget, cpu, tso_physical_ms};
use anydb_kv::{KvClient, TiKvTxn};

use crate::{
  aggregate::{AggPipeline, AggRun, AggregateReply, aggregate_page},
  cmd::{CURSOR_COUNT_DEFAULT, cursor_arg, parse_cursor},
  cursor::{CursorKind, CursorSeed, CursorState},
  engine::{CursorReply, SearchEngine},
  error::{Error, Result},
  index::SearchIndex,
  option::{Limit, SearchOption},
  param::ParamBag,
  record::IndexRecord,
  search::{SearchReply, search},
};

impl<B: KvClient + Clone + 'static> SearchEngine<B> {
  /// `FT.SEARCH` option-tail parser with bounded cursor support.
  pub async fn ft_search(
    &self,
    name: &str,
    raw: &str,
    opt_arg_li: &[&str],
    param_bag: &ParamBag,
  ) -> Result<SearchReply> {
    let mut opt = SearchOption::parse(opt_arg_li)?;
    if !opt.with_cursor {
      return self.search(name, raw, &opt, param_bag).await;
    }
    let count = opt.cursor_count;
    let max_idle_ms = opt.max_idle_ms;
    opt.with_cursor = false;
    opt.limit = Limit {
      offset: 0,
      num: count,
    };
    let mut txn = self.begin().await?;
    let index = self.load_in_txn(&mut txn, name).await?;
    let mut reply = search(
      &index,
      &mut txn,
      raw,
      &opt,
      param_bag,
      TimeoutBudget::empty(),
    )
    .await?;
    if reply.total > reply.hit_li.len() {
      let state = CursorState::open(CursorSeed {
        kind: CursorKind::Search,
        index_version: index.index_version(),
        offset: reply.hit_li.len(),
        count,
        max_idle_ms,
        query: raw,
        arg_li: opt_arg_li,
        param_bag: param_bag.clone(),
        now_ms: tso_physical_ms(txn.start_ts()),
      });
      reply.cursor = Some(self.store_cursor(&mut txn, &index, &state).await?);
      self.fence(&mut txn).await?;
      cpu::checkpoint()?;
      txn.commit().await?;
    }
    Ok(reply)
  }

  /// `FT.AGGREGATE` pipeline-tail parser with bounded cursor support.
  pub async fn ft_aggregate(
    &self,
    name: &str,
    raw: &str,
    arg_li: &[&str],
    param_bag: &ParamBag,
  ) -> Result<AggregateReply> {
    let pipeline = AggPipeline::parse(arg_li)?;
    if !pipeline.with_cursor {
      return self.aggregate(name, raw, &pipeline, param_bag).await;
    }
    let count = pipeline.cursor_count;
    let max_idle_ms = pipeline.max_idle_ms;
    let mut txn = self.begin().await?;
    let index = self.load_in_txn(&mut txn, name).await?;
    let run = AggRun {
      raw,
      pipeline: &pipeline,
      param_bag,
      page: Some(Limit {
        offset: 0,
        num: count,
      }),
    };
    let (row_li, total) = aggregate_page(&index, &mut txn, &run, TimeoutBudget::empty()).await?;
    let mut cursor = None;
    if total > count {
      let state = CursorState::open(CursorSeed {
        kind: CursorKind::Aggregate,
        index_version: index.index_version(),
        offset: count,
        count,
        max_idle_ms,
        query: raw,
        arg_li,
        param_bag: param_bag.clone(),
        now_ms: tso_physical_ms(txn.start_ts()),
      });
      cursor = Some(self.store_cursor(&mut txn, &index, &state).await?);
      self.fence(&mut txn).await?;
      cpu::checkpoint()?;
      txn.commit().await?;
    }
    Ok(AggregateReply { row_li, cursor })
  }

  /// `FT.CURSOR READ`.
  ///
  /// A zero `count` reuses the batch size stored when the cursor was opened.
  pub async fn ft_cursor_read(
    &self,
    name: &str,
    cursor_id: u64,
    count: usize,
  ) -> Result<CursorReply> {
    let mut txn = self.begin().await?;
    let index = self.load_in_txn(&mut txn, name).await?;
    let key = index.key().cursor_key(index.index_id(), cursor_id);
    let raw = txn
      .get(&key)
      .await?
      .ok_or_else(|| Error::CursorMissing(Box::from(cursor_id.to_string())))?;
    let mut state = CursorState::decode(&raw)?;
    let now = tso_physical_ms(txn.start_ts());
    if state.expired(now) {
      txn.delete(&key)?;
      self.fence(&mut txn).await?;
      cpu::checkpoint()?;
      txn.commit().await?;
      return Err(Error::CursorMissing(Box::from(cursor_id.to_string())));
    }
    let count = if count == CURSOR_COUNT_DEFAULT {
      usize::try_from(state.count)
        .map_err(|_| Error::Corrupt(Box::from("cursor count overflow")))?
    } else {
      count
    };
    let offset = usize::try_from(state.offset)
      .map_err(|_| Error::Corrupt(Box::from("cursor offset overflow")))?;
    match state.kind {
      CursorKind::Search => {
        let arg_li: Vec<&str> = state.arg_li.iter().map(|arg| arg.as_ref()).collect();
        let mut opt = SearchOption::parse(&arg_li)?;
        opt.with_cursor = false;
        opt.limit = Limit { offset, num: count };
        let reply = search(
          &index,
          &mut txn,
          &state.query,
          &opt,
          &state.param_bag,
          TimeoutBudget::empty(),
        )
        .await?;
        let page_len = reply.hit_li.len();
        let next = offset.saturating_add(page_len);
        let exhausted = page_len < count || next >= reply.total;
        if exhausted {
          txn.delete(&key)?;
        } else {
          state.advance(next, now);
          txn.put(&key, &state.encode()?)?;
        }
        self.fence(&mut txn).await?;
        cpu::checkpoint()?;
        txn.commit().await?;
        Ok(CursorReply::Search(SearchReply {
          total: page_len,
          hit_li: reply.hit_li,
          cursor: (!exhausted).then_some(cursor_id),
          on: index.schema().on,
        }))
      }
      CursorKind::Aggregate => {
        let arg_li: Vec<&str> = state.arg_li.iter().map(|arg| arg.as_ref()).collect();
        let pipeline = AggPipeline::parse(&arg_li)?;
        let run = AggRun {
          raw: &state.query,
          pipeline: &pipeline,
          param_bag: &state.param_bag,
          page: Some(Limit { offset, num: count }),
        };
        let (row_li, total) =
          aggregate_page(&index, &mut txn, &run, TimeoutBudget::empty()).await?;
        let next = offset.saturating_add(row_li.len());
        let exhausted = row_li.len() < count || next >= total;
        if exhausted {
          txn.delete(&key)?;
        } else {
          state.advance(next, now);
          txn.put(&key, &state.encode()?)?;
        }
        self.fence(&mut txn).await?;
        cpu::checkpoint()?;
        txn.commit().await?;
        Ok(CursorReply::Aggregate(AggregateReply {
          row_li,
          cursor: (!exhausted).then_some(cursor_id),
        }))
      }
    }
  }

  /// `FT.CURSOR DEL`.
  pub async fn ft_cursor_del(&self, name: &str, cursor_id: u64) -> Result<bool> {
    let mut txn = self.begin().await?;
    let index = self.load_in_txn(&mut txn, name).await?;
    let key = index.key().cursor_key(index.index_id(), cursor_id);
    let existed = txn.get(&key).await?.is_some();
    txn.delete(&key)?;
    self.fence(&mut txn).await?;
    cpu::checkpoint()?;
    txn.commit().await?;
    Ok(existed)
  }

  /// `FT.CURSOR READ index cursor [COUNT n]` argument parser.
  pub async fn ft_cursor_read_arg(&self, arg_li: &[&str]) -> Result<CursorReply> {
    let (name, cursor_id, count) = cursor_arg(arg_li)?;
    self.ft_cursor_read(name, cursor_id, count).await
  }

  /// `FT.CURSOR DEL index cursor` argument parser.
  pub async fn ft_cursor_del_arg(&self, arg_li: &[&str]) -> Result<bool> {
    match arg_li {
      [name, cursor] => self.ft_cursor_del(name, parse_cursor(cursor)?).await,
      _ => Err(Error::InvalidArg(Box::from("FT.CURSOR DEL index cursor"))),
    }
  }

  /// Writes one cursor row in the transaction that served its first page.
  async fn store_cursor(
    &self,
    txn: &mut TiKvTxn<B>,
    index: &SearchIndex,
    state: &CursorState,
  ) -> Result<u64> {
    let record_key = self.key().record_key(index.schema().name.as_ref())?;
    let raw = txn
      .get(&record_key)
      .await?
      .ok_or_else(|| Error::IndexMissing(index.schema().name.clone()))?;
    let record = IndexRecord::decode(&raw)?;
    if record.index_version != index.index_version() {
      return Err(Error::Corrupt(Box::from(
        "index version changed while opening a cursor",
      )));
    }
    let cursor_id = txn.start_ts();
    let key = index.key().cursor_key(index.index_id(), cursor_id);
    txn.put(&key, &state.encode()?)?;
    Ok(cursor_id)
  }
}
