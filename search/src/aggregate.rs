//! `FT.AGGREGATE`: grouping, reducers and the bounded pipeline stages.

use core::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};

use anydb_base::{TimeoutBudget, cpu};
use anydb_kv::{KvClient, TiKvTxn};
use ihash::{HashMap, HashSet, HashSetExt};

use crate::{
  arg::parse_u64,
  cursor::DEFAULT_CURSOR_MAX_IDLE_MS,
  document::FieldValue,
  error::{Error, Result},
  expr::Expr,
  index::SearchIndex,
  option::{Limit, SortOrder, SortSpec},
  param::{ParamBag, ParamValue},
  plan::{QueryCtx, text_leaf_li},
  query::{KnnClause, ParsedQuery},
  rank::{ScoringMode, score_node_li},
  record::decode_doc_fields,
  search::{SCORE_FIELD, validate_expr},
  search_knn::knn_candidate_li,
  store::batch_get_chunk,
  value::AggValue,
};

/// Supported reducer function.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReduceFunc {
  /// Number of rows.
  Count,
  /// Number of distinct field values.
  CountDistinct,
  /// Sum of numeric values.
  Sum,
  /// Arithmetic mean of numeric values.
  Avg,
  /// Minimum numeric value.
  Min,
  /// Maximum numeric value.
  Max,
  /// Population standard deviation.
  StdDev,
  /// Population variance.
  Var,
}

impl ReduceFunc {
  /// Parses one `REDUCE` function name.
  pub fn from_name(raw: &str) -> Option<Self> {
    if raw.eq_ignore_ascii_case("COUNT") {
      Some(Self::Count)
    } else if raw.eq_ignore_ascii_case("COUNT_DISTINCT") {
      Some(Self::CountDistinct)
    } else if raw.eq_ignore_ascii_case("SUM") {
      Some(Self::Sum)
    } else if raw.eq_ignore_ascii_case("AVG") {
      Some(Self::Avg)
    } else if raw.eq_ignore_ascii_case("MIN") {
      Some(Self::Min)
    } else if raw.eq_ignore_ascii_case("MAX") {
      Some(Self::Max)
    } else if raw.eq_ignore_ascii_case("STDDEV") {
      Some(Self::StdDev)
    } else if raw.eq_ignore_ascii_case("VAR") {
      Some(Self::Var)
    } else {
      None
    }
  }
}

/// One `REDUCE ... AS alias` declaration.
#[derive(Debug, Clone, PartialEq)]
pub struct ReduceSpec {
  /// Reducer function.
  pub func: ReduceFunc,
  /// Field the reducer reads; `None` for `COUNT`.
  pub field: Option<Box<str>>,
  /// Output alias.
  pub alias: Box<str>,
}

/// One pipeline stage.
#[derive(Debug, Clone, PartialEq)]
pub enum AggStage {
  /// `GROUPBY` followed by its reducers.
  Group(Box<GroupStage>),
  /// Reducers over the whole match set.
  ReduceAll(Vec<ReduceSpec>),
  /// `APPLY expr AS alias`.
  Apply(Box<ApplyStage>),
  /// `FILTER expr`.
  Filter(Expr),
  /// Multi-key sort.
  Sort(Vec<SortSpec>),
  /// Result window.
  Limit(Limit),
  /// `LOAD` output projection; `None` means `LOAD *`.
  Load(Option<Box<[Box<str>]>>),
}

/// Grouping fields and reducers of one `GROUPBY` stage.
#[derive(Debug, Clone, PartialEq)]
pub struct GroupStage {
  /// Grouping fields.
  pub field_li: Vec<Box<str>>,
  /// Reducers applied to every group.
  pub reduce_li: Vec<ReduceSpec>,
}

/// Computed expression and output name of one `APPLY` stage.
#[derive(Debug, Clone, PartialEq)]
pub struct ApplyStage {
  /// Output alias.
  pub alias: Box<str>,
  /// Computed expression.
  pub expr: Expr,
}

/// Parsed aggregate pipeline.
#[derive(Debug, Clone, PartialEq)]
pub struct AggPipeline {
  /// Ordered stages.
  pub stage_li: Vec<AggStage>,
  /// `PARAMS` values parsed from the textual pipeline tail.
  pub param_li: Vec<(Box<str>, ParamValue)>,
  /// Accepted `DIALECT` number, if given.
  pub dialect: Option<u8>,
  /// Text scoring model selected by `SCORER`.
  pub scoring: ScoringMode,
  /// Whether `ADDSCORES` injects `__score` into every row.
  pub add_scores: bool,
  /// Whether `WITHCURSOR` was requested.
  pub with_cursor: bool,
  /// Cursor batch size.
  pub cursor_count: usize,
  /// Cursor idle window in milliseconds.
  pub max_idle_ms: u64,
}

impl Default for AggPipeline {
  fn default() -> Self {
    Self {
      stage_li: Vec::new(),
      param_li: Vec::new(),
      dialect: None,
      scoring: ScoringMode::Bm25,
      add_scores: false,
      with_cursor: false,
      cursor_count: Limit::default().num,
      max_idle_ms: DEFAULT_CURSOR_MAX_IDLE_MS,
    }
  }
}

impl AggPipeline {
  /// Document fields required to execute this pipeline.
  ///
  /// `None` means the pipeline emits every stored document field and therefore
  /// every row field must be decoded.
  #[must_use]
  pub fn required_field_li(&self) -> Option<Vec<Box<str>>> {
    PipelinePlan::analyze(self).required_field_li
  }

  /// Merges the pipeline parameters over an externally bound bag.
  #[must_use]
  pub fn param_bag(&self, base: &ParamBag) -> ParamBag {
    let mut bag = base.clone();
    for (name, value) in &self.param_li {
      bag.insert_param(name, value.clone());
    }
    bag
  }

  /// Parses the argument tail of `FT.AGGREGATE`.
  pub fn parse(arg_li: &[&str]) -> Result<Self> {
    let mut pipeline = Self::default();
    let mut pos = 0_usize;
    while pos < arg_li.len() {
      let stage = arg_li[pos];
      pos += 1;
      if stage.eq_ignore_ascii_case("GROUPBY") {
        let cnt = parse_usize(
          next_arg(arg_li, &mut pos, "GROUPBY count")?,
          "GROUPBY count",
        )?;
        let mut field_li = Vec::new();
        for _ in 0..cnt {
          field_li.push(field_name(next_arg(arg_li, &mut pos, "GROUPBY field")?));
        }
        let mut reduce_li = Vec::new();
        while pos < arg_li.len() && arg_li[pos].eq_ignore_ascii_case("REDUCE") {
          pos += 1;
          reduce_li.push(parse_reduce(arg_li, &mut pos)?);
        }
        pipeline.stage_li.push(AggStage::Group(Box::new(GroupStage {
          field_li,
          reduce_li,
        })));
      } else if stage.eq_ignore_ascii_case("REDUCE") {
        let mut reduce_li = vec![parse_reduce(arg_li, &mut pos)?];
        while pos < arg_li.len() && arg_li[pos].eq_ignore_ascii_case("REDUCE") {
          pos += 1;
          reduce_li.push(parse_reduce(arg_li, &mut pos)?);
        }
        pipeline.stage_li.push(AggStage::ReduceAll(reduce_li));
      } else if stage.eq_ignore_ascii_case("APPLY") {
        let raw = collect_until(arg_li, &mut pos, |token| token.eq_ignore_ascii_case("AS"))?;
        if arg_li
          .get(pos)
          .is_some_and(|token| token.eq_ignore_ascii_case("AS"))
        {
          pos += 1;
        } else {
          return Err(Error::AggregateSyntax(Box::from("APPLY requires AS")));
        }
        let alias = next_arg(arg_li, &mut pos, "APPLY alias")?;
        pipeline.stage_li.push(AggStage::Apply(Box::new(ApplyStage {
          alias: Box::from(alias),
          expr: Expr::parse(&raw)?,
        })));
      } else if stage.eq_ignore_ascii_case("FILTER") {
        let raw = collect_until(arg_li, &mut pos, is_stage_keyword)?;
        pipeline.stage_li.push(AggStage::Filter(Expr::parse(&raw)?));
      } else if stage.eq_ignore_ascii_case("SORTBY") {
        pipeline
          .stage_li
          .push(AggStage::Sort(parse_sort(arg_li, &mut pos)?));
      } else if stage.eq_ignore_ascii_case("LIMIT") {
        let offset = parse_usize(next_arg(arg_li, &mut pos, "LIMIT offset")?, "LIMIT offset")?;
        let num = parse_usize(next_arg(arg_li, &mut pos, "LIMIT num")?, "LIMIT num")?;
        pipeline
          .stage_li
          .push(AggStage::Limit(Limit { offset, num }));
      } else if stage.eq_ignore_ascii_case("LOAD") {
        let load = if arg_li
          .get(pos)
          .is_some_and(|token| token.eq_ignore_ascii_case("*"))
        {
          pos += 1;
          None
        } else {
          let cnt = parse_usize(next_arg(arg_li, &mut pos, "LOAD count")?, "LOAD count")?;
          let mut field_li = Vec::new();
          for _ in 0..cnt {
            field_li.push(field_name(next_arg(arg_li, &mut pos, "LOAD field")?));
          }
          Some(field_li.into_boxed_slice())
        };
        pipeline.stage_li.push(AggStage::Load(load));
      } else if stage.eq_ignore_ascii_case("PARAMS") {
        let cnt = parse_usize(next_arg(arg_li, &mut pos, "PARAMS count")?, "PARAMS count")?;
        if !cnt.is_multiple_of(2) {
          return Err(Error::AggregateSyntax(Box::from(
            "PARAMS count must be even",
          )));
        }
        for _ in 0..cnt / 2 {
          let name = next_arg(arg_li, &mut pos, "PARAMS name")?;
          let value = next_arg(arg_li, &mut pos, "PARAMS value")?;
          pipeline.param_li.push((
            Box::from(name.trim_start_matches('$')),
            ParamValue::Text(Box::from(value)),
          ));
        }
      } else if stage.eq_ignore_ascii_case("DIALECT") {
        let raw = next_arg(arg_li, &mut pos, "DIALECT")?;
        let dialect = raw
          .parse::<u8>()
          .map_err(|_| Error::AggregateSyntax(Box::from("invalid DIALECT")))?;
        if !(2..=4).contains(&dialect) {
          return Err(Error::AggregateSyntax(Box::from("DIALECT must be 2..4")));
        }
        pipeline.dialect = Some(dialect);
      } else if stage.eq_ignore_ascii_case("SCORER") {
        let raw = next_arg(arg_li, &mut pos, "SCORER")?;
        pipeline.scoring = ScoringMode::from_name(raw)
          .ok_or_else(|| Error::AggregateSyntax(Box::from(format!("unknown SCORER `{raw}`"))))?;
      } else if stage.eq_ignore_ascii_case("ADDSCORES") {
        pipeline.add_scores = true;
      } else if stage.eq_ignore_ascii_case("WITHCURSOR") {
        pipeline.with_cursor = true;
        while let Some(token) = arg_li.get(pos) {
          if token.eq_ignore_ascii_case("COUNT") {
            pos += 1;
            let count = parse_usize(next_arg(arg_li, &mut pos, "COUNT")?, "COUNT")?;
            if count == 0 {
              return Err(Error::AggregateSyntax(Box::from("COUNT must be positive")));
            }
            pipeline.cursor_count = count;
          } else if token.eq_ignore_ascii_case("MAXIDLE") {
            pos += 1;
            let max_idle = parse_u64(next_arg(arg_li, &mut pos, "MAXIDLE")?, "MAXIDLE", |msg| {
              Error::AggregateSyntax(Box::from(msg))
            })?;
            if max_idle == 0 {
              return Err(Error::AggregateSyntax(Box::from(
                "MAXIDLE must be positive",
              )));
            }
            pipeline.max_idle_ms = max_idle;
          } else {
            break;
          }
        }
      } else {
        return Err(Error::AggregateSyntax(Box::from(format!(
          "unknown stage `{stage}`"
        ))));
      }
    }
    Ok(pipeline)
  }
}

/// One aggregate output row.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct AggRow {
  /// Output fields.
  pub value_map: BTreeMap<Box<str>, AggValue>,
}

/// One `FT.AGGREGATE` reply.
#[derive(Debug, Clone, PartialEq)]
pub struct AggregateReply {
  /// Pipeline output.
  pub row_li: Vec<AggRow>,
  /// Cursor id when `WITHCURSOR` was requested.
  pub cursor: Option<u64>,
}

/// One aggregate execution request.
pub(crate) struct AggRun<'a> {
  /// Raw query text.
  pub raw: &'a str,
  /// Parsed pipeline and query options.
  pub pipeline: &'a AggPipeline,
  /// Parameters bound by the command.
  pub param_bag: &'a ParamBag,
  /// Result window applied after every pipeline stage.
  pub page: Option<Limit>,
}

/// Runs one aggregate pipeline over the query matches.
pub async fn aggregate<B: KvClient + Clone + 'static>(
  index: &SearchIndex,
  txn: &mut TiKvTxn<B>,
  raw: &str,
  pipeline: &AggPipeline,
  param_bag: &ParamBag,
  budget: TimeoutBudget,
) -> Result<AggregateReply> {
  let run = AggRun {
    raw,
    pipeline,
    param_bag,
    page: None,
  };
  let (row_li, _) = aggregate_page(index, txn, &run, budget).await?;
  Ok(AggregateReply {
    row_li,
    cursor: None,
  })
}

/// Runs one aggregate pipeline and returns `(page, total)`.
///
/// `page` is applied after every declared stage, so a cursor read never
/// materializes the rows it will skip and the caller learns the full result
/// length for its exhaustion decision.
pub(crate) async fn aggregate_page<B: KvClient + Clone + 'static>(
  index: &SearchIndex,
  txn: &mut TiKvTxn<B>,
  run: &AggRun<'_>,
  budget: TimeoutBudget,
) -> Result<(Vec<AggRow>, usize)> {
  let AggRun {
    raw,
    pipeline,
    param_bag,
    page,
  } = *run;
  let bag = pipeline.param_bag(param_bag);
  let parsed = ParsedQuery::parse_with_params(raw, &bag)?;
  validate_expr(index, &parsed.filter)?;
  let ctx = QueryCtx {
    index,
    verbatim: false,
    no_stopwords: false,
    infield_li: &[],
    param_bag: &bag,
    budget,
  };
  let filter_set = ctx.eval(txn, &parsed.filter).await?;
  let scored_li = if let Some(knn) = &parsed.knn {
    let mut candidate_li = knn_candidate_li(index, txn, knn, &bag, &filter_set, budget).await?;
    candidate_li.sort_by(|left, right| {
      left
        .1
        .total_cmp(&right.1)
        .then_with(|| left.0.cmp(&right.0))
    });
    candidate_li
  } else {
    filter_set.iter().map(|node_id| (node_id, 0.0)).collect()
  };
  let score_map = if pipeline.add_scores {
    let leaf_li = text_leaf_li(index, &parsed.filter, false, false, &[])?;
    let node_li: Vec<u64> = scored_li.iter().map(|(node_id, _)| *node_id).collect();
    Some(score_node_li(index, txn, &leaf_li, &node_li, pipeline.scoring, budget).await?)
  } else {
    None
  };
  let plan = PipelinePlan::analyze(pipeline);
  let mut row_li = load_doc_li(
    index,
    txn,
    &scored_li,
    plan.required_field_li.as_deref(),
    parsed.knn.as_ref(),
    score_map.as_ref(),
  )
  .await?;
  let stage_li = &pipeline.stage_li;
  let mut pos = 0_usize;
  while pos < stage_li.len() {
    cpu::checkpoint()?;
    if let (AggStage::Sort(sort_li), Some(AggStage::Limit(limit))) =
      (&stage_li[pos], stage_li.get(pos + 1))
    {
      row_li = sort_limit_row_li(row_li, sort_li, *limit)?;
      pos += 2;
      continue;
    }
    row_li = apply_stage(row_li, &stage_li[pos])?;
    pos += 1;
  }
  let total = row_li.len();
  let mut row_li = match page {
    Some(limit) => row_li
      .into_iter()
      .skip(limit.offset)
      .take(limit.num)
      .collect(),
    None => row_li,
  };
  plan.filter_output(&mut row_li);
  Ok((row_li, total))
}

async fn load_doc_li<B: KvClient + Clone + 'static>(
  index: &SearchIndex,
  txn: &mut TiKvTxn<B>,
  scored_li: &[(u64, f64)],
  wanted: Option<&[Box<str>]>,
  knn: Option<&KnnClause>,
  score_map: Option<&HashMap<u64, f64>>,
) -> Result<Vec<AggRow>> {
  let key_li: Vec<Vec<u8>> = scored_li
    .iter()
    .map(|(node_id, _)| index.key().doc_key(index.index_id(), *node_id))
    .collect();
  let raw_li = batch_get_chunk(txn, &key_li).await?;
  let mut out = Vec::with_capacity(raw_li.len());
  for ((node_id, distance), raw) in scored_li.iter().zip(raw_li) {
    cpu::checkpoint()?;
    let raw = raw.ok_or_else(|| {
      Error::Corrupt(Box::from(format!(
        "aggregate node {node_id} has no document row"
      )))
    })?;
    let field_map = decode_doc_fields(&raw, wanted)?;
    let mut value_map = BTreeMap::new();
    for (name, value) in field_map {
      cpu::checkpoint()?;
      let value = match value {
        FieldValue::Text(text) | FieldValue::Tag(text) => AggValue::Text(text),
        FieldValue::Number(number) => AggValue::Number(number),
        FieldValue::Vector(_) => continue,
      };
      value_map.insert(name, value);
    }
    if let Some(knn) = knn {
      value_map.insert(knn.distance_field.clone(), AggValue::Number(*distance));
    }
    if let Some(score_map) = score_map {
      let value = score_map.get(node_id).copied().unwrap_or(0.0);
      value_map.insert(Box::from(SCORE_FIELD), AggValue::Number(value));
    }
    out.push(AggRow { value_map });
  }
  Ok(out)
}

mod exec;
mod parse;
mod plan;

use self::{
  exec::{apply_stage, sort_limit_row_li},
  parse::{
    collect_until, field_name, is_stage_keyword, next_arg, parse_reduce, parse_sort, parse_usize,
  },
  plan::PipelinePlan,
};

#[cfg(test)]
mod test;
