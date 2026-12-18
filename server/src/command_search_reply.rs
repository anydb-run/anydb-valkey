//! `FT.*` reply encoding.

use anydb_base::cpu;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_search::{
  AggValue, AggregateReply, FieldValue, IndexInfo, OnKind, SearchOption, SearchReply,
};
use itoa::Buffer as ItoaBuffer;

use crate::{command_store::format_f64, error::Result, reply::ReplySink};

/// Encodes one `FT.SEARCH` reply.
pub(super) fn put_search(
  sink: &mut ReplySink<'_>,
  reply: &SearchReply,
  opt: &SearchOption,
) -> Result<bool> {
  let with_cursor = opt.with_cursor;
  let item_cnt = reply
    .hit_li
    .iter()
    .map(|_| 1 + usize::from(opt.with_score) + usize::from(!opt.no_content))
    .sum::<usize>();
  let mut len = 1_usize.saturating_add(item_cnt);
  if with_cursor {
    len = len.saturating_add(1);
  }
  sink.array_len(len)?;
  sink.integer(i64::try_from(reply.total).unwrap_or(i64::MAX))?;
  for hit in &reply.hit_li {
    cpu::checkpoint()?;
    sink.bulk(Some(&hit.key))?;
    if opt.with_score {
      sink.bulk(Some(format_f64(hit.score).as_bytes()))?;
    }
    if !opt.no_content {
      put_field_li(sink, &hit.field_li, reply.on)?;
    }
  }
  if with_cursor {
    sink.integer(i64::try_from(reply.cursor.unwrap_or(0)).unwrap_or(i64::MAX))?;
  }
  sink.end()?;
  Ok(true)
}

/// Encodes one cursor search page, which always carries its cursor id.
pub(super) fn put_cursor_search(sink: &mut ReplySink<'_>, reply: &SearchReply) -> Result<bool> {
  let len = 1_usize
    .saturating_add(reply.hit_li.len().saturating_mul(2))
    .saturating_add(1);
  sink.array_len(len)?;
  sink.integer(i64::try_from(reply.total).unwrap_or(i64::MAX))?;
  for hit in &reply.hit_li {
    cpu::checkpoint()?;
    sink.bulk(Some(&hit.key))?;
    put_field_li(sink, &hit.field_li, reply.on)?;
  }
  sink.integer(i64::try_from(reply.cursor.unwrap_or(0)).unwrap_or(i64::MAX))?;
  sink.end()?;
  Ok(true)
}

/// Encodes one projected field list as an alternating array.
fn put_field_li(
  sink: &mut ReplySink<'_>,
  field_li: &[(Box<str>, FieldValue)],
  on: OnKind,
) -> Result<()> {
  sink.array_len(field_li.len().saturating_mul(2))?;
  for (name, value) in field_li {
    cpu::checkpoint()?;
    sink.bulk(Some(name.as_bytes()))?;
    match value {
      FieldValue::Text(text) | FieldValue::Tag(text) => sink.bulk(Some(text.as_bytes()))?,
      FieldValue::Number(value) => sink.bulk(Some(format_f64(*value).as_bytes()))?,
      FieldValue::Vector(value) => put_vector(sink, value, on)?,
    }
  }
  sink.end()
}

/// Encodes one vector field: raw FLOAT32 bytes for hashes, bracketed text for
/// JSON documents, matching how each representation stores the value.
fn put_vector(sink: &mut ReplySink<'_>, value: &[f32], on: OnKind) -> Result<()> {
  match on {
    OnKind::Hash => {
      let mut raw = Vec::with_capacity(value.len().saturating_mul(4));
      for item in value {
        raw.extend_from_slice(&item.to_le_bytes());
      }
      sink.bulk(Some(&raw))
    }
    OnKind::Json => {
      let mut text = String::from("[");
      for (index, item) in value.iter().enumerate() {
        if index > 0 {
          text.push(',');
        }
        text.push_str(&format_f64(f64::from(*item)));
      }
      text.push(']');
      sink.bulk(Some(text.as_bytes()))
    }
  }
}

/// Encodes one `FT.AGGREGATE` reply.
pub(super) fn put_aggregate(sink: &mut ReplySink<'_>, reply: &AggregateReply) -> Result<bool> {
  let mut len = 1_usize.saturating_add(reply.row_li.len());
  if reply.cursor.is_some() {
    len = len.saturating_add(1);
  }
  sink.array_len(len)?;
  sink.integer(i64::try_from(reply.row_li.len()).unwrap_or(i64::MAX))?;
  for row in &reply.row_li {
    sink.array_len(row.value_map.len().saturating_mul(2))?;
    for (name, value) in &row.value_map {
      sink.bulk(Some(name.as_bytes()))?;
      match value {
        AggValue::Null => sink.null()?,
        AggValue::Number(value) => sink.bulk(Some(format_f64(*value).as_bytes()))?,
        AggValue::Text(text) => sink.bulk(Some(text.as_bytes()))?,
      }
    }
    sink.end()?;
  }
  if let Some(cursor) = reply.cursor {
    sink.integer(i64::try_from(cursor).unwrap_or(i64::MAX))?;
  }
  sink.end()?;
  Ok(true)
}

/// Encodes one `FT.INFO` reply.
pub(super) fn put_info(sink: &mut ReplySink<'_>, name: &str, info: &IndexInfo) -> Result<bool> {
  let on_name = match info.schema.on {
    OnKind::Hash => "HASH",
    OnKind::Json => "JSON",
  };
  // Valkey returns a map under RESP3 and a flat key/value array under RESP2.
  if sink.version() == RespVersion::Resp3 {
    sink.map_len(12)?;
  } else {
    sink.array_len(24)?;
  }
  put_pair(sink, "index_name", name.as_bytes())?;
  sink.bulk(Some(b"index_options"))?;
  sink.array_len(2)?;
  sink.bulk(Some(b"ON"))?;
  sink.bulk(Some(on_name.as_bytes()))?;
  sink.end()?;
  sink.bulk(Some(b"index_definition"))?;
  sink.array_len(6)?;
  sink.bulk(Some(b"key_type"))?;
  sink.bulk(Some(on_name.as_bytes()))?;
  sink.bulk(Some(b"prefixes"))?;
  let prefix_li: Vec<Vec<u8>> = info
    .schema
    .prefix_li
    .iter()
    .map(|prefix| prefix.to_vec())
    .collect();
  sink.bulk_li(prefix_li)?;
  sink.bulk(Some(b"default_score"))?;
  sink.bulk(Some(b"1"))?;
  sink.end()?;
  sink.bulk(Some(b"attributes"))?;
  sink.array_len(info.schema.field_li.len())?;
  for spec in &info.schema.field_li {
    if spec.kind.vector_dim().is_some() {
      sink.array_len(8)?;
    } else {
      sink.array_len(6)?;
    }
    put_pair(sink, "identifier", spec.name.as_bytes())?;
    put_pair(sink, "attribute", spec.name.as_bytes())?;
    put_pair(sink, "type", spec.kind.name().as_bytes())?;
    if let (Some(dim), Some(metric), Some(algo), Some((m, ef_construction, ef_runtime))) = (
      spec.kind.vector_dim(),
      spec.kind.vector_metric_name(),
      spec.kind.vector_algo().map(|algo| algo.name()),
      spec.kind.vector_hnsw(),
    ) {
      sink.bulk(Some(b"index"))?;
      // dimensions, distance metric, data type and the algorithm parameters.
      sink.array_len(8)?;
      put_pair(sink, "dimensions", itoa_text(dim).as_bytes())?;
      put_pair(sink, "distance_metric", metric.as_bytes())?;
      put_pair(sink, "data_type", b"FLOAT32")?;
      sink.bulk(Some(b"algorithm"))?;
      sink.array_len(8)?;
      put_pair(sink, "name", algo.as_bytes())?;
      put_pair(sink, "m", itoa_text(m).as_bytes())?;
      put_pair(
        sink,
        "ef_construction",
        itoa_text(ef_construction).as_bytes(),
      )?;
      put_pair(sink, "ef_runtime", itoa_text(ef_runtime).as_bytes())?;
      sink.end()?;
      sink.end()?;
    }
    sink.end()?;
  }
  sink.end()?;
  sink.bulk(Some(b"num_docs"))?;
  sink.integer(i64::try_from(info.doc_cnt).unwrap_or(i64::MAX))?;
  sink.bulk(Some(b"num_records"))?;
  sink.integer(i64::try_from(info.row_cnt).unwrap_or(i64::MAX))?;
  // Indexing is synchronous, so every accepted write is already published.
  sink.bulk(Some(b"hash_indexing_failures"))?;
  sink.integer(0)?;
  sink.bulk(Some(b"backfill_in_progress"))?;
  sink.integer(0)?;
  put_pair(sink, "backfill_complete_percent", b"1.0")?;
  sink.bulk(Some(b"mutation_queue_size"))?;
  sink.integer(0)?;
  put_pair(sink, "recent_mutations_queue_delay", b"0 sec")?;
  put_pair(sink, "state", b"ready")?;
  sink.end()?;
  Ok(true)
}

/// Formats one count as decimal text for an `FT.INFO` pair.
fn itoa_text(value: usize) -> String {
  let mut buf = ItoaBuffer::new();
  buf
    .format(u64::try_from(value).unwrap_or(u64::MAX))
    .to_owned()
}

/// Writes one bulk key/value pair.
fn put_pair(sink: &mut ReplySink<'_>, key: &str, value: &[u8]) -> Result<()> {
  sink.bulk(Some(key.as_bytes()))?;
  sink.bulk(Some(value))?;
  Ok(())
}
