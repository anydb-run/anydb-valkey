//! Persisted metadata, statistics and document-row codecs.

use std::collections::BTreeMap;

use anydb_base::WireWriter;
use anydb_fts_core::TsConfig;
use anydb_index::VectorMetric;

use crate::{
  codec::{Reader, read_key, read_str},
  document::FieldValue,
  error::{Error, Result},
  schema::{
    FieldKind, FieldSource, FieldSpec, IndexSchema, JsonStep, MAX_FIELD_CNT, MAX_JSON_STEP_CNT,
    MAX_PREFIX_CNT, MAX_VECTOR_DIM, OnKind,
  },
  vector::{VectorAlgo, decode_vector_raw, encode_vector},
};

const SCHEMA_VERSION: u8 = 5;
/// Leading format version of one persisted record or document row.
pub const ROW_FORMAT_VER: u8 = 1;
const MAX_TS_CONFIG_CODE: u8 = 16;
const MAX_ALIAS_CNT: usize = 1_024;
/// Upper bound of the non-indexed fields kept on one stored document.
const MAX_DOC_FIELD_CNT: usize = 65_536;

/// One persisted index definition.
#[derive(Debug, Clone, PartialEq)]
pub struct IndexRecord {
  /// Cluster-unique index id allocated at creation.
  pub index_id: u64,
  /// Cluster-unique container version owning every data row of this index.
  pub index_version: u64,
  /// Declared schema.
  pub schema: IndexSchema,
  /// Aliases bound to this index, kept on the record so dropping the index
  /// removes them without scanning the whole alias table.
  pub alias_li: Vec<Box<str>>,
}

impl IndexRecord {
  /// Encodes the definition row.
  pub fn encode(&self) -> Result<Vec<u8>> {
    if self.alias_li.len() > MAX_ALIAS_CNT {
      return Err(Error::Schema(Box::from("too many index aliases")));
    }
    let mut out = WireWriter::with_capacity(96);
    out.u8(ROW_FORMAT_VER);
    out.u64(self.index_id);
    out.u64(self.index_version);
    encode_schema(&self.schema, &mut out)?;
    out.u32(
      u32::try_from(self.alias_li.len())
        .map_err(|_| Error::Corrupt(Box::from("alias count overflow")))?,
    );
    for alias in &self.alias_li {
      out.text(alias)?;
    }
    Ok(out.buf)
  }

  /// Decodes the definition row.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let mut reader = Reader::new(raw);
    if reader.u8()? != ROW_FORMAT_VER {
      return Err(Error::Corrupt(Box::from("index record format version")));
    }
    let index_id = reader.u64()?;
    let index_version = reader.u64()?;
    let schema = decode_schema(&mut reader)?;
    let raw_cnt = reader.u32()?;
    let alias_cnt = bounded_cnt(&reader, raw_cnt, MAX_ALIAS_CNT, "alias count")?;
    let mut alias_li = Vec::with_capacity(alias_cnt);
    for _ in 0..alias_cnt {
      alias_li.push(read_str(&mut reader)?);
    }
    if !reader.is_empty() {
      return Err(Error::Corrupt(Box::from("index record trailing bytes")));
    }
    Ok(Self {
      index_id,
      index_version,
      schema,
      alias_li,
    })
  }

  /// Adds one alias to the record, returning whether it was new.
  pub fn add_alias(&mut self, alias: &str) -> Result<bool> {
    if self.alias_li.iter().any(|item| item.as_ref() == alias) {
      return Ok(false);
    }
    if self.alias_li.len() >= MAX_ALIAS_CNT {
      return Err(Error::Schema(Box::from("too many index aliases")));
    }
    self.alias_li.push(Box::from(alias));
    Ok(true)
  }

  /// Removes one alias from the record, returning whether it was present.
  pub fn remove_alias(&mut self, alias: &str) -> bool {
    let Some(pos) = self.alias_li.iter().position(|item| item.as_ref() == alias) else {
      return false;
    };
    self.alias_li.remove(pos);
    true
  }
}

/// One stored document row.
#[derive(Debug, Clone, PartialEq)]
pub struct StoredDoc {
  /// Stable caller-owned document number.
  pub doc_id: u64,
  /// Binary-safe user key.
  pub key: Box<[u8]>,
  /// Stored field values.
  pub field_map: BTreeMap<Box<str>, FieldValue>,
}

impl StoredDoc {
  /// Encodes the document row.
  pub fn encode(&self) -> Result<Vec<u8>> {
    if self.field_map.len() > MAX_DOC_FIELD_CNT {
      return Err(Error::InvalidArg(Box::from(
        "document field count exceeds limit",
      )));
    }
    let mut out = WireWriter::with_capacity(32);
    out.u8(ROW_FORMAT_VER);
    out.u64(self.doc_id);
    out.raw(&self.key)?;
    out.u32(
      u32::try_from(self.field_map.len())
        .map_err(|_| Error::Corrupt(Box::from("document field count overflow")))?,
    );
    for (name, value) in &self.field_map {
      out.text(name)?;
      encode_field_value(value, &mut out)?;
    }
    Ok(out.buf)
  }

  /// Decodes the document row.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let (doc_id, key, field_map) = decode_doc_row(raw, None)?;
    Ok(Self {
      doc_id,
      key: Box::from(key),
      field_map,
    })
  }
}

/// Encodes one typed field value.
pub(crate) fn encode_field_value(value: &FieldValue, out: &mut WireWriter) -> Result<()> {
  match value {
    FieldValue::Text(text) => {
      out.u8(b'T');
      out.text(text)?;
    }
    FieldValue::Tag(text) => {
      out.u8(b'G');
      out.text(text)?;
    }
    FieldValue::Number(number) => {
      out.u8(b'N');
      out.u64(number.to_bits());
    }
    FieldValue::Vector(value) => {
      out.u8(b'V');
      out.u32(
        u32::try_from(value.len())
          .map_err(|_| Error::Corrupt(Box::from("vector length overflow")))?,
      );
      out.buf.extend_from_slice(&encode_vector(value));
    }
  }
  Ok(())
}

/// Decodes a field body after its tag byte was consumed.
fn decode_field_body(reader: &mut Reader<'_>, tag: u8) -> Result<FieldValue> {
  match tag {
    b'T' => Ok(FieldValue::Text(read_str(reader)?)),
    b'G' => Ok(FieldValue::Tag(read_str(reader)?)),
    b'N' => Ok(FieldValue::Number(f64::from_bits(reader.u64()?))),
    b'V' => {
      let raw = read_vector_raw(reader)?;
      let value_li = decode_vector_raw(raw)?;
      for (index, element) in value_li.iter().enumerate() {
        if !element.is_finite() {
          return Err(Error::VectorNotFinite(index));
        }
      }
      Ok(FieldValue::Vector(value_li.into_boxed_slice()))
    }
    _ => Err(Error::Corrupt(Box::from("unknown document field tag"))),
  }
}

/// Consumes the raw payload of one vector field after its tag byte.
fn read_vector_raw<'a>(reader: &mut Reader<'a>) -> Result<&'a [u8]> {
  let cnt = usize::try_from(reader.u32()?)
    .map_err(|_| Error::Corrupt(Box::from("vector length overflow")))?;
  if cnt == 0 || cnt > MAX_VECTOR_DIM {
    return Err(Error::Corrupt(Box::from("vector dimension out of range")));
  }
  let width = cnt
    .checked_mul(4)
    .ok_or_else(|| Error::Corrupt(Box::from("vector width overflow")))?;
  Ok(reader.take(width)?)
}

/// Skips one typed field value without allocating or decoding its payload.
fn skip_field_value(reader: &mut Reader<'_>) -> Result<()> {
  match reader.u8()? {
    b'T' | b'G' => {
      reader.str_ref()?;
    }
    b'N' => {
      reader.u64()?;
    }
    b'V' => {
      read_vector_raw(reader)?;
    }
    _ => return Err(Error::Corrupt(Box::from("unknown document field tag"))),
  }
  Ok(())
}

/// Identity header and selected field map of one decoded document row.
type DocRow<'a> = (u64, &'a [u8], BTreeMap<Box<str>, FieldValue>);

/// Decodes one persisted document row, optionally skipping unselected fields.
///
/// The row structure is still fully validated, but unselected values are
/// skipped without allocating or decoding their payloads.
fn decode_doc_row<'a>(raw: &'a [u8], wanted: Option<&[Box<str>]>) -> Result<DocRow<'a>> {
  let mut reader = Reader::new(raw);
  if reader.u8()? != ROW_FORMAT_VER {
    return Err(Error::Corrupt(Box::from("document row format version")));
  }
  let doc_id = reader.u64()?;
  let key = reader.raw()?;
  let raw_cnt = reader.u32()?;
  let cnt = bounded_cnt(&reader, raw_cnt, MAX_DOC_FIELD_CNT, "document field count")?;
  let mut field_map = BTreeMap::new();
  for _ in 0..cnt {
    let name = reader.str_ref()?;
    let selected = wanted.is_none_or(|field_li| {
      field_li
        .binary_search_by(|field| field.as_ref().cmp(name))
        .is_ok()
    });
    if !selected {
      skip_field_value(&mut reader)?;
      continue;
    }
    let tag = reader.u8()?;
    let name = Box::from(name);
    let value = decode_field_body(&mut reader, tag)?;
    field_map.insert(name, value);
  }
  if !reader.is_empty() {
    return Err(Error::Corrupt(Box::from("document row trailing bytes")));
  }
  Ok((doc_id, key, field_map))
}

/// Decodes only the requested fields of one persisted document row.
pub(crate) fn decode_doc_fields(
  raw: &[u8],
  wanted: Option<&[Box<str>]>,
) -> Result<BTreeMap<Box<str>, FieldValue>> {
  Ok(decode_doc_row(raw, wanted)?.2)
}

/// Per-text-field statistics.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FieldStat {
  /// Number of documents carrying the field.
  pub doc_cnt: u64,
  /// Summed token count of the field.
  pub total_len: u64,
}

impl FieldStat {
  /// Average field length, floored at one.
  #[must_use]
  pub fn average_len(self) -> f64 {
    if self.doc_cnt == 0 {
      1.0
    } else {
      (self.total_len as f64) / (self.doc_cnt as f64)
    }
  }
}

/// Encodes one statistics pair.
#[must_use]
pub fn encode_stat(doc_cnt: u64, total_len: u64) -> Vec<u8> {
  let mut out = WireWriter::with_capacity(16);
  out.u64(doc_cnt);
  out.u64(total_len);
  out.buf
}

/// Decodes one statistics pair.
pub fn decode_stat(raw: &[u8]) -> Result<(u64, u64)> {
  let mut reader = Reader::new(raw);
  let doc_cnt = reader.u64()?;
  let total_len = reader.u64()?;
  if !reader.is_empty() {
    return Err(Error::Corrupt(Box::from("statistics trailing bytes")));
  }
  Ok((doc_cnt, total_len))
}

/// Rejects a count that exceeds its business limit or the remaining payload.
fn bounded_cnt(reader: &Reader<'_>, raw: u32, max: usize, what: &str) -> Result<usize> {
  let cnt =
    usize::try_from(raw).map_err(|_| Error::Corrupt(Box::from(format!("{what} overflow"))))?;
  if cnt > max || cnt > reader.remaining() {
    return Err(Error::Corrupt(Box::from(format!("{what} out of range"))));
  }
  Ok(cnt)
}

/// Encodes one schema.
fn encode_schema(schema: &IndexSchema, out: &mut WireWriter) -> Result<()> {
  if schema.prefix_li.len() > MAX_PREFIX_CNT {
    return Err(Error::Schema(Box::from("too many index prefixes")));
  }
  if schema.field_li.len() > MAX_FIELD_CNT {
    return Err(Error::Schema(Box::from("too many schema fields")));
  }
  out.u8(SCHEMA_VERSION);
  out.text(&schema.name)?;
  out.u8(match schema.on {
    OnKind::Hash => 0,
    OnKind::Json => 1,
  });
  out.u32(
    u32::try_from(schema.prefix_li.len())
      .map_err(|_| Error::Corrupt(Box::from("prefix count overflow")))?,
  );
  for prefix in &schema.prefix_li {
    out.raw(prefix)?;
  }
  out.u8(config_code(schema.tokenizer));
  out.u32(
    u32::try_from(schema.field_li.len())
      .map_err(|_| Error::Corrupt(Box::from("field count overflow")))?,
  );
  for spec in &schema.field_li {
    out.text(&spec.name)?;
    match &spec.kind {
      FieldKind::Text { weight } => {
        out.u8(0);
        out.f32(*weight);
      }
      FieldKind::Tag {
        separator,
        case_sensitive,
      } => {
        out.u8(1);
        out.text(separator)?;
        out.u8(u8::from(*case_sensitive));
      }
      FieldKind::Numeric => out.u8(2),
      FieldKind::Vector {
        algo,
        dim,
        metric,
        m,
        ef_construction,
        ef_runtime,
      } => {
        out.u8(3);
        out.u8(match algo {
          VectorAlgo::Flat => 0,
          VectorAlgo::Hnsw => 1,
        });
        out.u32(u32::try_from(*dim).map_err(|_| Error::Corrupt(Box::from("vector dim overflow")))?);
        out.u8(metric_code(*metric));
        out.u32(u32::try_from(*m).map_err(|_| Error::Corrupt(Box::from("vector m overflow")))?);
        out.u32(
          u32::try_from(*ef_construction)
            .map_err(|_| Error::Corrupt(Box::from("vector ef overflow")))?,
        );
        out.u32(
          u32::try_from(*ef_runtime)
            .map_err(|_| Error::Corrupt(Box::from("vector ef overflow")))?,
        );
      }
    }
    match &spec.source {
      FieldSource::Key(key) => {
        out.u8(0);
        out.text(key)?;
      }
      FieldSource::Json(step_li) => {
        if step_li.len() > MAX_JSON_STEP_CNT {
          return Err(Error::Schema(Box::from("JSON path is too deep")));
        }
        out.u8(1);
        out.u32(
          u32::try_from(step_li.len())
            .map_err(|_| Error::Corrupt(Box::from("json step count overflow")))?,
        );
        for step in step_li {
          match step {
            JsonStep::Key(key) => {
              out.u8(0);
              out.text(key)?;
            }
            JsonStep::Index(index) => {
              out.u8(1);
              out.u64(
                u64::try_from(*index)
                  .map_err(|_| Error::Corrupt(Box::from("json index overflow")))?,
              );
            }
          }
        }
      }
    }
    let flag =
      u8::from(spec.sortable) | (u8::from(spec.no_index) << 1) | (u8::from(spec.no_stem) << 2);
    out.u8(flag);
  }
  Ok(())
}

/// Decodes one schema.
fn decode_schema(reader: &mut Reader<'_>) -> Result<IndexSchema> {
  if reader.u8()? != SCHEMA_VERSION {
    return Err(Error::Corrupt(Box::from("schema version")));
  }
  let name = read_str(reader)?;
  let on = match reader.u8()? {
    0 => OnKind::Hash,
    1 => OnKind::Json,
    _ => return Err(Error::Corrupt(Box::from("schema ON kind"))),
  };
  let raw_prefix_cnt = reader.u32()?;
  let prefix_cnt = bounded_cnt(reader, raw_prefix_cnt, MAX_PREFIX_CNT, "prefix count")?;
  let mut prefix_li = Vec::with_capacity(prefix_cnt);
  for _ in 0..prefix_cnt {
    prefix_li.push(read_key(&mut *reader)?);
  }
  let tokenizer = config_from_code(reader.u8()?)?;
  let raw_field_cnt = reader.u32()?;
  let field_cnt = bounded_cnt(reader, raw_field_cnt, MAX_FIELD_CNT, "field count")?;
  let mut field_li = Vec::with_capacity(field_cnt);
  for _ in 0..field_cnt {
    let name = read_str(&mut *reader)?;
    let kind = match reader.u8()? {
      0 => FieldKind::Text {
        weight: reader.f32()?,
      },
      1 => FieldKind::Tag {
        separator: read_str(&mut *reader)?,
        case_sensitive: reader.u8()? != 0,
      },
      2 => FieldKind::Numeric,
      3 => FieldKind::Vector {
        algo: match reader.u8()? {
          0 => VectorAlgo::Flat,
          1 => VectorAlgo::Hnsw,
          _ => return Err(Error::Corrupt(Box::from("vector algorithm"))),
        },
        dim: u32_as_usize(reader.u32()?, "vector dim")?,
        metric: metric_from_code(reader.u8()?)?,
        m: u32_as_usize(reader.u32()?, "vector m")?,
        ef_construction: u32_as_usize(reader.u32()?, "vector ef")?,
        ef_runtime: u32_as_usize(reader.u32()?, "vector ef")?,
      },
      _ => return Err(Error::Corrupt(Box::from("field kind"))),
    };
    let source = match reader.u8()? {
      0 => FieldSource::Key(read_str(&mut *reader)?),
      1 => {
        let raw_cnt = reader.u32()?;
        let cnt = bounded_cnt(reader, raw_cnt, MAX_JSON_STEP_CNT, "json step count")?;
        let mut step_li = Vec::with_capacity(cnt);
        for _ in 0..cnt {
          match reader.u8()? {
            0 => step_li.push(JsonStep::Key(read_str(&mut *reader)?)),
            1 => step_li.push(JsonStep::Index(u64_as_usize(reader.u64()?)?)),
            _ => return Err(Error::Corrupt(Box::from("json step"))),
          }
        }
        FieldSource::Json(step_li)
      }
      _ => return Err(Error::Corrupt(Box::from("field source"))),
    };
    let flag = reader.u8()?;
    field_li.push(FieldSpec {
      name,
      kind,
      source,
      sortable: flag & 1 != 0,
      no_index: flag & 2 != 0,
      no_stem: flag & 4 != 0,
    });
  }
  let mut schema = IndexSchema::new(&name, tokenizer)?;
  schema.on = on;
  schema.prefix_li = prefix_li;
  schema.field_li = field_li;
  Ok(schema)
}

/// Converts one persisted `u32` to `usize`.
fn u32_as_usize(raw: u32, what: &str) -> Result<usize> {
  usize::try_from(raw).map_err(|_| Error::Corrupt(Box::from(format!("{what} overflow"))))
}

/// Converts one persisted `u64` to `usize`.
fn u64_as_usize(raw: u64) -> Result<usize> {
  usize::try_from(raw).map_err(|_| Error::Corrupt(Box::from("json index overflow")))
}

/// Maps one distance metric onto its stable code.
const fn metric_code(metric: VectorMetric) -> u8 {
  match metric {
    VectorMetric::L2 => 0,
    VectorMetric::Cosine => 1,
    VectorMetric::InnerProduct => 2,
  }
}

/// Decodes one distance metric code.
fn metric_from_code(code: u8) -> Result<VectorMetric> {
  match code {
    0 => Ok(VectorMetric::L2),
    1 => Ok(VectorMetric::Cosine),
    2 => Ok(VectorMetric::InnerProduct),
    _ => Err(Error::Corrupt(Box::from("vector metric"))),
  }
}

/// Maps one tokenizer configuration onto its stable code.
fn config_code(cfg: TsConfig) -> u8 {
  match cfg {
    TsConfig::Auto => 0,
    TsConfig::Simple => 1,
    TsConfig::English => 2,
    TsConfig::German => 3,
    TsConfig::French => 4,
    TsConfig::Spanish => 5,
    TsConfig::Portuguese => 6,
    TsConfig::Italian => 7,
    TsConfig::Dutch => 8,
    TsConfig::Swedish => 9,
    TsConfig::Turkish => 10,
    TsConfig::Chinese => 11,
    TsConfig::Japanese => 12,
    TsConfig::Korean => 13,
    TsConfig::Russian => 14,
    TsConfig::Arabic => 15,
    TsConfig::Greek => MAX_TS_CONFIG_CODE,
  }
}

/// Decodes one tokenizer configuration code.
fn config_from_code(code: u8) -> Result<TsConfig> {
  Ok(match code {
    0 => TsConfig::Auto,
    1 => TsConfig::Simple,
    2 => TsConfig::English,
    3 => TsConfig::German,
    4 => TsConfig::French,
    5 => TsConfig::Spanish,
    6 => TsConfig::Portuguese,
    7 => TsConfig::Italian,
    8 => TsConfig::Dutch,
    9 => TsConfig::Swedish,
    10 => TsConfig::Turkish,
    11 => TsConfig::Chinese,
    12 => TsConfig::Japanese,
    13 => TsConfig::Korean,
    14 => TsConfig::Russian,
    15 => TsConfig::Arabic,
    16 => TsConfig::Greek,
    _ => return Err(Error::Corrupt(Box::from("tokenizer code"))),
  })
}
