//! `FT.CREATE` schema registry: field types, prefixes, attributes and paths.

use anydb_fts_core::TsConfig;
use anydb_index::VectorMetric;

use crate::{
  arg::ArgReader,
  error::{Error, Result},
  vector::{VectorAlgo, parse_vector_metric},
};

/// Maximum accepted vector dimension.
pub const MAX_VECTOR_DIM: usize = 65_536;
/// Maximum accepted index name length.
pub const MAX_INDEX_NAME_LEN: usize = 128;
/// Maximum accepted field count per index.
pub const MAX_FIELD_CNT: usize = 128;
/// Maximum accepted key prefix count per index.
pub(crate) const MAX_PREFIX_CNT: usize = 128;
/// Maximum accepted JSON path depth per field.
pub(crate) const MAX_JSON_STEP_CNT: usize = 64;
/// Default HNSW graph degree.
pub const DEFAULT_HNSW_M: usize = 16;
/// Default HNSW construction beam.
pub const DEFAULT_HNSW_EF_CONSTRUCTION: usize = 64;
/// Default HNSW search width.
pub const DEFAULT_HNSW_EF_RUNTIME: usize = 64;

/// Document representation an index claims.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OnKind {
  /// Plain hash fields.
  #[default]
  Hash,
  /// JSON documents addressed by `$.path`.
  Json,
}

impl OnKind {
  /// Parses one `ON` kind token.
  pub fn from_name(raw: &str) -> Option<Self> {
    if raw.eq_ignore_ascii_case("HASH") {
      Some(Self::Hash)
    } else if raw.eq_ignore_ascii_case("JSON") {
      Some(Self::Json)
    } else {
      None
    }
  }

  /// Stable uppercase name.
  #[must_use]
  pub const fn name(self) -> &'static str {
    match self {
      Self::Hash => "HASH",
      Self::Json => "JSON",
    }
  }
}

/// One step of a JSON extraction path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JsonStep {
  /// Object member.
  Key(Box<str>),
  /// Array element.
  Index(usize),
}

/// Where one schema field reads its value from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FieldSource {
  /// A hash field or JSON member carrying the source name.
  Key(Box<str>),
  /// One JSON path extracted from a JSON document.
  Json(Vec<JsonStep>),
}

/// Declared type of one schema field.
#[derive(Debug, Clone, PartialEq)]
pub enum FieldKind {
  /// Tokenized text indexed through `anydb_fts_core`.
  Text {
    /// Ranking weight, default `1.0`.
    weight: f32,
  },
  /// Exact tag list split by `separator`.
  Tag {
    /// Tag separator.
    separator: Box<str>,
    /// Whether tag matching preserves case.
    case_sensitive: bool,
  },
  /// Finite numeric value used by ranges and sorting.
  Numeric,
  /// Dense vector used by KNN.
  Vector {
    /// Candidate algorithm.
    algo: VectorAlgo,
    /// Exact dimension.
    dim: usize,
    /// Distance metric.
    metric: VectorMetric,
    /// HNSW graph degree.
    m: usize,
    /// HNSW construction beam.
    ef_construction: usize,
    /// HNSW search width.
    ef_runtime: usize,
  },
}

impl FieldKind {
  /// Schema type name reported by `FT.INFO`.
  #[must_use]
  pub const fn name(&self) -> &'static str {
    match self {
      Self::Text { .. } => "TEXT",
      Self::Tag { .. } => "TAG",
      Self::Numeric => "NUMERIC",
      Self::Vector { .. } => "VECTOR",
    }
  }

  /// Ranking weight of a text field.
  #[must_use]
  pub const fn text_weight(&self) -> Option<f32> {
    match self {
      Self::Text { weight } => Some(*weight),
      _ => None,
    }
  }

  /// Tag separator and case sensitivity.
  #[must_use]
  pub fn tag_cfg(&self) -> Option<(&str, bool)> {
    match self {
      Self::Tag {
        separator,
        case_sensitive,
      } => Some((separator, *case_sensitive)),
      _ => None,
    }
  }

  /// Vector dimension of a vector field.
  #[must_use]
  pub const fn vector_dim(&self) -> Option<usize> {
    match self {
      Self::Vector { dim, .. } => Some(*dim),
      _ => None,
    }
  }

  /// Vector metric of a vector field.
  #[must_use]
  pub const fn vector_metric(&self) -> Option<VectorMetric> {
    match self {
      Self::Vector { metric, .. } => Some(*metric),
      _ => None,
    }
  }

  /// Vector algorithm of a vector field.
  #[must_use]
  pub const fn vector_algo(&self) -> Option<VectorAlgo> {
    match self {
      Self::Vector { algo, .. } => Some(*algo),
      _ => None,
    }
  }

  /// HNSW build and search parameters of a vector field.
  #[must_use]
  pub const fn vector_hnsw(&self) -> Option<(usize, usize, usize)> {
    match self {
      Self::Vector {
        m,
        ef_construction,
        ef_runtime,
        ..
      } => Some((*m, *ef_construction, *ef_runtime)),
      _ => None,
    }
  }
}

/// One named schema field.
#[derive(Debug, Clone, PartialEq)]
pub struct FieldSpec {
  /// Field name used by queries and `RETURN`.
  pub name: Box<str>,
  /// Declared kind and options.
  pub kind: FieldKind,
  /// Value source.
  pub source: FieldSource,
  /// Whether `SORTBY` accepts this field without a doc-value scan.
  pub sortable: bool,
  /// Whether the field is stored but not indexed.
  pub no_index: bool,
  /// Whether the field skips stemming.
  pub no_stem: bool,
}

impl FieldSpec {
  /// Tokenizer applied to this field.
  #[must_use]
  pub const fn tokenizer(&self, schema_cfg: TsConfig) -> TsConfig {
    if self.no_stem {
      TsConfig::Simple
    } else {
      schema_cfg
    }
  }
}

/// Declarative schema of one `FT.CREATE` index.
#[derive(Debug, Clone, PartialEq)]
pub struct IndexSchema {
  /// Index name.
  pub name: Box<str>,
  /// Claimed document representation.
  pub on: OnKind,
  /// Binary-safe key prefixes claimed by the index.
  pub prefix_li: Vec<Box<[u8]>>,
  /// Multilingual tokenizer used by every stemmed `TEXT` field.
  pub tokenizer: TsConfig,
  /// Ordered schema fields; the position is the stable field id.
  pub field_li: Vec<FieldSpec>,
}

impl IndexSchema {
  /// Starts one schema with an empty field list.
  pub fn new(name: &str, tokenizer: TsConfig) -> Result<Self> {
    validate_index_name(name)?;
    Ok(Self {
      name: Box::from(name),
      on: OnKind::Hash,
      prefix_li: Vec::new(),
      tokenizer,
      field_li: Vec::new(),
    })
  }

  /// Appends one text field.
  pub fn add_text(&mut self, name: &str, weight: f32) -> Result<()> {
    self.push_whole(name, FieldKind::Text { weight })
  }

  /// Appends one tag field.
  pub fn add_tag(&mut self, name: &str, separator: &str, case_sensitive: bool) -> Result<()> {
    self.push_whole(
      name,
      FieldKind::Tag {
        separator: Box::from(separator),
        case_sensitive,
      },
    )
  }

  /// Appends one numeric field.
  pub fn add_numeric(&mut self, name: &str) -> Result<()> {
    self.push_whole(name, FieldKind::Numeric)
  }

  /// Appends one vector field.
  pub fn add_vector(
    &mut self,
    name: &str,
    algo: VectorAlgo,
    dim: usize,
    metric: VectorMetric,
  ) -> Result<()> {
    self.push_whole(
      name,
      FieldKind::Vector {
        algo,
        dim,
        metric,
        m: DEFAULT_HNSW_M,
        ef_construction: DEFAULT_HNSW_EF_CONSTRUCTION,
        ef_runtime: DEFAULT_HNSW_EF_RUNTIME,
      },
    )
  }

  /// Appends one whole-key field with default flags.
  fn push_whole(&mut self, name: &str, kind: FieldKind) -> Result<()> {
    self.push(FieldSpec {
      name: Box::from(name),
      kind,
      source: FieldSource::Key(Box::from(name)),
      sortable: false,
      no_index: false,
      no_stem: false,
    })
  }

  /// Appends one fully declared field.
  pub fn push(&mut self, spec: FieldSpec) -> Result<()> {
    if spec.name.is_empty() {
      return Err(Error::Schema(Box::from("field name must not be empty")));
    }
    if let FieldKind::Text { weight } = &spec.kind
      && (!weight.is_finite() || *weight < 0.0)
    {
      return Err(Error::Schema(Box::from(
        "text weight must be finite and non-negative",
      )));
    }
    if let FieldKind::Tag { separator, .. } = &spec.kind
      && separator.is_empty()
    {
      return Err(Error::Schema(Box::from("tag separator must not be empty")));
    }
    if let FieldKind::Vector { dim, .. } = &spec.kind
      && (*dim == 0 || *dim > MAX_VECTOR_DIM)
    {
      return Err(Error::Schema(Box::from("vector dimension out of range")));
    }
    if self.field_li.len() >= MAX_FIELD_CNT {
      return Err(Error::Schema(Box::from("too many schema fields")));
    }
    if self.field(&spec.name).is_some() {
      return Err(Error::Schema(Box::from(format!(
        "Duplicate field in schema - {}",
        spec.name
      ))));
    }
    self.field_li.push(spec);
    Ok(())
  }

  /// Field id and declaration, where the id is the stable position.
  #[must_use]
  pub fn field(&self, name: &str) -> Option<(u32, &FieldSpec)> {
    self
      .field_li
      .iter()
      .position(|spec| spec.name.as_ref() == name)
      .and_then(|pos| u32::try_from(pos).ok())
      .and_then(|pos| self.field_li.get(pos as usize).map(|spec| (pos, spec)))
  }

  /// Iterates over text fields and their ids.
  pub fn text_field_li(&self) -> impl Iterator<Item = (u32, &FieldSpec)> + '_ {
    self
      .field_li
      .iter()
      .enumerate()
      .filter(|(_, spec)| matches!(spec.kind, FieldKind::Text { .. }))
      .filter_map(|(pos, spec)| u32::try_from(pos).ok().map(|pos| (pos, spec)))
  }

  /// Whether one binary-safe document key belongs to this index.
  #[must_use]
  pub fn matches_prefix(&self, key: &[u8]) -> bool {
    self.prefix_li.is_empty()
      || self
        .prefix_li
        .iter()
        .any(|prefix| key.starts_with(prefix.as_ref()))
  }

  /// Parses the arguments following `FT.CREATE`.
  pub fn parse_create(arg_li: &[&str]) -> Result<Self> {
    let mut reader = ArgReader::new(arg_li);
    let name = reader.next("index name")?;
    let mut schema = Self::new(name, TsConfig::Auto)?;
    loop {
      let token = reader.next("schema option")?;
      if token.eq_ignore_ascii_case("ON") {
        let kind = reader.next("ON kind")?;
        schema.on = OnKind::from_name(kind)
          .ok_or_else(|| Error::Schema(Box::from("ON only accepts HASH or JSON")))?;
      } else if token.eq_ignore_ascii_case("PREFIX") {
        let cnt = reader.usize("PREFIX count")?;
        for _ in 0..cnt {
          if schema.prefix_li.len() >= MAX_PREFIX_CNT {
            return Err(Error::Schema(Box::from("too many index prefixes")));
          }
          schema
            .prefix_li
            .push(Box::from(reader.next("PREFIX value")?.as_bytes()));
        }
      } else if token.eq_ignore_ascii_case("LANGUAGE") {
        let raw = reader.next("LANGUAGE value")?;
        schema.tokenizer =
          TsConfig::from_name(raw).ok_or_else(|| Error::Schema(Box::from("unknown language")))?;
      } else if token.eq_ignore_ascii_case("SCHEMA") {
        break;
      } else if token.eq_ignore_ascii_case("NOHL") {
        // Highlighting is not implemented, so the RediSearch no-op is accepted.
      } else {
        return Err(Error::Schema(Box::from("unknown create option")));
      }
    }
    while reader.has_next() {
      let spec = parse_field(&mut reader)?;
      schema.push(spec)?;
    }
    if schema.field_li.is_empty() {
      return Err(Error::Schema(Box::from("schema declares no field")));
    }
    Ok(schema)
  }

  /// Parses one `FT.ALTER ... SCHEMA ADD` field declaration.
  pub fn parse_field_li(arg_li: &[&str]) -> Result<FieldSpec> {
    let mut reader = ArgReader::new(arg_li);
    let spec = parse_field(&mut reader)?;
    if reader.has_next() {
      return Err(Error::Schema(Box::from("trailing FT.ALTER field input")));
    }
    Ok(spec)
  }
}

/// Parses one field declaration.
fn parse_field(reader: &mut ArgReader<'_>) -> Result<FieldSpec> {
  let first = reader.next("field name")?;
  let source = if first.starts_with('$') {
    FieldSource::Json(parse_json_path(first)?)
  } else {
    FieldSource::Key(Box::from(first))
  };
  // An alias names the query attribute independently of the source field, so
  // one source field can be indexed as several typed attributes.
  let name = if reader.peek_is("AS") {
    reader.next("AS")?;
    Box::from(reader.next("field alias")?)
  } else {
    Box::from(first)
  };
  let kind = reader.next("field type")?;
  if kind.eq_ignore_ascii_case("TEXT") {
    parse_text_field(reader, name, source)
  } else if kind.eq_ignore_ascii_case("TAG") {
    parse_tag_field(reader, name, source)
  } else if kind.eq_ignore_ascii_case("NUMERIC") {
    parse_numeric_field(reader, name, source)
  } else if kind.eq_ignore_ascii_case("VECTOR") {
    parse_vector_field(reader, name, source)
  } else {
    Err(Error::Schema(Box::from("unknown field type")))
  }
}

fn parse_text_field(
  reader: &mut ArgReader<'_>,
  name: Box<str>,
  source: FieldSource,
) -> Result<FieldSpec> {
  let mut weight = 1.0_f32;
  let mut sortable = false;
  let mut no_index = false;
  let mut no_stem = false;
  loop {
    if reader.peek_is("WEIGHT") {
      reader.next("WEIGHT")?;
      weight = reader
        .next("WEIGHT value")?
        .parse::<f32>()
        .map_err(|_| Error::Schema(Box::from("invalid text weight")))?;
    } else if reader.peek_is("SORTABLE") {
      reader.next("SORTABLE")?;
      sortable = true;
    } else if reader.peek_is("NOINDEX") {
      reader.next("NOINDEX")?;
      no_index = true;
    } else if reader.peek_is("NOSTEM") {
      reader.next("NOSTEM")?;
      no_stem = true;
    } else if reader.peek_is("UNF") {
      reader.next("UNF")?;
      if !sortable {
        return Err(Error::Schema(Box::from("UNF requires SORTABLE")));
      }
    } else {
      break;
    }
  }
  Ok(FieldSpec {
    name,
    kind: FieldKind::Text { weight },
    source,
    sortable,
    no_index,
    no_stem,
  })
}

fn parse_tag_field(
  reader: &mut ArgReader<'_>,
  name: Box<str>,
  source: FieldSource,
) -> Result<FieldSpec> {
  let mut separator = Box::<str>::from(",");
  let mut case_sensitive = false;
  let mut sortable = false;
  let mut no_index = false;
  loop {
    if reader.peek_is("SEPARATOR") {
      reader.next("SEPARATOR")?;
      separator = Box::from(reader.next("SEPARATOR value")?);
    } else if reader.peek_is("CASESENSITIVE") {
      reader.next("CASESENSITIVE")?;
      case_sensitive = true;
    } else if reader.peek_is("SORTABLE") {
      reader.next("SORTABLE")?;
      sortable = true;
    } else if reader.peek_is("NOINDEX") {
      reader.next("NOINDEX")?;
      no_index = true;
    } else if reader.peek_is("UNF") {
      reader.next("UNF")?;
      if !sortable {
        return Err(Error::Schema(Box::from("UNF requires SORTABLE")));
      }
    } else {
      break;
    }
  }
  Ok(FieldSpec {
    name,
    kind: FieldKind::Tag {
      separator,
      case_sensitive,
    },
    source,
    sortable,
    no_index,
    no_stem: false,
  })
}

fn parse_numeric_field(
  reader: &mut ArgReader<'_>,
  name: Box<str>,
  source: FieldSource,
) -> Result<FieldSpec> {
  let mut sortable = false;
  let mut no_index = false;
  while let Some(token) = reader.peek() {
    if token.eq_ignore_ascii_case("SORTABLE") {
      let _ = reader.next("SORTABLE");
      sortable = true;
    } else if token.eq_ignore_ascii_case("NOINDEX") {
      let _ = reader.next("NOINDEX");
      no_index = true;
    } else if token.eq_ignore_ascii_case("UNF") {
      let _ = reader.next("UNF");
      if !sortable {
        return Err(Error::Schema(Box::from("UNF requires SORTABLE")));
      }
    } else {
      break;
    }
  }
  Ok(FieldSpec {
    name,
    kind: FieldKind::Numeric,
    source,
    sortable,
    no_index,
    no_stem: false,
  })
}

fn parse_vector_field(
  reader: &mut ArgReader<'_>,
  name: Box<str>,
  source: FieldSource,
) -> Result<FieldSpec> {
  let algo_name = reader.next("VECTOR algorithm")?;
  let algo = VectorAlgo::from_name(algo_name)
    .ok_or_else(|| Error::Schema(Box::from("unknown vector algorithm")))?;
  let attr_cnt = reader.usize("VECTOR attribute count")?;
  if !attr_cnt.is_multiple_of(2) {
    return Err(Error::Schema(Box::from(
      "VECTOR attribute count must be even",
    )));
  }
  let mut dim = None;
  let mut metric = None;
  let mut m = DEFAULT_HNSW_M;
  let mut ef_construction = DEFAULT_HNSW_EF_CONSTRUCTION;
  let mut ef_runtime = DEFAULT_HNSW_EF_RUNTIME;
  let mut consumed = 0_usize;
  while consumed < attr_cnt {
    let attr = reader.next("VECTOR attribute")?;
    let value = reader.next("VECTOR attribute value")?;
    consumed += 2;
    if attr.eq_ignore_ascii_case("TYPE") {
      if !value.eq_ignore_ascii_case("FLOAT32") {
        return Err(Error::Schema(Box::from(
          "only FLOAT32 vectors are supported",
        )));
      }
    } else if attr.eq_ignore_ascii_case("DIM") {
      dim = Some(
        value
          .parse::<usize>()
          .map_err(|_| Error::Schema(Box::from("invalid vector dimension")))?,
      );
    } else if attr.eq_ignore_ascii_case("DISTANCE_METRIC") {
      metric = Some(
        parse_vector_metric(value)
          .ok_or_else(|| Error::Schema(Box::from("unknown distance metric")))?,
      );
    } else if attr.eq_ignore_ascii_case("EF_RUNTIME") {
      ef_runtime = value
        .parse::<usize>()
        .map_err(|_| Error::Schema(Box::from("invalid EF_RUNTIME")))?;
    } else if attr.eq_ignore_ascii_case("M") {
      m = value
        .parse::<usize>()
        .map_err(|_| Error::Schema(Box::from("invalid M")))?;
    } else if attr.eq_ignore_ascii_case("EF_CONSTRUCTION") {
      ef_construction = value
        .parse::<usize>()
        .map_err(|_| Error::Schema(Box::from("invalid EF_CONSTRUCTION")))?;
    } else {
      return Err(Error::Schema(Box::from("unknown vector attribute")));
    }
  }
  let dim = dim.ok_or_else(|| Error::Schema(Box::from("vector DIM is required")))?;
  let metric =
    metric.ok_or_else(|| Error::Schema(Box::from("vector DISTANCE_METRIC is required")))?;
  Ok(FieldSpec {
    name,
    kind: FieldKind::Vector {
      algo,
      dim,
      metric,
      m,
      ef_construction,
      ef_runtime,
    },
    source,
    sortable: false,
    no_index: false,
    no_stem: false,
  })
}

/// Parses one RFC 9535 style `$` path into object and array steps.
pub fn parse_json_path(raw: &str) -> Result<Vec<JsonStep>> {
  let mut rest = raw
    .strip_prefix('$')
    .ok_or_else(|| Error::Schema(Box::from("JSON path must start with `$`")))?;
  let mut step_li = Vec::new();
  while !rest.is_empty() {
    if step_li.len() >= MAX_JSON_STEP_CNT {
      return Err(Error::Schema(Box::from("JSON path is too deep")));
    }
    if let Some(tail) = rest.strip_prefix('.') {
      let end = tail.find(['.', '[']).unwrap_or(tail.len());
      if end == 0 {
        return Err(Error::Schema(Box::from("empty JSON path segment")));
      }
      step_li.push(JsonStep::Key(Box::from(&tail[..end])));
      rest = &tail[end..];
    } else if let Some(tail) = rest.strip_prefix('[') {
      let close = tail
        .find(']')
        .ok_or_else(|| Error::Schema(Box::from("unterminated JSON path index")))?;
      let inner = tail[..close].trim();
      if let Ok(index) = inner.parse::<usize>() {
        step_li.push(JsonStep::Index(index));
      } else {
        let key = inner.trim_matches('"').trim_matches('\'');
        if key.is_empty() {
          return Err(Error::Schema(Box::from("empty JSON path key")));
        }
        step_li.push(JsonStep::Key(Box::from(key)));
      }
      rest = &tail[close + 1..];
    } else {
      return Err(Error::Schema(Box::from("invalid JSON path")));
    }
  }
  if step_li.is_empty() {
    return Err(Error::Schema(Box::from("JSON path selects no field")));
  }
  Ok(step_li)
}

/// Rejects empty, oversized and whitespace-carrying index names.
pub fn validate_index_name(name: &str) -> Result<()> {
  if name.is_empty() || name.len() > MAX_INDEX_NAME_LEN {
    return Err(Error::InvalidName);
  }
  if name.chars().any(char::is_whitespace) {
    return Err(Error::InvalidName);
  }
  Ok(())
}
