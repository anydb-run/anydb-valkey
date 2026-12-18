use super::*;

pub(super) fn apply_stage(mut row_li: Vec<AggRow>, stage: &AggStage) -> Result<Vec<AggRow>> {
  match stage {
    AggStage::Group(group) => group_row_li(row_li, &group.field_li, &group.reduce_li),
    AggStage::ReduceAll(reduce_li) => reduce_all_row_li(row_li, reduce_li),
    AggStage::Apply(apply) => {
      let (alias, expr) = (&apply.alias, &apply.expr);
      for row in &mut row_li {
        cpu::checkpoint()?;
        let value = expr.eval(&row.value_map);
        row.value_map.insert(alias.clone(), value);
      }
      Ok(row_li)
    }
    AggStage::Filter(expr) => {
      row_li.retain(|row| expr.eval(&row.value_map).truthy());
      Ok(row_li)
    }
    AggStage::Sort(sort_li) => {
      row_li.sort_by(|left, right| compare_row(left, right, sort_li));
      Ok(row_li)
    }
    AggStage::Limit(limit) => {
      let page = row_li
        .into_iter()
        .skip(limit.offset)
        .take(limit.num)
        .collect();
      Ok(page)
    }
    AggStage::Load(_) => Ok(row_li),
  }
}

fn group_row_li(
  row_li: Vec<AggRow>,
  field_li: &[Box<str>],
  reduce_li: &[ReduceSpec],
) -> Result<Vec<AggRow>> {
  let mut group_map: BTreeMap<Vec<AggValue>, Vec<ReducerState>> = BTreeMap::new();
  for row in row_li {
    cpu::checkpoint()?;
    let key: Vec<AggValue> = field_li
      .iter()
      .map(|field| row.value_map.get(field).cloned().unwrap_or(AggValue::Null))
      .collect();
    match group_map.entry(key) {
      Entry::Occupied(mut entry) => {
        for (state, spec) in entry.get_mut().iter_mut().zip(reduce_li) {
          state.update(spec, &row.value_map);
        }
      }
      Entry::Vacant(entry) => {
        let mut state_li = Vec::with_capacity(reduce_li.len());
        for spec in reduce_li {
          let mut state = ReducerState::new(spec);
          state.update(spec, &row.value_map);
          state_li.push(state);
        }
        entry.insert(state_li);
      }
    }
  }
  let mut out = Vec::with_capacity(group_map.len());
  for (key, state_li) in group_map {
    cpu::checkpoint()?;
    let mut value_map = BTreeMap::new();
    for (field, value) in field_li.iter().zip(key) {
      value_map.insert(field.clone(), value);
    }
    for (spec, state) in reduce_li.iter().zip(state_li) {
      cpu::checkpoint()?;
      value_map.insert(spec.alias.clone(), state.finish());
    }
    out.push(AggRow { value_map });
  }
  Ok(out)
}

fn reduce_all_row_li(row_li: Vec<AggRow>, reduce_li: &[ReduceSpec]) -> Result<Vec<AggRow>> {
  let mut state_li = Vec::with_capacity(reduce_li.len());
  for spec in reduce_li {
    state_li.push(ReducerState::new(spec));
  }
  for row in row_li {
    cpu::checkpoint()?;
    for (state, spec) in state_li.iter_mut().zip(reduce_li) {
      state.update(spec, &row.value_map);
    }
  }
  let mut value_map = BTreeMap::new();
  for (spec, state) in reduce_li.iter().zip(state_li) {
    cpu::checkpoint()?;
    value_map.insert(spec.alias.clone(), state.finish());
  }
  Ok(vec![AggRow { value_map }])
}

/// Incremental state of one reducer over a group stream.
enum ReducerState {
  Count(usize),
  CountDistinct(HashSet<AggValue>),
  Sum(f64),
  Avg { total: f64, cnt: usize },
  Min(Option<f64>),
  Max(Option<f64>),
  StdDev { total: f64, square: f64, cnt: usize },
  Var { total: f64, square: f64, cnt: usize },
  Null,
}

impl ReducerState {
  fn new(spec: &ReduceSpec) -> Self {
    match spec.func {
      ReduceFunc::Count => Self::Count(0),
      ReduceFunc::CountDistinct if spec.field.is_some() => Self::CountDistinct(HashSet::new()),
      ReduceFunc::Sum if spec.field.is_some() => Self::Sum(0.0),
      ReduceFunc::Avg if spec.field.is_some() => Self::Avg { total: 0.0, cnt: 0 },
      ReduceFunc::Min if spec.field.is_some() => Self::Min(None),
      ReduceFunc::Max if spec.field.is_some() => Self::Max(None),
      ReduceFunc::StdDev if spec.field.is_some() => Self::StdDev {
        total: 0.0,
        square: 0.0,
        cnt: 0,
      },
      ReduceFunc::Var if spec.field.is_some() => Self::Var {
        total: 0.0,
        square: 0.0,
        cnt: 0,
      },
      _ => Self::Null,
    }
  }

  fn update(&mut self, spec: &ReduceSpec, value_map: &BTreeMap<Box<str>, AggValue>) {
    match self {
      Self::Count(cnt) => *cnt += 1,
      Self::CountDistinct(seen) => {
        let Some(field) = &spec.field else {
          return;
        };
        if let Some(value) = value_map.get(field)
          && !matches!(value, AggValue::Null)
        {
          seen.insert(value.clone());
        }
      }
      Self::Sum(total) => {
        if let Some(field) = &spec.field
          && let Some(value) = value_map.get(field).and_then(AggValue::as_number)
        {
          *total += value;
        }
      }
      Self::Avg { total, cnt } => {
        if let Some(field) = &spec.field
          && let Some(value) = value_map.get(field).and_then(AggValue::as_number)
        {
          *total += value;
          *cnt += 1;
        }
      }
      Self::Min(extreme) => {
        if let Some(field) = &spec.field
          && let Some(value) = value_map.get(field).and_then(AggValue::as_number)
        {
          *extreme = Some(match *extreme {
            None => value,
            Some(current) => current.min(value),
          });
        }
      }
      Self::Max(extreme) => {
        if let Some(field) = &spec.field
          && let Some(value) = value_map.get(field).and_then(AggValue::as_number)
        {
          *extreme = Some(match *extreme {
            None => value,
            Some(current) => current.max(value),
          });
        }
      }
      Self::StdDev { total, square, cnt } | Self::Var { total, square, cnt } => {
        if let Some(field) = &spec.field
          && let Some(value) = value_map.get(field).and_then(AggValue::as_number)
        {
          *total += value;
          *square += value * value;
          *cnt += 1;
        }
      }
      Self::Null => {}
    }
  }

  fn finish(self) -> AggValue {
    match self {
      Self::Count(cnt) => AggValue::Number(cnt as f64),
      Self::CountDistinct(seen) => AggValue::Number(seen.len() as f64),
      Self::Sum(total) => AggValue::Number(total),
      Self::Avg { total, cnt } if cnt > 0 => AggValue::Number(total / cnt as f64),
      Self::Min(extreme) | Self::Max(extreme) => extreme.map_or(AggValue::Null, AggValue::Number),
      Self::StdDev { total, square, cnt } if cnt > 0 => AggValue::Number(
        ((square / cnt as f64) - (total / cnt as f64).powi(2))
          .max(0.0)
          .sqrt(),
      ),
      Self::Var { total, square, cnt } if cnt > 0 => {
        AggValue::Number((square / cnt as f64) - (total / cnt as f64).powi(2))
      }
      _ => AggValue::Null,
    }
  }
}

pub(super) fn compare_row(left: &AggRow, right: &AggRow, sort_li: &[SortSpec]) -> Ordering {
  for spec in sort_li {
    let left_value = left.value_map.get(&spec.field);
    let right_value = right.value_map.get(&spec.field);
    let order = match (left_value, right_value) {
      (None, None) => Ordering::Equal,
      (None, Some(_)) => Ordering::Greater,
      (Some(_), None) => Ordering::Less,
      (Some(left), Some(right)) => {
        let order = left.cmp(right);
        if spec.order == SortOrder::Desc {
          order.reverse()
        } else {
          order
        }
      }
    };
    if order != Ordering::Equal {
      return order;
    }
  }
  Ordering::Equal
}

/// Keeps and sorts only the `offset + num` window of one sort stage.
pub(super) fn sort_limit_row_li(
  row_li: Vec<AggRow>,
  sort_li: &[SortSpec],
  limit: Limit,
) -> Result<Vec<AggRow>> {
  top_k_row_li(row_li, limit, |left, right| {
    compare_row(left, right, sort_li)
  })
}

pub(super) fn top_k_row_li(
  mut row_li: Vec<AggRow>,
  limit: Limit,
  compare: impl Fn(&AggRow, &AggRow) -> Ordering,
) -> Result<Vec<AggRow>> {
  if limit.num == 0 || limit.offset >= row_li.len() {
    return Ok(Vec::new());
  }
  let window = limit.offset.saturating_add(limit.num);
  if window >= row_li.len() {
    row_li.sort_by(|left, right| compare(left, right));
    return Ok(
      row_li
        .into_iter()
        .skip(limit.offset)
        .take(limit.num)
        .collect(),
    );
  }
  let rank = |left: &(AggRow, usize), right: &(AggRow, usize)| {
    compare(&left.0, &right.0).then_with(|| left.1.cmp(&right.1))
  };
  let mut heap: Vec<(AggRow, usize)> = Vec::with_capacity(window);
  for (idx, row) in row_li.into_iter().enumerate() {
    cpu::checkpoint()?;
    if heap.len() < window {
      heap.push((row, idx));
      let last = heap.len() - 1;
      heap_sift_up(&mut heap, last, &rank);
    } else {
      let candidate = (row, idx);
      if rank(&candidate, &heap[0]) == Ordering::Less {
        heap[0] = candidate;
        heap_sift_down(&mut heap, 0, &rank);
      }
    }
  }
  heap.sort_unstable_by(|left, right| rank(left, right));
  Ok(
    heap
      .into_iter()
      .skip(limit.offset)
      .take(limit.num)
      .map(|(row, _)| row)
      .collect(),
  )
}

fn heap_sift_up(
  heap: &mut [(AggRow, usize)],
  mut pos: usize,
  rank: &impl Fn(&(AggRow, usize), &(AggRow, usize)) -> Ordering,
) {
  while pos > 0 {
    let parent = (pos - 1) / 2;
    if rank(&heap[pos], &heap[parent]) == Ordering::Greater {
      heap.swap(pos, parent);
      pos = parent;
    } else {
      break;
    }
  }
}

fn heap_sift_down(
  heap: &mut [(AggRow, usize)],
  mut pos: usize,
  rank: &impl Fn(&(AggRow, usize), &(AggRow, usize)) -> Ordering,
) {
  let len = heap.len();
  loop {
    let left = pos * 2 + 1;
    if left >= len {
      break;
    }
    let right = left + 1;
    let child = if right < len && rank(&heap[right], &heap[left]) == Ordering::Greater {
      right
    } else {
      left
    };
    if rank(&heap[child], &heap[pos]) == Ordering::Greater {
      heap.swap(pos, child);
      pos = child;
    } else {
      break;
    }
  }
}
