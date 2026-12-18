use core::cell::Cell;

use super::{exec::*, *};

#[test]
fn sort_limit_bounds_comparisons_to_window() {
  let total = 4_096_usize;
  let spec = [SortSpec {
    field: Box::from("value"),
    order: SortOrder::Asc,
  }];
  let row_li: Vec<AggRow> = (0..total)
    .map(|idx| {
      let mut value_map = BTreeMap::new();
      value_map.insert(
        Box::from("value"),
        AggValue::Number(((idx * 7_919) % total) as f64),
      );
      AggRow { value_map }
    })
    .collect();
  let cmp_cnt = Cell::new(0_usize);
  let page = top_k_row_li(
    row_li.clone(),
    Limit { offset: 2, num: 6 },
    |left, right| {
      cmp_cnt.set(cmp_cnt.get() + 1);
      compare_row(left, right, &spec)
    },
  )
  .unwrap();
  let mut expected = row_li;
  expected.sort_by(|left, right| compare_row(left, right, &spec));
  let expected: Vec<AggRow> = expected.into_iter().skip(2).take(6).collect();
  assert_eq!(page, expected);
  assert!(
    cmp_cnt.get() < total * 4,
    "bounded top-k performed {} comparisons",
    cmp_cnt.get()
  );
}
