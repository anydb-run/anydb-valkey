use super::*;

pub(super) struct PipelinePlan {
  pub(super) required_field_li: Option<Vec<Box<str>>>,
  output_allow: Option<BTreeSet<Box<str>>>,
}

impl PipelinePlan {
  pub(super) fn analyze(pipeline: &AggPipeline) -> Self {
    let mut required: BTreeSet<Box<str>> = BTreeSet::new();
    let mut computed: BTreeSet<Box<str>> = BTreeSet::new();
    let mut doc_visible: Option<BTreeSet<Box<str>>> = None;
    let mut doc_live = true;
    for stage in &pipeline.stage_li {
      match stage {
        AggStage::Group(group) => {
          if doc_live {
            let mut add = |name: &str| require_field(&mut required, &computed, name);
            for field in &group.field_li {
              add(field);
            }
            for spec in &group.reduce_li {
              reduce_field_li(spec, &mut add);
            }
          }
          computed.clear();
          for field in &group.field_li {
            computed.insert(field.clone());
          }
          for spec in &group.reduce_li {
            computed.insert(spec.alias.clone());
          }
          doc_live = false;
          doc_visible = Some(BTreeSet::new());
        }
        AggStage::ReduceAll(reduce_li) => {
          if doc_live {
            let mut add = |name: &str| require_field(&mut required, &computed, name);
            for spec in reduce_li {
              reduce_field_li(spec, &mut add);
            }
          }
          computed.clear();
          for spec in reduce_li {
            computed.insert(spec.alias.clone());
          }
          doc_live = false;
          doc_visible = Some(BTreeSet::new());
        }
        AggStage::Apply(apply) => {
          if doc_live {
            let mut add = |name: &str| require_field(&mut required, &computed, name);
            visit_expr_field(&apply.expr, &mut add);
          }
          computed.insert(apply.alias.clone());
        }
        AggStage::Filter(expr) => {
          if doc_live {
            let mut add = |name: &str| require_field(&mut required, &computed, name);
            visit_expr_field(expr, &mut add);
          }
        }
        AggStage::Sort(sort_li) => {
          if doc_live {
            for spec in sort_li {
              require_field(&mut required, &computed, &spec.field);
            }
          }
        }
        AggStage::Load(load) => match load {
          None => doc_visible = None,
          Some(field_li) => {
            let set = doc_visible.get_or_insert_with(BTreeSet::new);
            for field in field_li.iter() {
              set.insert(field.clone());
            }
          }
        },
        AggStage::Limit(_) => {}
      }
    }
    let required_field_li = if doc_live {
      match &doc_visible {
        None => None,
        Some(visible) => {
          for field in visible {
            if !computed.contains(field) {
              required.insert(field.clone());
            }
          }
          Some(required.into_iter().collect())
        }
      }
    } else {
      Some(required.into_iter().collect())
    };
    let output_allow = doc_visible.map(|mut allow| {
      if pipeline.add_scores {
        allow.insert(Box::from(SCORE_FIELD));
      }
      for field in &computed {
        allow.insert(field.clone());
      }
      allow
    });
    Self {
      required_field_li,
      output_allow,
    }
  }

  pub(super) fn filter_output(&self, row_li: &mut [AggRow]) {
    let Some(allow) = &self.output_allow else {
      return;
    };
    for row in row_li {
      row.value_map.retain(|name, _| allow.contains(name));
    }
  }
}

fn require_field(required: &mut BTreeSet<Box<str>>, computed: &BTreeSet<Box<str>>, name: &str) {
  if !computed.contains(name) {
    required.insert(Box::from(name));
  }
}

fn reduce_field_li(spec: &ReduceSpec, add: &mut impl FnMut(&str)) {
  if spec.func != ReduceFunc::Count
    && let Some(field) = &spec.field
  {
    add(field);
  }
}

fn visit_expr_field(expr: &Expr, visit: &mut impl FnMut(&str)) {
  match expr {
    Expr::Field(name) => visit(name),
    Expr::Literal(_) => {}
    Expr::Unary(_, inner) => visit_expr_field(inner, visit),
    Expr::Binary(_, left, right) => {
      visit_expr_field(left, visit);
      visit_expr_field(right, visit);
    }
    Expr::Func(_, arg_li) => {
      for arg in arg_li {
        visit_expr_field(arg, visit);
      }
    }
  }
}
