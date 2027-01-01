//! DataFusion can execute IN subqueries in projections but not directly
//! in a Sort (e.g. Grafana orders tables by search-path membership).

use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::logical_expr::{Expr, LogicalPlan, Projection, col};
use datafusion::optimizer::analyzer::AnalyzerRule;

#[derive(Debug)]
pub(super) struct ProjectSortSubqueries;

impl AnalyzerRule for ProjectSortSubqueries {
    fn name(&self) -> &str {
        "project_sort_subqueries"
    }

    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> Result<LogicalPlan> {
        plan.transform_up_with_subqueries(|plan| {
            let LogicalPlan::Sort(mut sort) = plan else {
                return Ok(Transformed::no(plan));
            };
            let schema = sort.input.schema().clone();
            let mut keys = Vec::new();
            let mut index = 0;
            for key in &mut sort.expr {
                if key.expr.exists(|e| Ok(matches!(e, Expr::InSubquery(_))))? {
                    let name = loop {
                        let name = format!("__pg_sort_{index}");
                        index += 1;
                        if schema.fields_with_unqualified_name(&name).is_empty() {
                            break name;
                        }
                    };
                    let expr = std::mem::replace(&mut key.expr, col(&name));
                    keys.push(expr.alias(name));
                }
            }
            if keys.is_empty() {
                return Ok(Transformed::no(LogicalPlan::Sort(sort)));
            }
            // Compute the keys before sorting, then hide the extra columns.
            let mut columns: Vec<_> = schema.columns().into_iter().map(Expr::Column).collect();
            columns.extend(keys);
            sort.input = Arc::new(LogicalPlan::Projection(Projection::try_new(
                columns, sort.input,
            )?));
            Ok(Transformed::yes(LogicalPlan::Projection(
                Projection::new_from_schema(Arc::new(LogicalPlan::Sort(sort)), schema),
            )))
        })
        .map(|result| result.data)
    }
}
