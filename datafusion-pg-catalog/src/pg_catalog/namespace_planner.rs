//! DBeaver compares `pg_class.relnamespace` directly with schema names.
//! Resolve this before DataFusion coerces the string literal to an integer.

use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::{DFSchema, ExprSchema, Result};
use datafusion::datasource::{TableProvider, provider_as_source};
use datafusion::logical_expr::expr_fn::{in_subquery, not_in_subquery};
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::{Expr, LogicalPlanBuilder, col, lit};
use datafusion::sql::sqlparser::ast::BinaryOperator;

use super::oid_field::{OID_ALIAS_KEY, kind};

#[derive(Debug)]
pub(super) struct NamespacePlanner(pub Arc<dyn TableProvider>);

impl ExprPlanner for NamespacePlanner {
    fn plan_binary_op(
        &self,
        expr: RawBinaryExpr,
        schema: &DFSchema,
    ) -> Result<PlannerResult<RawBinaryExpr>> {
        let compare = match expr.op {
            BinaryOperator::Eq => in_subquery,
            BinaryOperator::NotEq => not_in_subquery,
            _ => return Ok(PlannerResult::Original(expr)),
        };
        let (column, value) = match (&expr.left, &expr.right) {
            (Expr::Column(c), Expr::Literal(v, _)) | (Expr::Literal(v, _), Expr::Column(c)) => {
                (c, v)
            }
            _ => return Ok(PlannerResult::Original(expr)),
        };
        // Don't infer semantics from a spelling like `relnamespace`: user
        // tables can have the same column name. Leave numeric strings, bind
        // parameters and explicit casts to the normal coercion path.
        if let Some(Some(name)) = value.try_as_str()
            && !name.bytes().all(|b| b.is_ascii_digit())
            && let Ok(field) = schema.field_from_column(column)
            && field.data_type() == &DataType::Int32
            && field
                .metadata()
                .get(OID_ALIAS_KEY)
                .is_some_and(|k| k == kind::REGNAMESPACE)
        {
            // Scan the live pg_namespace, not a snapshot of its OID cache.
            // Multiple catalogs can each expose a schema with the same name:
            // membership, not a scalar subquery with an arbitrary LIMIT 1.
            let namespaces = LogicalPlanBuilder::scan(
                "pg_catalog.pg_namespace",
                provider_as_source(self.0.clone()),
                None,
            )?
            .filter(col("nspname").eq(lit(name)))?
            .project([col("oid")])?
            .build()?;
            return Ok(PlannerResult::Planned(compare(
                Expr::Column(column.clone()),
                Arc::new(namespaces),
            )));
        }
        Ok(PlannerResult::Original(expr))
    }
}
