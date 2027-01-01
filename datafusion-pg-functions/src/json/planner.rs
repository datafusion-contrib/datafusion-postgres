//! DataFusion [`ExprPlanner`] rewriting PostgreSQL JSON binary operators
//! (`->`, `->>`, `#>`, `#>>`, `@>`, `<@`) onto their backing UDFs.

use std::sync::Arc;

use datafusion::common::{DFSchema, Result};
use datafusion::logical_expr::ScalarUDF;
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::prelude::Expr;
use datafusion::sql::sqlparser::ast::BinaryOperator;

use super::extract_path::{create_json_extract_path_text_udf, create_json_extract_path_udf};
use super::operators::{create_json_get_text_udf, create_json_get_udf, create_jsonb_contains_udf};

#[derive(Debug, Clone)]
pub struct JsonExprPlanner {
    json_get: Arc<ScalarUDF>,
    json_get_text: Arc<ScalarUDF>,
    json_extract_path: Arc<ScalarUDF>,
    json_extract_path_text: Arc<ScalarUDF>,
    jsonb_contains: Arc<ScalarUDF>,
}

impl Default for JsonExprPlanner {
    fn default() -> Self {
        Self::new()
    }
}

impl JsonExprPlanner {
    pub fn new() -> Self {
        Self {
            json_get: Arc::new(create_json_get_udf()),
            json_get_text: Arc::new(create_json_get_text_udf()),
            json_extract_path: Arc::new(create_json_extract_path_udf()),
            json_extract_path_text: Arc::new(create_json_extract_path_text_udf()),
            jsonb_contains: Arc::new(create_jsonb_contains_udf()),
        }
    }
}

impl ExprPlanner for JsonExprPlanner {
    fn plan_binary_op(
        &self,
        expr: RawBinaryExpr,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<RawBinaryExpr>> {
        let (func, args) = match &expr.op {
            BinaryOperator::Arrow => (&self.json_get, vec![expr.left, expr.right]),
            BinaryOperator::LongArrow => (&self.json_get_text, vec![expr.left, expr.right]),
            BinaryOperator::HashArrow => (&self.json_extract_path, vec![expr.left, expr.right]),
            BinaryOperator::HashLongArrow => {
                (&self.json_extract_path_text, vec![expr.left, expr.right])
            }
            BinaryOperator::AtArrow => (&self.jsonb_contains, vec![expr.left, expr.right]),
            // `a <@ b` is `b @> a`.
            BinaryOperator::ArrowAt => (&self.jsonb_contains, vec![expr.right, expr.left]),
            _ => return Ok(PlannerResult::Original(expr)),
        };
        let call = Expr::ScalarFunction(ScalarFunction::new_udf(Arc::clone(func), args));
        Ok(PlannerResult::Planned(call))
    }
}
