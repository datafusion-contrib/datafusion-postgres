//! PostgreSQL accepts a string literal wherever a boolean is expected:
//! `'t'::boolean`, `WHERE indisprimary = 'f'`. Catalog introspection written
//! for PostgreSQL relies on this everywhere, for example SQLAlchemy's index
//! reflection (`ix.indisprimary = 'f'`), which Superset, Airflow and pandas all
//! run through `Table(..., autoload_with=engine)`.
//!
//! DataFusion types a string literal as `Utf8`, so comparing it with a
//! `Boolean` column fails with "Cannot infer common argument type". Resolve
//! the literal to a boolean before that coercion, accepting exactly
//! PostgreSQL's boolean literal grammar and nothing else, so `= 'maybe'`
//! still fails the way PostgreSQL does.

use datafusion::arrow::datatypes::DataType;
use datafusion::common::{DFSchema, ExprSchema, Result};
use datafusion::logical_expr::expr_fn::binary_expr;
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::{Expr, Operator, lit};
use datafusion::sql::sqlparser::ast::BinaryOperator;

/// The spellings of `true` and `false` PostgreSQL accepts.
const TRUE: &[&str] = &["true", "t", "yes", "on", "1"];
const FALSE: &[&str] = &["false", "f", "no", "off", "0"];

/// A PostgreSQL boolean literal: a non-empty, case-insensitive prefix of one
/// of the spellings above. A prefix shared by both values (`o` of `on` and
/// `off`) is ambiguous and rejected, as PostgreSQL does, as is anything else.
fn boolean_literal(text: &str) -> Option<bool> {
    let lowered = text.trim_end().to_ascii_lowercase();
    let matches = |spellings: &[&str]| spellings.iter().any(|s| s.starts_with(&lowered));
    match (matches(TRUE), matches(FALSE)) {
        (true, false) => Some(true),
        (false, true) => Some(false),
        _ => None,
    }
}

/// The DataFusion operator for a SQL comparison, or `None` for anything else.
fn comparison(op: &BinaryOperator) -> Option<Operator> {
    Some(match op {
        BinaryOperator::Eq => Operator::Eq,
        BinaryOperator::NotEq => Operator::NotEq,
        BinaryOperator::Lt => Operator::Lt,
        BinaryOperator::LtEq => Operator::LtEq,
        BinaryOperator::Gt => Operator::Gt,
        BinaryOperator::GtEq => Operator::GtEq,
        _ => return None,
    })
}

/// Resolve string-literal comparisons with boolean columns.
#[derive(Debug, Default)]
pub(super) struct BooleanLiteralPlanner;

impl ExprPlanner for BooleanLiteralPlanner {
    fn plan_binary_op(
        &self,
        expr: RawBinaryExpr,
        schema: &DFSchema,
    ) -> Result<PlannerResult<RawBinaryExpr>> {
        let (column, literal) = match (&expr.left, &expr.right) {
            (Expr::Column(c), Expr::Literal(v, _)) | (Expr::Literal(v, _), Expr::Column(c)) => {
                (c, v)
            }
            _ => return Ok(PlannerResult::Original(expr)),
        };
        let Some(Some(text)) = literal.try_as_str() else {
            return Ok(PlannerResult::Original(expr));
        };
        if !schema
            .field_from_column(column)
            .is_ok_and(|field| field.data_type() == &DataType::Boolean)
        {
            return Ok(PlannerResult::Original(expr));
        }
        let Some(value) = boolean_literal(text) else {
            // Not a boolean literal: leave DataFusion's own error in place.
            return Ok(PlannerResult::Original(expr));
        };
        // Build the comparison with the literal resolved, keeping the
        // operator and the literal's position. Only comparison operators are
        // valid between booleans in PostgreSQL, as in DataFusion.
        let Some(op) = comparison(&expr.op) else {
            return Ok(PlannerResult::Original(expr));
        };
        let RawBinaryExpr { left, right, .. } = expr;
        let (left, right) = if matches!(left, Expr::Column(_)) {
            (left, lit(value))
        } else {
            (lit(value), right)
        };
        Ok(PlannerResult::Planned(binary_expr(left, op, right)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_postgres_boolean_literals() {
        for (text, value) in [
            ("t", Some(true)),
            ("T", Some(true)),
            ("true", Some(true)),
            ("TRUE", Some(true)),
            ("tru", Some(true)),
            ("yes", Some(true)),
            // PostgreSQL accepts any non-empty prefix of these, so `y` and `ye`.
            ("y", Some(true)),
            ("ye", Some(true)),
            ("on", Some(true)),
            ("1", Some(true)),
            ("f", Some(false)),
            ("false", Some(false)),
            ("no", Some(false)),
            ("n", Some(false)),
            ("off", Some(false)),
            ("0", Some(false)),
            ("f ", Some(false)),
        ] {
            assert_eq!(boolean_literal(text), value, "{text:?}");
        }
        // `o` is a prefix of both `on` and `off`: ambiguous, so rejected.
        for text in ["", "o", "maybe", "truex", "2", "truly"] {
            assert_eq!(boolean_literal(text), None, "{text:?}");
        }
    }
}
