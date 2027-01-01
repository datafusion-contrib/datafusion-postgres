//! PostgreSQL's `ARRAY(subquery)`: an array built from the subquery's rows.
//!
//! ```sql
//! SELECT ARRAY(SELECT oid FROM pg_type ORDER BY oid DESC LIMIT 2)  -- {16400,16399}
//! ```
//!
//! DataFusion rejects the call (`Invalid function 'array'`): its array
//! constructor is `ARRAY[...]`, which takes a literal element list. The
//! construct is pervasive in catalog introspection, where tools gather a
//! table's columns, indexes or constraints into one value (`ARRAY(SELECT
//! attname FROM pg_attribute ...)`); pgAdmin's object tree and DataGrip both
//! rely on it (#178, #165).
//!
//! The subquery keeps its own `ORDER BY`, `LIMIT` and `DISTINCT`, so all that
//! is needed is an `array_agg` over its plan. Registering DataFusion's
//! `make_array` under the name `array` makes the call resolve so this planner
//! is consulted, and serves `ARRAY(expr, ...)`, PostgreSQL's other spelling of
//! an array literal. `array_agg` yields NULL for no rows where PostgreSQL
//! yields `{}`, so the result is coalesced to an empty list.

use std::sync::Arc;

use datafusion::common::ScalarValue;
use datafusion::common::{DFSchema, Result, plan_datafusion_err};
use datafusion::logical_expr::LogicalPlanBuilder;
use datafusion::logical_expr::expr::AggregateFunction;
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawScalarExpr};
use datafusion::logical_expr::{AggregateUDF, Expr, LogicalPlan, ScalarUDF, Subquery};
use datafusion::prelude::{col, lit};

/// DataFusion's canonical name for the array constructor.
const MAKE_ARRAY: &str = "make_array";

/// Plan `ARRAY(subquery)` as an aggregate over the subquery.
#[derive(Debug)]
pub(super) struct ArraySubqueryPlanner {
    array_agg: AggregateUDF,
}

impl ExprPlanner for ArraySubqueryPlanner {
    fn plan_scalar(
        &self,
        expr: RawScalarExpr,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<RawScalarExpr>> {
        // The function is reached under its canonical name, `make_array`.
        if expr.func.name() != MAKE_ARRAY {
            return Ok(PlannerResult::Original(expr));
        }
        let RawScalarExpr { args, .. } = expr;
        let [Expr::ScalarSubquery(subquery)] = args.as_slice() else {
            // `ARRAY(expr, ...)` is an array literal: DataFusion's make_array.
            return Ok(PlannerResult::Original(RawScalarExpr {
                func: Arc::new(make_array()),
                args,
            }));
        };
        Ok(PlannerResult::Planned(array_subquery(
            subquery.clone(),
            self.array_agg.clone(),
        )?))
    }
}

/// `array_agg` over the single column of `subquery`, empty when it has no rows.
///
/// The subquery's `ORDER BY` is the array's element order in PostgreSQL, so a
/// top-level `Sort` is peeled off and attached to the aggregate: an aggregate
/// without `ORDER BY` does not preserve its input's row order.
fn array_subquery(subquery: Subquery, array_agg: AggregateUDF) -> Result<Expr> {
    let plan = subquery.subquery.clone();
    // `LIMIT` applies to the rows before they are arrayed, so it stays in the
    // aggregate's input; the `ORDER BY` beneath it becomes the aggregate's.
    let (plan, limit) = match plan.as_ref() {
        LogicalPlan::Limit(limit) => (limit.input.clone(), Some(limit.clone())),
        _ => (plan, None),
    };
    let (input, order_by) = match plan.as_ref() {
        LogicalPlan::Sort(sort) => (sort.input.clone(), sort.expr.clone()),
        _ => (plan, vec![]),
    };

    let fields: Vec<_> = input.schema().fields().iter().cloned().collect();
    let [field] = fields.as_slice() else {
        return Err(plan_datafusion_err!(
            "ARRAY(subquery) requires a single column"
        ));
    };
    let element = field.as_ref().clone();
    // Rebuild the limit over the de-sorted input: its row set is unchanged,
    // since the sort's order now lives on the aggregate.
    let input: Arc<LogicalPlan> = match limit {
        Some(limit) => Arc::new(LogicalPlan::Limit(datafusion::logical_expr::Limit {
            skip: limit.skip,
            fetch: limit.fetch,
            input,
        })),
        None => input,
    };
    let aggregated = LogicalPlanBuilder::from(input)
        .aggregate(
            [] as [Expr; 0],
            [Expr::AggregateFunction(AggregateFunction::new_udf(
                Arc::new(array_agg),
                vec![col(element.name())],
                false,
                None,
                order_by,
                None,
            ))],
        )?
        .build()?;
    // array_agg gives NULL with no rows; PostgreSQL gives `{}`. `coalesce`
    // is a function, so DataFusion coerces the empty literal to the
    // aggregate's list type itself.
    let aggregate = aggregated.schema().field(0).name().clone();
    let empty = ScalarValue::List(ScalarValue::new_list(
        &[],
        element.data_type(),
        element.is_nullable(),
    ));
    let coalesced = LogicalPlanBuilder::from(aggregated)
        .project([coalesce_udf().call(vec![col(aggregate), lit(empty)])])?
        .build()?;
    // PostgreSQL names the column `array`; several in one projection must
    // not collide on a bare `(<subquery>)`.
    Ok(Expr::ScalarSubquery(Subquery {
        subquery: Arc::new(coalesced),
        outer_ref_columns: subquery.outer_ref_columns,
        spans: subquery.spans,
    })
    .alias("array"))
}

fn coalesce_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(datafusion::functions::core::coalesce::CoalesceFunc::default())
}

/// DataFusion's `make_array` under its PostgreSQL name.
fn make_array() -> ScalarUDF {
    ScalarUDF::new_from_impl(datafusion::functions_nested::make_array::MakeArray::default())
        .with_aliases(["array"])
}

/// Register `array(...)` and the planner that turns `ARRAY(subquery)` into an
/// aggregate over the subquery. Callers already hold the session's state
/// lock, so the function is looked up from `state` rather than the context.
pub(super) fn register(state: &mut datafusion::execution::SessionState) {
    use datafusion::logical_expr::registry::FunctionRegistry;
    let array_agg = (*state
        .udaf("array_agg")
        .expect("array_agg is a built-in aggregate"))
    .clone();
    state
        .register_udf(Arc::new(make_array()))
        .expect("the state accepts functions");
    state
        .register_expr_planner(Arc::new(ArraySubqueryPlanner { array_agg }))
        .expect("expr planners can always be registered");
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::SessionContext;

    #[test]
    fn make_array_alias_matches_the_canonical_name() {
        assert_eq!(make_array().name(), MAKE_ARRAY);
        assert!(make_array().aliases().contains(&"array".to_string()));
    }

    async fn query(sql: &str) -> Vec<Vec<Option<String>>> {
        let ctx = SessionContext::new();
        super::register(&mut ctx.state_ref().write());
        ctx.sql("CREATE TABLE t (oid INT, name TEXT)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        ctx.sql("INSERT INTO t VALUES (25, 'b'), (23, 'a'), (23, 'a'), (NULL, NULL)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        // The rewrite lives in the SQL compatibility parser the server uses.
        let statements = crate::sql::PostgresCompatibilityParser::new()
            .parse(sql)
            .unwrap();
        let statement = statements.into_iter().next().unwrap();
        let plan = ctx
            .state()
            .statement_to_plan(datafusion::sql::parser::Statement::Statement(Box::new(
                statement,
            )))
            .await
            .unwrap();
        let df = datafusion::prelude::DataFrame::new(ctx.state(), plan);
        let batches = df.collect().await.unwrap();
        (0..batches[0].num_rows())
            .map(|r| {
                (0..batches[0].num_columns())
                    .map(|c| {
                        Some(
                            ScalarValue::try_from_array(batches[0].column(c), r)
                                .unwrap()
                                .to_string(),
                        )
                    })
                    .collect()
            })
            .collect()
    }

    /// Expected values recorded from PostgreSQL 18.4. The end-to-end cases
    /// (`LIMIT`, NULL elements) live in datafusion-postgres's tests, which run
    /// through the same session setup as the server.
    #[tokio::test]
    async fn array_subquery_aggregates_rows_in_subquery_order() {
        assert_eq!(
            query("SELECT ARRAY(SELECT oid FROM t WHERE oid IS NOT NULL ORDER BY oid)").await,
            vec![vec![Some("[23, 23, 25]".into())]]
        );
        assert_eq!(
            query(
                "SELECT ARRAY(SELECT DISTINCT oid FROM t WHERE oid IS NOT NULL ORDER BY oid DESC)"
            )
            .await,
            vec![vec![Some("[25, 23]".into())]]
        );
        // No rows gives an empty array, not NULL.
        assert_eq!(
            query("SELECT ARRAY(SELECT oid FROM t WHERE oid > 100)").await,
            vec![vec![Some("[]".into())]]
        );
        // The array literal spellings still work.
        // Two rows have oid 23, so the literal spellings are checked twice.
        let literal = vec![
            Some("[1, 2]".into()),
            Some("[1]".into()),
            Some("[23]".into()),
        ];
        assert_eq!(
            query("SELECT ARRAY[1, 2], ARRAY(1), ARRAY(oid) FROM t WHERE oid = 23").await,
            vec![literal.clone(), literal]
        );
    }

    #[test]
    fn make_array_is_registered_under_array() {
        use datafusion::logical_expr::registry::FunctionRegistry;
        let ctx = SessionContext::new();
        super::register(&mut ctx.state_ref().write());
        let f = ctx.udf("array").unwrap();
        assert_eq!(f.name(), "make_array");
        assert!(f.aliases().contains(&"array".to_string()));
    }
}
