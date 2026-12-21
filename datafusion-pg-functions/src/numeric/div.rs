//! PostgreSQL `div(y, x)` — integer quotient function.
//!
//! Per the [PostgreSQL manual](https://www.postgresql.org/docs/current/functions-math.html):
//!
//! > `div(y, x)` → integer quotient `y / x`
//!
//! Both arguments must be integers, so this evaluates exactly like `y / x`,
//! which truncates toward zero and raises an error on a zero divisor, as in
//! Postgres.

use datafusion::logical_expr::{Operator, ScalarUDF};

use super::util::BinaryOperatorUDF;

/// Create the PostgreSQL `div(y, x)` UDF.
pub fn create_div_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(BinaryOperatorUDF::new("div", Operator::Divide))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::AsArray;
    use datafusion::arrow::compute::cast;
    use datafusion::arrow::datatypes::{DataType, Int64Type};
    use datafusion::prelude::SessionContext;

    async fn run_i64(ctx: &SessionContext, sql: &str) -> Option<i64> {
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        let col = cast(batches[0].column(0), &DataType::Int64).unwrap();
        col.as_primitive::<Int64Type>().iter().next().unwrap()
    }

    #[tokio::test]
    async fn div_postgres_examples() {
        let ctx = SessionContext::new();
        ctx.register_udf(create_div_udf());

        // From the Postgres docs:
        //   div(9, 4)   = 2
        //   div(-9, 4)  = -2
        //   div(9, -4)  = -2
        //   div(-9, -4) = 2
        assert_eq!(run_i64(&ctx, "SELECT div(9, 4)").await, Some(2));
        assert_eq!(run_i64(&ctx, "SELECT div(-9, 4)").await, Some(-2));
        assert_eq!(run_i64(&ctx, "SELECT div(9, -4)").await, Some(-2));
        assert_eq!(run_i64(&ctx, "SELECT div(-9, -4)").await, Some(2));
    }
}
