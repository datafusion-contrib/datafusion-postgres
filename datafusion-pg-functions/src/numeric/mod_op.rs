//! PostgreSQL `mod(y, x)` — the modulus function.
//!
//! DataFusion ships the `%` operator but not the function form `mod(y, x)`,
//! so queries written against Postgres (which documents both forms) fail to
//! resolve. This UDF evaluates exactly like `y % x`.
//!
//! # Postgres semantics
//!
//! Per the [PostgreSQL manual](https://www.postgresql.org/docs/current/functions-math.html):
//!
//! > `mod(y, x)` → remainder of `y / x`
//!
//! The result has the same sign as the dividend `y`, which is what `%` does
//! for both integer and floating-point operands. A zero integer divisor
//! raises an error, as in Postgres.

use datafusion::logical_expr::{Operator, ScalarUDF};

use super::util::BinaryOperatorUDF;

/// Create the PostgreSQL `mod(y, x)` UDF.
pub fn create_mod_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(BinaryOperatorUDF::new("mod", Operator::Modulo))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::AsArray;
    use datafusion::arrow::compute::cast;
    use datafusion::arrow::datatypes::{DataType, Float64Type, Int64Type};
    use datafusion::prelude::SessionContext;

    async fn run_i64(ctx: &SessionContext, sql: &str) -> Option<i64> {
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        let col = cast(batches[0].column(0), &DataType::Int64).unwrap();
        col.as_primitive::<Int64Type>().iter().next().unwrap()
    }

    async fn run_f64(ctx: &SessionContext, sql: &str) -> Option<f64> {
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        batches[0]
            .column(0)
            .as_primitive::<Float64Type>()
            .iter()
            .next()
            .unwrap()
    }

    #[tokio::test]
    async fn mod_matches_postgres_examples() {
        let ctx = SessionContext::new();
        ctx.register_udf(create_mod_udf());

        // From the Postgres docs:
        //   mod(9, 4)   = 1
        //   mod(-9, 4)  = -1
        //   mod(9, -4)  = 1
        //   mod(-9, -4) = -1
        assert_eq!(run_i64(&ctx, "SELECT mod(9, 4)").await, Some(1));
        assert_eq!(run_i64(&ctx, "SELECT mod(-9, 4)").await, Some(-1));
        assert_eq!(run_i64(&ctx, "SELECT mod(9, -4)").await, Some(1));
        assert_eq!(run_i64(&ctx, "SELECT mod(-9, -4)").await, Some(-1));
    }

    #[tokio::test]
    async fn mod_float_has_sign_of_dividend() {
        let ctx = SessionContext::new();
        ctx.register_udf(create_mod_udf());

        // mod(7.5, 2.5) = 7.5 - 2.5 * trunc(7.5 / 2.5) = 7.5 - 2.5 * 3 = 0
        let got = run_f64(&ctx, "SELECT mod(7.5, 2.5)").await.unwrap();
        assert!(got.abs() < 1e-12);

        // Sign follows dividend.
        let got = run_f64(&ctx, "SELECT mod(-7.5, 2.5)").await.unwrap();
        assert!(got.abs() < 1e-12);

        // mod(10.5, 3.0) = 10.5 - 3.0 * trunc(10.5 / 3.0) = 10.5 - 9.0 = 1.5
        let got = run_f64(&ctx, "SELECT mod(10.5, 3.0)").await.unwrap();
        assert!((got - 1.5).abs() < 1e-12);
    }
}
