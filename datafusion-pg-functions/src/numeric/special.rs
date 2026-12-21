//! PostgreSQL `erf`, `erfc`, `gamma`, `lgamma` — special functions.
//!
//! These four functions live in PostgreSQL's "Mathematical Functions" table
//! but DataFusion does not ship them. They are all scalar, take one float
//! argument, and return one float.
//!
//! # Implementation
//!
//! We use [`libm`] for the underlying numeric routines so the crate links
//! against `libc` on Unix platforms (where these are direct `erf`/`erfc`/
//! `lgamma`/`tgamma` symbols) and gets pure-Rust implementations elsewhere.
//!
//! | PG name  | libm function     | Notes                                   |
//! |----------|-------------------|-----------------------------------------|
//! | `erf(x)`   | `erf(f64)`        | error function                          |
//! | `erfc(x)`  | `erfc(f64)`       | `1.0 - erf(x)` (computed directly)      |
//! | `gamma(x)` | `tgamma(f64)`     | true gamma function                     |
//! | `lgamma(x)`| `lgamma(f64)`     | natural log of `|gamma(x)|`             |
//!
//! Postgres's `gamma(0)` returns `Infinity` and `gamma(-integer)` returns
//! `NaN` or raises an error depending on platform; we match libm's behavior.

use super::util::float_unary_udf;

float_unary_udf!(
    /// PostgreSQL `erf(x)` — Gauss error function.
    ErfUDF,
    create_erf_udf,
    "erf",
    f64_op = libm::erf
);

float_unary_udf!(
    /// PostgreSQL `erfc(x)` — complementary error function `1 - erf(x)`.
    ErfcUDF,
    create_erfc_udf,
    "erfc",
    f64_op = libm::erfc
);

float_unary_udf!(
    /// PostgreSQL `gamma(x)` — true gamma function.
    GammaUDF,
    create_gamma_udf,
    "gamma",
    f64_op = libm::tgamma
);

float_unary_udf!(
    /// PostgreSQL `lgamma(x)` — natural log of `|gamma(x)|`.
    LgammaUDF,
    create_lgamma_udf,
    "lgamma",
    f64_op = |x| libm::lgamma_r(x).0
);

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::AsArray;
    use datafusion::arrow::datatypes::Float64Type;
    use datafusion::prelude::SessionContext;

    async fn run_f64(ctx: &SessionContext, sql: &str) -> Option<f64> {
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        batches[0]
            .column(0)
            .as_primitive::<Float64Type>()
            .iter()
            .next()
            .unwrap()
    }

    fn ctx_with_all() -> SessionContext {
        let ctx = SessionContext::new();
        for udf in [
            create_erf_udf(),
            create_erfc_udf(),
            create_gamma_udf(),
            create_lgamma_udf(),
        ] {
            ctx.register_udf(udf);
        }
        ctx
    }

    #[tokio::test]
    async fn known_values() {
        let ctx = ctx_with_all();

        // erf(0) = 0, erf(inf) = 1
        assert!(run_f64(&ctx, "SELECT erf(0)").await.unwrap().abs() < 1e-12);
        // erfc(x) = 1 - erf(x); erfc(0) = 1
        assert!((run_f64(&ctx, "SELECT erfc(0)").await.unwrap() - 1.0).abs() < 1e-12);
        // gamma(n) = (n-1)! for positive integers; gamma(5) = 4! = 24
        assert!((run_f64(&ctx, "SELECT gamma(5)").await.unwrap() - 24.0).abs() < 1e-9);
        // lgamma(5) = ln(24) ≈ 3.178
        assert!((run_f64(&ctx, "SELECT lgamma(5)").await.unwrap() - 24.0_f64.ln()).abs() < 1e-9);
    }

    #[tokio::test]
    async fn null_propagates() {
        let ctx = ctx_with_all();
        assert_eq!(
            run_f64(&ctx, "SELECT erf(CAST(NULL AS DOUBLE))").await,
            None
        );
    }
}
