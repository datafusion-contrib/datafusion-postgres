//! PostgreSQL `random_normal(mean, stddev)` — normal-distributed random variate.
//!
//! Per the [PostgreSQL manual](https://www.postgresql.org/docs/current/functions-math.html#FUNCTIONS-MATH-RANDOM-TABLE):
//!
//! > `random_normal([mean, stddev])` → double precision
//! >
//! > Returns a random value from the normal distribution with the given
//! > `mean` (default 0.0) and `stddev` (default 1.0).
//!
//! The implementation uses the Box–Muller transform on top of `rand::random`,
//! matching Postgres's behavior for default arguments. Unlike the radian
//! trigonometric UDFs this function is **volatile** (each call yields a fresh
//! random value).
//!
//! # Argument handling
//!
//! DataFusion UDFs do not model arguments with defaults, so the signature
//! lists the `random_normal()`, `random_normal(mean)` and
//! `random_normal(mean, stddev)` forms. Like Postgres' strict function, a
//! NULL `mean` or `stddev` gives NULL.

use std::sync::Arc;

use datafusion::arrow::array::{AsArray, Float64Array};
use datafusion::arrow::datatypes::{DataType, Float64Type};
use datafusion::common::{Result, ScalarValue, exec_err};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use rand::{RngExt, rng};

use crate::coercion::float64_arg;

/// Create the PostgreSQL `random_normal()` UDF.
pub fn create_random_normal_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(RandomNormalUDF::default())
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct RandomNormalUDF {
    signature: Signature,
}

impl Default for RandomNormalUDF {
    fn default() -> Self {
        Self::new()
    }
}

impl RandomNormalUDF {
    pub fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    TypeSignature::Nullary,
                    TypeSignature::Coercible(vec![float64_arg()]),
                    TypeSignature::Coercible(vec![float64_arg(), float64_arg()]),
                ],
                Volatility::Volatile,
            ),
        }
    }
}

impl ScalarUDFImpl for RandomNormalUDF {
    fn name(&self) -> &str {
        "random_normal"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Float64)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        // One sample per row, like DataFusion's own `random()`, so that
        // `SELECT random_normal() FROM generate_series(1, 100)` returns 100
        // distinct samples rather than a single scalar.
        let len = args.number_rows;
        let param = |i: usize, default: f64| {
            let default = ColumnarValue::Scalar(ScalarValue::Float64(Some(default)));
            args.args.get(i).unwrap_or(&default).to_array(len)
        };
        let (mean, stddev) = (param(0, 0.0)?, param(1, 1.0)?);
        let mut rng = rng();
        let out = (mean.as_primitive::<Float64Type>().iter())
            .zip(stddev.as_primitive::<Float64Type>())
            .map(|(mean, stddev)| {
                let (Some(mean), Some(stddev)) = (mean, stddev) else {
                    return Ok(None);
                };
                if stddev < 0.0 {
                    return exec_err!("stddev must be non-negative, got {stddev}");
                }
                Ok(Some(mean + stddev * box_muller(&mut rng)))
            })
            .collect::<Result<Float64Array>>()?;
        Ok(ColumnarValue::Array(Arc::new(out)))
    }
}

/// Standard Box–Muller transform: produces a single N(0, 1) sample.
fn box_muller(rng: &mut impl RngExt) -> f64 {
    // Two independent uniforms in (0, 1]; rejection-sample u1 to avoid log(0).
    let u1: f64 = loop {
        let v = rng.random::<f64>();
        if v > f64::MIN_POSITIVE {
            break v;
        }
    };
    let u2: f64 = rng.random::<f64>();
    let r = (-2.0 * u1.ln()).sqrt();
    let theta = 2.0 * std::f64::consts::PI * u2;
    // Postgres uses a single sample per call; we discard the second variate.
    r * theta.cos()
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::SessionContext;

    async fn run_f64_list(ctx: &SessionContext, sql: &str) -> Vec<Option<f64>> {
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        batches[0]
            .column(0)
            .as_primitive::<Float64Type>()
            .iter()
            .collect()
    }

    #[tokio::test]
    async fn default_args_returns_finite_values() {
        let ctx = SessionContext::new();
        ctx.register_udf(create_random_normal_udf());

        let vals = run_f64_list(&ctx, "SELECT random_normal() FROM generate_series(1, 100)").await;
        assert_eq!(vals.len(), 100);
        assert!(vals.iter().all(|v| v.is_some()));
        // Sanity: at least one value should be far enough from 0 to confirm we
        // are not just returning 0 (the probability of all 100 being within
        // 0.001 of 0 is essentially zero).
        assert!(
            vals.iter().filter_map(|v| *v).any(|v| v.abs() > 0.001),
            "samples suspiciously close to zero"
        );
    }

    #[tokio::test]
    async fn explicit_mean_stddev_shifts_distribution() {
        let ctx = SessionContext::new();
        ctx.register_udf(create_random_normal_udf());

        let vals = run_f64_list(
            &ctx,
            "SELECT random_normal(100.0, 0.5) FROM generate_series(1, 1000)",
        )
        .await;
        let mean: f64 = vals.iter().filter_map(|v| *v).sum::<f64>() / vals.len() as f64;
        // Loose bounds: with N=1000 from N(100, 0.5), the sample mean is
        // within ~0.1 of 100 with overwhelming probability.
        assert!((mean - 100.0).abs() < 0.1, "got mean = {mean}");
    }

    #[tokio::test]
    async fn negative_stddev_errors() {
        let ctx = SessionContext::new();
        ctx.register_udf(create_random_normal_udf());

        let res = ctx
            .sql("SELECT random_normal(0.0, -1.0)")
            .await
            .unwrap()
            .collect()
            .await;
        assert!(
            res.is_err(),
            "negative stddev should be rejected at execution"
        );
    }
}
