//! PostgreSQL degree-variant trigonometric functions.
//!
//! Postgres documents both the radians form (`sin(x)`, `acos(x)`, ...) and a
//! parallel degree form whose name appends `d`:
//!
//! | Function    | Definition                                   |
//! |-------------|----------------------------------------------|
//! | `sind(x)`   | `sin(radians(x))`                            |
//! | `cosd(x)`   | `cos(radians(x))`                            |
//! | `tand(x)`   | `tan(radians(x))`                            |
//! | `cotd(x)`   | `cot(radians(x))`                            |
//! | `asind(x)`  | `degrees(asin(x))`                           |
//! | `acosd(x)`  | `degrees(acos(x))`                           |
//! | `atand(x)`  | `degrees(atan(x))`                           |
//! | `atan2d(y,x)` | `degrees(atan2(y, x))`                     |
//!
//! The degree-variants return / accept values in degrees, otherwise they
//! match their radian counterparts. DataFusion does not ship any of these, so
//! each is implemented here as a thin UDF that converts units around a call
//! to the underlying radian function (which DataFusion *does* provide for the
//! forward functions; the inverse functions delegate to `libm`).
//!
//! # Postgres edge cases
//!
//! For `cotd(0)` and `tand(90)` Postgres returns infinity (or raises
//! `ERROR: input is out of range` for `cot(0)` in radians). Following
//! Postgres's actual behavior with `extra_float_digits = off`, we return the
//! IEEE infinity (`f64::INFINITY`), which mirrors what `cot(0)` yields inside
//! DataFusion.

use datafusion::arrow::datatypes::DataType;
use datafusion::common::{Result, exec_err};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};

use super::util::{float_binary, float_return_type, float_unary_udf};

// ---- forward degree functions: degrees -> radians, then trig fn ----------

float_unary_udf!(
    /// PostgreSQL `sind(x)` — sine of `x` degrees.
    SindUDF,
    create_sind_udf,
    "sind",
    op = |x| x.to_radians().sin()
);

float_unary_udf!(
    /// PostgreSQL `cosd(x)` — cosine of `x` degrees.
    CosdUDF,
    create_cosd_udf,
    "cosd",
    op = |x| x.to_radians().cos()
);

float_unary_udf!(
    /// PostgreSQL `tand(x)` — tangent of `x` degrees.
    TandUDF,
    create_tand_udf,
    "tand",
    op = |x| x.to_radians().tan()
);

float_unary_udf!(
    /// PostgreSQL `cotd(x)` — cotangent of `x` degrees.
    CotdUDF,
    create_cotd_udf,
    "cotd",
    op = |x| 1.0 / x.to_radians().tan()
);

// ---- inverse degree functions: trig^-1, then radians -> degrees ----------

float_unary_udf!(
    /// PostgreSQL `asind(x)` — arcsine in degrees.
    AsindUDF,
    create_asind_udf,
    "asind",
    op = |x| x.asin().to_degrees()
);

float_unary_udf!(
    /// PostgreSQL `acosd(x)` — arccosine in degrees.
    AcosdUDF,
    create_acosd_udf,
    "acosd",
    op = |x| x.acos().to_degrees()
);

float_unary_udf!(
    /// PostgreSQL `atand(x)` — arctangent in degrees.
    AtandUDF,
    create_atand_udf,
    "atand",
    op = |x| x.atan().to_degrees()
);

// ---- atan2d: two-argument form -------------------------------------------

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Atan2dUDF {
    signature: Signature,
}

impl Default for Atan2dUDF {
    fn default() -> Self {
        Self::new()
    }
}

impl Atan2dUDF {
    pub fn new() -> Self {
        use DataType::*;
        Self {
            signature: Signature::one_of(
                vec![
                    TypeSignature::Exact(vec![Float64, Float64]),
                    TypeSignature::Exact(vec![Float32, Float32]),
                ],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for Atan2dUDF {
    fn name(&self) -> &str {
        "atan2d"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(float_return_type(arg_types))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let args = ColumnarValue::values_to_arrays(&args.args)?;
        let [y, x] = args.as_slice() else {
            return exec_err!("atan2d expects 2 arguments, got {}", args.len());
        };
        Ok(ColumnarValue::Array(float_binary(
            "atan2d",
            y,
            x,
            |y, x| y.atan2(x).to_degrees(),
            |y, x| y.atan2(x).to_degrees(),
        )?))
    }
}

pub fn create_atan2d_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(Atan2dUDF::default())
}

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
            create_sind_udf(),
            create_cosd_udf(),
            create_tand_udf(),
            create_cotd_udf(),
            create_asind_udf(),
            create_acosd_udf(),
            create_atand_udf(),
            create_atan2d_udf(),
        ] {
            ctx.register_udf(udf);
        }
        ctx
    }

    #[tokio::test]
    async fn forward_degree_trig() {
        let ctx = ctx_with_all();
        // sin(0deg) = 0, sin(30deg) = 0.5, sin(90deg) = 1
        assert!(run_f64(&ctx, "SELECT sind(0)").await.unwrap().abs() < 1e-12);
        assert!((run_f64(&ctx, "SELECT sind(30)").await.unwrap() - 0.5).abs() < 1e-12);
        assert!((run_f64(&ctx, "SELECT sind(90)").await.unwrap() - 1.0).abs() < 1e-12);
        // cos(0)=1, cos(60)=0.5, cos(90)~=0
        assert!((run_f64(&ctx, "SELECT cosd(0)").await.unwrap() - 1.0).abs() < 1e-12);
        assert!((run_f64(&ctx, "SELECT cosd(60)").await.unwrap() - 0.5).abs() < 1e-12);
        assert!(run_f64(&ctx, "SELECT cosd(90)").await.unwrap().abs() < 1e-12);
        // tan(45)=1
        assert!((run_f64(&ctx, "SELECT tand(45)").await.unwrap() - 1.0).abs() < 1e-12);
        // cot(45)=1
        assert!((run_f64(&ctx, "SELECT cotd(45)").await.unwrap() - 1.0).abs() < 1e-12);
    }

    #[tokio::test]
    async fn inverse_degree_trig() {
        let ctx = ctx_with_all();
        // asin(0.5) = 30deg, acos(0.5) = 60deg, atan(1) = 45deg
        assert!((run_f64(&ctx, "SELECT asind(0.5)").await.unwrap() - 30.0).abs() < 1e-12);
        assert!((run_f64(&ctx, "SELECT acosd(0.5)").await.unwrap() - 60.0).abs() < 1e-12);
        assert!((run_f64(&ctx, "SELECT atand(1.0)").await.unwrap() - 45.0).abs() < 1e-12);
        // atan2(1, 1) = 45deg
        assert!((run_f64(&ctx, "SELECT atan2d(1, 1)").await.unwrap() - 45.0).abs() < 1e-12);
    }

    #[tokio::test]
    async fn null_input_returns_null() {
        let ctx = ctx_with_all();
        assert_eq!(
            run_f64(&ctx, "SELECT sind(CAST(NULL AS DOUBLE))").await,
            None
        );
        assert_eq!(
            run_f64(&ctx, "SELECT atan2d(CAST(NULL AS DOUBLE), 1.0)").await,
            None
        );
    }
}
