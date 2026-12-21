//! PostgreSQL `to_bin(integer)` and `to_oct(integer)` — integer-to-text
//! conversion in binary and octal bases (PG 18+).
//!
//! <https://www.postgresql.org/docs/18/functions-string.html>
//!
//! ## Postgres compatibility
//!
//! Negative values are rendered using the **two's-complement** representation
//! of the integer's width (matching `to_hex`, the sibling base-conversion
//! function). So `to_bin(-1::int4)` yields 32 ones, `to_oct(-1::int4)` yields
//! `37777777777`. `NULL` propagates to `NULL`. We support both `int4` and
//! `int8` inputs; the width follows the input type.

use std::fmt::Write;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringBuilder};
use datafusion::arrow::datatypes::{DataType, Int32Type, Int64Type};
use datafusion::common::{Result, internal_err};
use datafusion::functions::utils::make_scalar_function;
use datafusion::logical_expr::{ColumnarValue, Signature, TypeSignature, Volatility};

use super::simple_udf;

fn int_signature() -> Signature {
    Signature::one_of(
        vec![
            TypeSignature::Exact(vec![DataType::Int32]),
            TypeSignature::Exact(vec![DataType::Int64]),
        ],
        Volatility::Immutable,
    )
}

/// Render every value of `args[0]` (`int4` or `int8`) with `fmt`. Negative
/// values are rendered in two's complement of the input's width: an `int4`
/// is reinterpreted as `u32` before being zero-extended to `u64`.
fn int_to_text(
    name: &'static str,
    args: &[ColumnarValue],
    fmt: fn(&mut StringBuilder, u64) -> std::fmt::Result,
) -> Result<ColumnarValue> {
    make_scalar_function(
        |arrays: &[ArrayRef]| {
            let arr = &arrays[0];
            let values: Box<dyn Iterator<Item = Option<u64>>> = match arr.data_type() {
                DataType::Int32 => Box::new(
                    arr.as_primitive::<Int32Type>()
                        .iter()
                        .map(|v| v.map(|v| v as u32 as u64)),
                ),
                DataType::Int64 => Box::new(
                    arr.as_primitive::<Int64Type>()
                        .iter()
                        .map(|v| v.map(|v| v as u64)),
                ),
                other => return internal_err!("{name}: unsupported input type {other}"),
            };
            let mut builder = StringBuilder::with_capacity(arr.len(), arr.len() * 10);
            for v in values {
                if let Some(v) = v {
                    // Writing to a `StringBuilder` cannot fail.
                    let _ = fmt(&mut builder, v);
                    builder.append_value("");
                } else {
                    builder.append_null();
                }
            }
            Ok(Arc::new(builder.finish()) as ArrayRef)
        },
        vec![],
    )(args)
}

simple_udf!(
    /// PostgreSQL `to_bin(integer)`.
    ToBinUDF,
    create_to_bin_udf,
    "to_bin",
    signature = int_signature(),
    returns = DataType::Utf8,
    invoke = |args| int_to_text("to_bin", args, |b, v| write!(b, "{v:b}")),
);

simple_udf!(
    /// PostgreSQL `to_oct(integer)`.
    ToOctUDF,
    create_to_oct_udf,
    "to_oct",
    signature = int_signature(),
    returns = DataType::Utf8,
    invoke = |args| int_to_text("to_oct", args, |b, v| write!(b, "{v:o}")),
);

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::SessionContext;

    async fn run_str(ctx: &SessionContext, sql: &str) -> Option<String> {
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        if batches[0].num_rows() == 0 {
            return None;
        }
        let col = batches[0].column(0);
        let arr = col.as_string::<i32>();
        if arr.is_null(0) {
            None
        } else {
            Some(arr.value(0).to_string())
        }
    }

    #[tokio::test]
    async fn to_bin_basics() {
        let ctx = SessionContext::new();
        ctx.register_udf(create_to_bin_udf());

        assert_eq!(
            run_str(&ctx, "SELECT to_bin(42)").await,
            Some("101010".into())
        );
        assert_eq!(run_str(&ctx, "SELECT to_bin(0)").await, Some("0".into()));
        // Two's-complement 32-bit: -1 -> 32 ones
        assert_eq!(
            run_str(&ctx, "SELECT to_bin(CAST(-1 AS INT))").await,
            Some("11111111111111111111111111111111".into())
        );
        // -13 -> ...11110011
        assert_eq!(
            run_str(&ctx, "SELECT to_bin(CAST(-13 AS INT))").await,
            Some("11111111111111111111111111110011".into())
        );
        assert_eq!(
            run_str(&ctx, "SELECT to_bin(CAST(NULL AS INT))").await,
            None
        );
    }

    #[tokio::test]
    async fn to_bin_bigint_width() {
        let ctx = SessionContext::new();
        ctx.register_udf(create_to_bin_udf());
        // int8 -1 -> 64 ones
        assert_eq!(
            run_str(&ctx, "SELECT to_bin(CAST(-1 AS BIGINT))")
                .await
                .map(|s| s.len()),
            Some(64)
        );
    }

    #[tokio::test]
    async fn to_oct_basics() {
        let ctx = SessionContext::new();
        ctx.register_udf(create_to_oct_udf());

        assert_eq!(run_str(&ctx, "SELECT to_oct(42)").await, Some("52".into()));
        assert_eq!(run_str(&ctx, "SELECT to_oct(0)").await, Some("0".into()));
        // -1 int4 -> 37777777777 (two's-complement)
        assert_eq!(
            run_str(&ctx, "SELECT to_oct(CAST(-1 AS INT))").await,
            Some("37777777777".into())
        );
        assert_eq!(
            run_str(&ctx, "SELECT to_oct(CAST(NULL AS INT))").await,
            None
        );
    }

    #[tokio::test]
    async fn to_bin_vectorized_batch() {
        // Convention #4: a row-wise vectorized batch (array input path).
        let ctx = SessionContext::new();
        ctx.register_udf(create_to_bin_udf());
        let df = ctx
            .sql("SELECT to_bin(c) FROM (VALUES (1), (2), (10), (CAST(NULL AS INT))) AS t(c)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let arr = df[0].column(0).as_string::<i32>();
        let got: Vec<Option<&str>> = (0..arr.len())
            .map(|i| {
                if arr.is_null(i) {
                    None
                } else {
                    Some(arr.value(i))
                }
            })
            .collect();
        assert_eq!(got, vec![Some("1"), Some("10"), Some("1010"), None]);
    }
}
