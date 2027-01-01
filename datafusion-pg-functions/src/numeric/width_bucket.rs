//! PostgreSQL `width_bucket(operand, low, high, count)` and
//! `width_bucket(operand, thresholds)` — histogram bucket assignment.
//!
//! Per the [PostgreSQL manual](https://www.postgresql.org/docs/current/functions-math.html):
//!
//! - `width_bucket(operand, low, high, count)` returns an integer indicating
//!   which of `count` equal-width buckets `operand` would fall into, with
//!   buckets numbered from 1. `operand` < `low` returns 0; `operand` >= `high`
//!   returns `count + 1`. `low`, `high`, and `count` must be positive numbers
//!   and `count > 0`.
//! - `width_bucket(operand, thresholds)` returns the index of the first
//!   threshold `operand` is less than, plus 1; if `operand` is below the
//!   lowest threshold it returns 0. `thresholds` must be sorted ascending.
//!
//! The equal-width form accepts any numeric type, the thresholds form any
//! orderable type. DataFusion does not ship either form.

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, GenericListArray, Int32Array, OffsetSizeTrait, make_comparator,
    new_null_array,
};
use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::{DataType, Float64Type, Int64Type};
use datafusion::common::{Result, exec_err};
use datafusion::functions::utils::make_scalar_function;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};

use crate::coercion::{float64_arg, int64_arg};

/// Create the PostgreSQL `width_bucket` UDF (supports both forms).
pub fn create_width_bucket_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(WidthBucketUDF::default())
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct WidthBucketUDF {
    signature: Signature,
}

impl Default for WidthBucketUDF {
    fn default() -> Self {
        Self::new()
    }
}

impl WidthBucketUDF {
    pub fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    // 4-arg equal-width form: (operand, low, high, count)
                    TypeSignature::Coercible(vec![
                        float64_arg(),
                        float64_arg(),
                        float64_arg(),
                        int64_arg(),
                    ]),
                    // 2-arg sorted-thresholds form: (operand, thresholds[]),
                    // with the operand and the elements coerced to one type,
                    // like Postgres' `anycompatible, anycompatiblearray`.
                    Signature::element_and_array(Volatility::Immutable).type_signature,
                ],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for WidthBucketUDF {
    fn name(&self) -> &str {
        "width_bucket"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Int32)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [operand, thresholds] = args.args.as_slice() else {
            return make_scalar_function(
                |args: &[ArrayRef]| {
                    let [operand, low, high, count] = args else {
                        return exec_err!(
                            "width_bucket expects 2 or 4 arguments, got {}",
                            args.len()
                        );
                    };
                    equal_width_form(operand, low, high, count)
                },
                vec![],
            )(&args.args);
        };
        // A constant thresholds array is shared by every row rather than
        // repeated for each.
        let shared = matches!(thresholds, ColumnarValue::Scalar(_));
        let thresholds = thresholds.to_array(if shared { 1 } else { args.number_rows })?;
        let operand = operand.to_array(args.number_rows)?;
        let out = match thresholds.data_type() {
            DataType::List(_) => thresholds_form(&operand, thresholds.as_list::<i32>(), shared),
            DataType::LargeList(_) => {
                thresholds_form(&operand, thresholds.as_list::<i64>(), shared)
            }
            DataType::Null => Ok(new_null_array(&DataType::Int32, operand.len())),
            other => exec_err!("width_bucket thresholds must be an array, got {other}"),
        }?;
        Ok(ColumnarValue::Array(out))
    }
}

/// `width_bucket(operand, low, high, count)` — equal-width form, on the
/// `Float64` and `Int64` arguments the signature coerces to.
fn equal_width_form(
    operand: &ArrayRef,
    low: &ArrayRef,
    high: &ArrayRef,
    count: &ArrayRef,
) -> Result<ArrayRef> {
    let [operand, low, high] = [operand, low, high].map(|a| a.as_primitive::<Float64Type>());
    let rows = (operand.iter())
        .zip(low)
        .zip(high)
        .zip(count.as_primitive::<Int64Type>());
    int32_buckets(rows.map(|(((op, lo), hi), count)| {
        let (Some(op), Some(lo), Some(hi), Some(count)) = (op, lo, hi, count) else {
            return Ok(None);
        };
        if count <= 0 {
            return exec_err!("width_bucket count must be a positive integer");
        }
        if lo >= hi {
            return exec_err!("width_bucket requires low < high, got low={lo}, high={hi}");
        }
        Ok(Some(equal_width_bucket_f64(op, lo, hi, count)))
    }))
}

/// Collect bucket numbers into an `Int32` array, failing on any error or on a
/// bucket number out of `int4` range.
fn int32_buckets(buckets: impl Iterator<Item = Result<Option<i64>>>) -> Result<ArrayRef> {
    let out = buckets
        .map(|b| {
            b?.map(|b| i32::try_from(b).or_else(|_| exec_err!("integer out of range")))
                .transpose()
        })
        .collect::<Result<Int32Array>>()?;
    Ok(Arc::new(out))
}

fn equal_width_bucket_f64(op: f64, low: f64, high: f64, count: i64) -> i64 {
    // Postgres semantics: operand < low -> 0; operand >= high -> count+1;
    // otherwise 1 + floor(count * (op - low) / (high - low)).
    // Postgres treats NaN the same as "below low".
    if op.is_nan() || op < low {
        0
    } else if op >= high {
        count + 1
    } else {
        // Multiplying before dividing keeps boundary operands exact
        // (0.3 / (1.0 / 10) < 3, but 10 * 0.3 / 1.0 == 3).
        let b = (count as f64 * (op - low) / (high - low)).floor() as i64 + 1;
        // `op >= low` gives `b >= 1`; roundoff can push `op` just below
        // `high` to `count + 1`.
        b.min(count)
    }
}

/// `width_bucket(operand, thresholds)` — sorted-array form: the number of
/// thresholds that `operand` is greater than or equal to. The signature
/// coerces `operand` and the thresholds to one type, so any orderable type
/// works, as in Postgres. With `shared`, the single row of `thresholds`
/// applies to every operand.
fn thresholds_form<O: OffsetSizeTrait>(
    operand: &ArrayRef,
    thresholds: &GenericListArray<O>,
    shared: bool,
) -> Result<ArrayRef> {
    let values = thresholds.values();
    let offsets = thresholds.offsets();
    let range = |row: usize| offsets[row].as_usize()..offsets[row + 1].as_usize();
    let check_no_nulls = |row: usize| {
        if range(row).any(|j| values.is_null(j)) {
            return exec_err!("width_bucket thresholds array must not contain NULLs");
        }
        Ok(())
    };
    if shared {
        check_no_nulls(0)?;
    }
    let cmp = make_comparator(operand, values, SortOptions::default())?;
    int32_buckets((0..operand.len()).map(|i| {
        let row = if shared { 0 } else { i };
        if operand.is_null(i) || thresholds.is_null(row) {
            return Ok(None);
        }
        if !shared {
            check_no_nulls(row)?;
        }
        // Binary search, as in Postgres, which requires sorted thresholds:
        // `lo` ends at the first threshold greater than the operand.
        let range = range(row);
        let (mut lo, mut hi) = (range.start, range.end);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if cmp(i, mid).is_ge() {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        Ok(Some((lo - range.start) as i64))
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::Int32Type;
    use datafusion::prelude::SessionContext;

    async fn run_i32(ctx: &SessionContext, sql: &str) -> Option<i32> {
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        batches[0]
            .column(0)
            .as_primitive::<Int32Type>()
            .iter()
            .next()
            .unwrap()
    }

    #[tokio::test]
    async fn equal_width_postgres_examples() {
        let ctx = SessionContext::new();
        ctx.register_udf(create_width_bucket_udf());

        // From the Postgres docs:
        //   width_bucket(5.35, 0.024, 10.06, 5) = 3
        //   width_bucket(-0.4, 0.024, 10.06, 5) = 0   (below low)
        //   width_bucket(11.0, 0.024, 10.06, 5) = 6   (above high)
        assert_eq!(
            run_i32(&ctx, "SELECT width_bucket(5.35, 0.024, 10.06, 5)").await,
            Some(3)
        );
        assert_eq!(
            run_i32(&ctx, "SELECT width_bucket(-0.4, 0.024, 10.06, 5)").await,
            Some(0)
        );
        assert_eq!(
            run_i32(&ctx, "SELECT width_bucket(11.0, 0.024, 10.06, 5)").await,
            Some(6)
        );
    }

    #[tokio::test]
    async fn thresholds_form() {
        let ctx = SessionContext::new();
        ctx.register_udf(create_width_bucket_udf());

        // thresholds = [10, 20, 30] (sorted ascending).
        //   25 >= [10, 20], not >= 30 -> 2
        //   5  >= none -> 0
        //   30 >= all three -> 3
        assert_eq!(
            run_i32(&ctx, "SELECT width_bucket(25, ARRAY[10.0, 20.0, 30.0])").await,
            Some(2)
        );
        assert_eq!(
            run_i32(&ctx, "SELECT width_bucket(5, ARRAY[10.0, 20.0, 30.0])").await,
            Some(0)
        );
        assert_eq!(
            run_i32(&ctx, "SELECT width_bucket(30, ARRAY[10.0, 20.0, 30.0])").await,
            Some(3)
        );
    }

    #[tokio::test]
    async fn null_operand_returns_null() {
        let ctx = SessionContext::new();
        ctx.register_udf(create_width_bucket_udf());
        assert_eq!(
            run_i32(
                &ctx,
                "SELECT width_bucket(CAST(NULL AS DOUBLE), 0.0, 10.0, 5)"
            )
            .await,
            None
        );
    }
}
