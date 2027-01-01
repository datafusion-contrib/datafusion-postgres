//! PostgreSQL `array_upper` / `array_lower` scalar functions.
//!
//! DataFusion does not ship these, so any client query containing them (psql,
//! dbeaver, grafana) was rejected with "Invalid function 'array_upper'". They
//! used to only "work" because the exact query fragments were on the parser's
//! token blacklist and got swapped out before execution.
//!
//! Arrow's list types (`List`/`LargeList`/`FixedSizeList`) are always 1-based
//! and contiguous, so for any present dimension:
//!   * `array_lower(arr, dim)` = 1
//!   * `array_upper(arr, dim)` = `array_length(arr, dim)`
//!
//! Following Postgres, both return NULL when the array is NULL, when `dim` is
//! out of range (< 1 or beyond the array's dimensionality), or when the array
//! is empty on the requested dimension.

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, Int32Array};
use datafusion::arrow::datatypes::{DataType, Int64Type};
use datafusion::common::utils::take_function_args;
use datafusion::common::{DataFusionError, internal_err};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

/// Length of a list at a given 1-based dimension, with Postgres NULL semantics.
///
/// Returns `Some(len)` only when `dim` is in range and that dimension is
/// non-empty; returns `None` for a null array, an out-of-range dimension, or an
/// empty dimension. This matches the behavior of Postgres `array_length` /
/// `array_upper` / `array_lower`, which all yield NULL in those cases.
fn length_at_dim(arr: Option<ArrayRef>, dim: i64) -> Option<usize> {
    if dim < 1 {
        return None;
    }
    let mut value = arr?;
    let mut current = 1;
    loop {
        let len = value.len();
        if current == dim {
            return if len == 0 { None } else { Some(len) };
        }
        // Cannot descend further into an empty or non-list dimension.
        if len == 0 {
            return None;
        }
        value = match value.data_type() {
            DataType::List(_) => value.as_list::<i32>().value(0),
            DataType::LargeList(_) => value.as_list::<i64>().value(0),
            DataType::FixedSizeList(_, _) => value.as_fixed_size_list().value(0),
            _ => return None,
        };
        current += 1;
    }
}

/// Core implementation shared by `array_upper` and `array_lower`.
///
/// `upper` selects the upper bound (the length at the dimension); otherwise the
/// lower bound (always 1 for Arrow's 1-based lists) is produced. The dimension
/// is an `Int64` and a top-level `FixedSizeList` arrives as a `List`, both
/// guaranteed by [`Signature::array_and_index`]'s coercion.
fn array_bounds_impl(
    args: &[ColumnarValue],
    upper: bool,
) -> Result<ColumnarValue, DataFusionError> {
    let [list_arr, dims] = take_function_args(
        "array_upper/array_lower",
        ColumnarValue::values_to_arrays(args)?,
    )?;
    let dims = dims.as_primitive::<Int64Type>();

    let bound = |(row, dim): (Option<ArrayRef>, Option<i64>)| {
        let len = length_at_dim(row, dim?)?;
        Some(if upper { len as i32 } else { 1 })
    };
    let bounds: Int32Array = match list_arr.data_type() {
        DataType::List(_) => list_arr
            .as_list::<i32>()
            .iter()
            .zip(dims)
            .map(bound)
            .collect(),
        DataType::LargeList(_) => list_arr
            .as_list::<i64>()
            .iter()
            .zip(dims)
            .map(bound)
            .collect(),
        other => {
            return internal_err!("array_upper/array_lower expect a list argument, got {other}");
        }
    };

    Ok(ColumnarValue::Array(Arc::new(bounds)))
}

/// `array_upper` / `array_lower`, selected by `upper`.
#[derive(Debug, Hash, PartialEq, Eq)]
pub struct ArrayBoundsUDF {
    upper: bool,
    signature: Signature,
}

impl ArrayBoundsUDF {
    pub fn new(upper: bool) -> Self {
        Self {
            upper,
            signature: Signature::array_and_index(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for ArrayBoundsUDF {
    fn name(&self) -> &str {
        if self.upper {
            "array_upper"
        } else {
            "array_lower"
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, DataFusionError> {
        Ok(DataType::Int32)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue, DataFusionError> {
        array_bounds_impl(&args.args, self.upper)
    }
}

/// Create the PostgreSQL `array_upper` UDF.
pub fn create_array_upper_udf() -> ScalarUDF {
    ArrayBoundsUDF::new(true).into()
}

/// Create the PostgreSQL `array_lower` UDF.
pub fn create_array_lower_udf() -> ScalarUDF {
    ArrayBoundsUDF::new(false).into()
}

#[cfg(test)]
mod tests {
    use super::*;

    use datafusion::arrow::array::{Int32Builder, ListBuilder};
    use datafusion::arrow::datatypes::Int32Type;

    /// Build a list array where each entry is one row. `Some(vec![])` is an empty
    /// (non-null) list, `Some(vec![1,2,3])` is `[1,2,3]`, and `None` is a NULL
    /// list value.
    fn int_list(rows: &[Option<Vec<i32>>]) -> ArrayRef {
        let mut builder = ListBuilder::new(Int32Builder::new());
        for row in rows {
            match row {
                Some(elems) => {
                    for v in elems {
                        builder.values().append_value(*v);
                    }
                    builder.append(true);
                }
                None => builder.append_null(),
            }
        }
        Arc::new(builder.finish())
    }

    fn run_bounds(list: ArrayRef, dim: i64, upper: bool) -> Vec<Option<i32>> {
        let dim_arr = Arc::new(datafusion::arrow::array::Int64Array::from(vec![
            dim;
            list.len()
        ]));
        let args = vec![ColumnarValue::Array(list), ColumnarValue::Array(dim_arr)];
        let out = array_bounds_impl(&args, upper).unwrap();
        let arr = match out {
            ColumnarValue::Array(a) => a,
            _ => unreachable!(),
        };
        arr.as_primitive::<Int32Type>().iter().collect()
    }

    #[test]
    fn test_length_at_dim() {
        let three = int_list(&[Some(vec![1, 2, 3])]);
        // length_at_dim operates on a single extracted row's list value.
        let row = three.as_list::<i32>().value(0);
        assert_eq!(length_at_dim(Some(row.clone()), 1), Some(3));
        // dim 2 is out of range for a 1-D list
        assert_eq!(length_at_dim(Some(row), 2), None);
        // null array
        assert_eq!(length_at_dim(None, 1), None);
        // dim < 1
        let one = int_list(&[Some(vec![1])]);
        assert_eq!(length_at_dim(Some(one.as_list::<i32>().value(0)), 0), None);
        // empty list at dim 1 -> None (Postgres: empty array has no length)
        let empty = int_list(&[Some(vec![])]);
        assert_eq!(
            length_at_dim(Some(empty.as_list::<i32>().value(0)), 1),
            None
        );
    }

    #[test]
    fn test_array_upper() {
        let arr = int_list(&[Some(vec![1, 2, 3])]);
        assert_eq!(run_bounds(arr, 1, true), vec![Some(3)]);

        // empty (non-null) array -> NULL (Postgres semantics)
        let arr = int_list(&[Some(vec![])]);
        assert_eq!(run_bounds(arr, 1, true), vec![None]);

        // null array value -> NULL
        let arr = int_list(&[None]);
        assert_eq!(run_bounds(arr, 1, true), vec![None]);
    }

    #[test]
    fn test_array_lower() {
        let arr = int_list(&[Some(vec![1, 2, 3])]);
        assert_eq!(run_bounds(arr, 1, false), vec![Some(1)]);

        // empty (non-null) array -> NULL
        let arr = int_list(&[Some(vec![])]);
        assert_eq!(run_bounds(arr, 1, false), vec![None]);

        // null array value -> NULL
        let arr = int_list(&[None]);
        assert_eq!(run_bounds(arr, 1, false), vec![None]);
    }

    #[test]
    fn test_out_of_range_dim() {
        let arr = int_list(&[Some(vec![1, 2, 3])]);
        assert_eq!(run_bounds(arr.clone(), 2, true), vec![None]);
        assert_eq!(run_bounds(arr.clone(), 2, false), vec![None]);
        assert_eq!(run_bounds(arr, 0, true), vec![None]);
    }

    #[test]
    fn test_multiple_rows() {
        // Per-row independence.
        let arr = int_list(&[Some(vec![1]), Some(vec![1, 2]), Some(vec![]), None]);
        assert_eq!(run_bounds(arr, 1, true), vec![Some(1), Some(2), None, None]);
    }
}
