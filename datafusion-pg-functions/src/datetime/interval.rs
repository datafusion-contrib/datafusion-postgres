//! Shared helpers for the PostgreSQL `interval` UDFs in this module.
//!
//! PostgreSQL has a single `interval` type made of a month, a day and a time
//! field. Arrow has three interval units; the UDFs here accept all of them,
//! let DataFusion cast each value losslessly to `Interval(MonthDayNano)`, and
//! always produce `Interval(MonthDayNano)`, matching PostgreSQL's one result
//! type.

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, PrimitiveBuilder};
use datafusion::arrow::datatypes::{
    DataType, IntervalMonthDayNano, IntervalMonthDayNanoType, IntervalUnit,
};
use datafusion::common::{Result, exec_err, plan_err};

/// Nanoseconds in one 24-hour day (PostgreSQL `USECS_PER_DAY`, in nanoseconds).
pub(crate) const NANOS_PER_DAY: i64 = 86_400 * 1_000_000_000;

/// Days in one month, as assumed by PostgreSQL (`DAYS_PER_MONTH`).
pub(crate) const DAYS_PER_MONTH: i32 = 30;

/// The error PostgreSQL raises when an interval field overflows.
pub(crate) const OUT_OF_RANGE: &str = "interval out of range";

const MONTH_DAY_NANO: DataType = DataType::Interval(IntervalUnit::MonthDayNano);

/// `coerce_types` for a function taking one interval of any Arrow unit, or a
/// NULL literal: Arrow casts `YearMonth` and `DayTime` to `MonthDayNano`
/// losslessly.
pub(crate) fn coerce_single_interval(name: &str, arg_types: &[DataType]) -> Result<Vec<DataType>> {
    match arg_types {
        [DataType::Interval(_) | DataType::Null] => Ok(vec![MONTH_DAY_NANO]),
        [other] => plan_err!("{name} expects an interval argument, got {other}"),
        _ => plan_err!("{name} requires 1 argument, got {}", arg_types.len()),
    }
}

/// Apply `f(months, days, nanoseconds)` to every non-null element of an
/// `Interval(MonthDayNano)` array. NULLs stay NULL; an error from `f` fails
/// the whole call.
pub(crate) fn map_interval_array(
    input: &ArrayRef,
    f: fn(i32, i32, i64) -> Result<IntervalMonthDayNano>,
) -> Result<ArrayRef> {
    let input = input.as_primitive::<IntervalMonthDayNanoType>();
    let mut out = PrimitiveBuilder::<IntervalMonthDayNanoType>::with_capacity(input.len());
    for v in input {
        out.append_option(v.map(|v| f(v.months, v.days, v.nanoseconds)).transpose()?);
    }
    Ok(Arc::new(out.finish()))
}

/// Move whole 30-day periods from `days` into `months`, as PostgreSQL does.
pub(crate) fn days_to_months(months: i32, days: i32) -> Result<(i32, i32)> {
    // Rust's `/` truncates toward zero, matching C integer division.
    let whole_months = days / DAYS_PER_MONTH;
    let Some(months) = months.checked_add(whole_months) else {
        return exec_err!("{OUT_OF_RANGE}");
    };
    Ok((months, days - whole_months * DAYS_PER_MONTH))
}

/// Move whole days from the time field `nanos` into `days`.
pub(crate) fn time_to_days(days: i32, nanos: i64) -> Result<(i32, i64)> {
    // Rust's `/` and `%` truncate toward zero, matching PostgreSQL's TMODULO
    // macro. |nanos| / NANOS_PER_DAY is at most ~106,752, so the cast is
    // lossless.
    let Some(days) = days.checked_add((nanos / NANOS_PER_DAY) as i32) else {
        return exec_err!("{OUT_OF_RANGE}");
    };
    Ok((days, nanos % NANOS_PER_DAY))
}

/// Borrow one day so that the day and time fields share a sign. This moves
/// `days` toward zero, so it cannot overflow.
pub(crate) fn borrow_day(days: i32, time: i64) -> (i32, i64) {
    if days > 0 && time < 0 {
        (days - 1, time + NANOS_PER_DAY)
    } else if days < 0 && time > 0 {
        (days + 1, time - NANOS_PER_DAY)
    } else {
        (days, time)
    }
}

/// Define a public UDF struct `$udf` named `$name` that maps one interval
/// through `$f(months, days, nanoseconds)`.
macro_rules! interval_map_udf {
    ($udf:ident, $name:literal, $f:path) => {
        #[derive(Debug, PartialEq, Eq, Hash)]
        pub struct $udf {
            signature: datafusion::logical_expr::Signature,
        }

        impl Default for $udf {
            fn default() -> Self {
                Self::new()
            }
        }

        impl $udf {
            pub fn new() -> Self {
                Self {
                    signature: datafusion::logical_expr::Signature::user_defined(
                        datafusion::logical_expr::Volatility::Immutable,
                    ),
                }
            }
        }

        impl datafusion::logical_expr::ScalarUDFImpl for $udf {
            fn name(&self) -> &str {
                $name
            }

            fn signature(&self) -> &datafusion::logical_expr::Signature {
                &self.signature
            }

            fn coerce_types(
                &self,
                arg_types: &[datafusion::arrow::datatypes::DataType],
            ) -> datafusion::common::Result<Vec<datafusion::arrow::datatypes::DataType>> {
                $crate::datetime::interval::coerce_single_interval($name, arg_types)
            }

            fn return_type(
                &self,
                _arg_types: &[datafusion::arrow::datatypes::DataType],
            ) -> datafusion::common::Result<datafusion::arrow::datatypes::DataType> {
                Ok(datafusion::arrow::datatypes::DataType::Interval(
                    datafusion::arrow::datatypes::IntervalUnit::MonthDayNano,
                ))
            }

            fn invoke_with_args(
                &self,
                args: datafusion::logical_expr::ScalarFunctionArgs,
            ) -> datafusion::common::Result<datafusion::logical_expr::ColumnarValue> {
                let args = datafusion::logical_expr::ColumnarValue::values_to_arrays(&args.args)?;
                let [input] = args.as_slice() else {
                    return datafusion::common::exec_err!(
                        "{} requires 1 argument, got {}",
                        $name,
                        args.len()
                    );
                };
                Ok(datafusion::logical_expr::ColumnarValue::Array(
                    $crate::datetime::interval::map_interval_array(input, $f)?,
                ))
            }
        }
    };
}
pub(crate) use interval_map_udf;

#[cfg(test)]
pub(crate) mod test_util {
    use datafusion::arrow::array::ArrayRef;
    use datafusion::arrow::compute::cast;
    use datafusion::arrow::datatypes::IntervalMonthDayNano;

    use super::MONTH_DAY_NANO;

    pub(crate) const NANOS_PER_MICRO: i64 = 1_000;
    pub(crate) const NANOS_PER_SEC: i64 = 1_000_000_000;
    pub(crate) const NANOS_PER_HOUR: i64 = 3_600 * NANOS_PER_SEC;

    pub(crate) fn mdn(months: i32, days: i32, nanos: i64) -> IntervalMonthDayNano {
        IntervalMonthDayNano::new(months, days, nanos)
    }

    pub(crate) fn hours(h: i64) -> i64 {
        h * NANOS_PER_HOUR
    }

    /// `input` cast the way DataFusion casts it after `coerce_single_interval`.
    pub(crate) fn coerced(input: &ArrayRef) -> ArrayRef {
        cast(input, &MONTH_DAY_NANO).unwrap()
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, IntervalUnit};

    use super::*;

    #[test]
    fn every_interval_unit_and_null_coerce_to_month_day_nano() {
        for t in [
            DataType::Interval(IntervalUnit::YearMonth),
            DataType::Interval(IntervalUnit::DayTime),
            DataType::Interval(IntervalUnit::MonthDayNano),
            DataType::Null,
        ] {
            assert_eq!(
                coerce_single_interval("f", &[t]).unwrap(),
                vec![MONTH_DAY_NANO]
            );
        }
        assert!(coerce_single_interval("f", &[DataType::Int32]).is_err());
        assert!(coerce_single_interval("f", &[]).is_err());
    }
}
