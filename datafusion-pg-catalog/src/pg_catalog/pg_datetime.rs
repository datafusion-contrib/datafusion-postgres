//! PostgreSQL `to_char`, `to_date` and `to_timestamp` with PostgreSQL's
//! template syntax.
//!
//! DataFusion ships functions of the same names that take chrono `%`-patterns.
//! Registering these over them keeps every existing `%`-pattern working by
//! delegating to the native function, and evaluates PostgreSQL templates
//! (`YYYY-MM-DD`, `HH24:MI`) directly. See [`super::pg_template`].

use std::sync::Arc;

use chrono::{DateTime, NaiveDateTime};
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, Date32Builder, StringBuilder, TimestampNanosecondBuilder,
};
use datafusion::arrow::datatypes::TimeUnit::{self, Microsecond, Nanosecond};
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Date64Type, Time64NanosecondType, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
};
use datafusion::common::{Result, exec_err};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use datafusion::prelude::SessionContext;

use super::pg_template;

/// The date and time inputs `to_char` accepts, after DataFusion coerces them.
fn to_char_signature() -> Signature {
    let date_times = [DataType::Date32, DataType::Date64]
        .into_iter()
        .chain([Nanosecond, Microsecond].map(|unit| DataType::Timestamp(unit, None)));
    Signature::one_of(
        date_times
            .map(|t| TypeSignature::Exact(vec![t, DataType::Utf8]))
            .chain([TypeSignature::Exact(vec![DataType::Utf8, DataType::Utf8])])
            .collect(),
        Volatility::Immutable,
    )
}

fn text_signature() -> Signature {
    Signature::one_of(
        vec![TypeSignature::Exact(vec![DataType::Utf8, DataType::Utf8])],
        Volatility::Immutable,
    )
}

/// The value of row `i` as a naive timestamp. A timestamp with a time zone is
/// read in UTC, matching the `+00:00` of the values this module produces.
fn naive(array: &dyn Array, i: usize) -> Option<NaiveDateTime> {
    let millis = |v: i64| DateTime::from_timestamp_millis(v).map(|d| d.naive_utc());
    Some(match array.data_type() {
        DataType::Date32 => {
            millis(array.as_primitive::<Date32Type>().value(i) as i64 * 86_400_000)?
        }
        DataType::Date64 => millis(array.as_primitive::<Date64Type>().value(i))?,
        DataType::Timestamp(unit, _) => {
            let micros: i64 = match unit {
                TimeUnit::Second => {
                    array.as_primitive::<TimestampSecondType>().value(i) * 1_000_000
                }
                TimeUnit::Millisecond => {
                    array.as_primitive::<TimestampMillisecondType>().value(i) * 1_000
                }
                Microsecond => array.as_primitive::<TimestampMicrosecondType>().value(i),
                Nanosecond => array.as_primitive::<TimestampNanosecondType>().value(i) / 1_000,
            };
            DateTime::from_timestamp_micros(micros)?.naive_utc()
        }
        DataType::Time64(Nanosecond) => {
            let nanos = array.as_primitive::<Time64NanosecondType>().value(i);
            DateTime::from_timestamp_nanos(nanos).naive_utc()
        }
        _ => return None,
    })
}

fn template_at(format: &dyn Array, i: usize) -> Result<&str> {
    Ok(format.as_string::<i32>().value(i))
}

/// Whether row `i` has no template; PostgreSQL returns NULL for such rows.
fn template_missing(format: &dyn Array, i: usize) -> bool {
    format.is_null(i)
}

fn parse_error(
    kind: &str,
    input: &str,
    format: &str,
    e: String,
) -> datafusion::error::DataFusionError {
    datafusion::error::DataFusionError::Execution(format!(
        "invalid {kind} {input:?} for format {format:?}: {e}"
    ))
}

/// `to_char(timestamp|date|time, text) -> text`
#[derive(Debug, PartialEq, Eq, Hash)]
struct ToChar {
    signature: Signature,
    /// DataFusion's `to_char`, used for chrono `%`-patterns.
    native: Arc<ScalarUDF>,
}

/// `to_date(text, text) -> date`
#[derive(Debug, PartialEq, Eq, Hash)]
struct ToDate;

/// `to_timestamp(text, text) -> timestamptz`
#[derive(Debug, PartialEq, Eq, Hash)]
struct ToTimestamp;

impl ScalarUDFImpl for ToChar {
    fn name(&self) -> &str {
        "to_char"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let [value, format] = arrays.as_slice() else {
            return exec_err!("to_char expects two arguments");
        };
        // A chrono pattern keeps DataFusion's implementation, which also
        // accepts inputs (such as intervals) that this one does not.
        let mut postgres = false;
        for i in 0..format.len() {
            postgres |= !template_missing(format, i)
                && pg_template::is_postgres_template(template_at(format, i)?);
        }
        if !postgres {
            return self.native.invoke_with_args(args);
        }
        let mut out = StringBuilder::new();
        for i in 0..value.len() {
            match (
                value.is_null(i) || template_missing(format, i),
                naive(value.as_ref(), i),
            ) {
                (true, _) => out.append_null(),
                (false, Some(dt)) => {
                    let template = template_at(format, i)?;
                    let text = pg_template::format(dt, template)
                        .map_err(|e| parse_error("timestamp", "", template, e))?;
                    out.append_value(text);
                }
                (false, None) => {
                    return exec_err!("to_char does not support {}", value.data_type());
                }
            }
        }
        Ok(ColumnarValue::Array(Arc::new(out.finish()) as ArrayRef))
    }
}

impl ScalarUDFImpl for ToDate {
    fn name(&self) -> &str {
        "to_date"
    }
    fn signature(&self) -> &Signature {
        static SIG: std::sync::LazyLock<Signature> = std::sync::LazyLock::new(text_signature);
        &SIG
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Date32)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let [value, format] = arrays.as_slice() else {
            return exec_err!("to_date expects two arguments");
        };
        let text = value.as_string::<i32>();
        let mut out = Date32Builder::with_capacity(text.len());
        for i in 0..text.len() {
            if text.is_null(i) || format.is_null(i) {
                out.append_null();
                continue;
            }
            let template = template_at(format, i)?;
            if !pg_template::is_postgres_template(template) {
                return exec_err!(
                    "to_date expects a PostgreSQL template such as 'YYYY-MM-DD', got {template:?}"
                );
            }
            let dt = pg_template::parse(text.value(i), template)
                .map_err(|e| parse_error("date", text.value(i), template, e))?;
            // Arrow Date32 is days since 1970-01-01.
            out.append_value((dt - DateTime::UNIX_EPOCH.naive_utc()).num_days() as i32);
        }
        Ok(ColumnarValue::Array(Arc::new(out.finish()) as ArrayRef))
    }
}

impl ScalarUDFImpl for ToTimestamp {
    fn name(&self) -> &str {
        "to_timestamp"
    }
    fn signature(&self) -> &Signature {
        static SIG: std::sync::LazyLock<Signature> = std::sync::LazyLock::new(text_signature);
        &SIG
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        // PostgreSQL's to_timestamp returns timestamptz. Values are produced
        // in UTC, matching the zone DataFusion reports for a naive timestamp.
        Ok(DataType::Timestamp(Nanosecond, Some("UTC".into())))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let [value, format] = arrays.as_slice() else {
            return exec_err!("to_timestamp expects two arguments");
        };
        let text = value.as_string::<i32>();
        let mut out = TimestampNanosecondBuilder::with_capacity(text.len())
            .with_data_type(DataType::Timestamp(Nanosecond, Some("UTC".into())));
        for i in 0..text.len() {
            if text.is_null(i) || format.is_null(i) {
                out.append_null();
                continue;
            }
            let template = template_at(format, i)?;
            if !pg_template::is_postgres_template(template) {
                return exec_err!(
                    "to_timestamp expects a PostgreSQL template such as 'YYYY-MM-DD HH24:MI', got {template:?}"
                );
            }
            let dt = pg_template::parse(text.value(i), template)
                .map_err(|e| parse_error("timestamp", text.value(i), template, e))?;
            out.append_value(dt.and_utc().timestamp_nanos_opt().unwrap_or(i64::MAX));
        }
        Ok(ColumnarValue::Array(Arc::new(out.finish()) as ArrayRef))
    }
}

/// Register the three functions on `ctx`, replacing DataFusion's same-named ones.
pub(super) fn register(ctx: &SessionContext) {
    ctx.register_udf(ScalarUDF::new_from_impl(ToChar {
        signature: to_char_signature(),
        native: datafusion::functions::datetime::to_char(),
    }));
    ctx.register_udf(ScalarUDF::new_from_impl(ToDate));
    ctx.register_udf(ScalarUDF::new_from_impl(ToTimestamp));
}
