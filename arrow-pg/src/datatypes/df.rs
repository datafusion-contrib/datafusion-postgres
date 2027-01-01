use std::iter;
use std::sync::Arc;

use arrow_schema::IntervalUnit;
use arrow_schema::extension::{ExtensionType, Json, Uuid};
use chrono::{DateTime, FixedOffset, NaiveDate, NaiveDateTime, NaiveTime};
use datafusion::arrow::array::{ListArray, new_empty_array};
use datafusion::arrow::compute::{DecimalCast, rescale_decimal};
use datafusion::arrow::datatypes::{
    ArrowNativeTypeOp, DataType, Date32Type, Decimal32Type, Decimal64Type, Decimal128Type,
    Decimal256Type, DecimalType, Field, TimeUnit,
};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::temporal_conversions::{
    time_to_time32ms, time_to_time32s, time_to_time64ns, time_to_time64us,
};
use datafusion::common::metadata::ScalarAndMetadata;
use datafusion::common::utils::SingleRowListArrayBuilder;
use datafusion::common::{ExprSchema, ParamValues};
use datafusion::logical_expr::{Distinct, LogicalPlan};
use datafusion::prelude::*;
use datafusion::scalar::ScalarValue;
use futures::{StreamExt, stream};
use half::f16;
use pg_interval::Interval;
use pgwire::api::Type;
use pgwire::api::portal::{Format, Portal};
use pgwire::api::results::{FieldInfo, QueryResponse};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::data::DataRow;
use pgwire::types::FromSqlText;
use pgwire::types::format::FormatOptions;
use postgres_types::{FromSqlOwned, Kind};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;

#[cfg(feature = "pgvector")]
use super::PgVectorKind;

use super::{
    arrow_schema_to_pg_fields, encode_recordbatch, into_pg_type, list_element_field, logical_type,
};

/// DataFusion's array_agg builds a fresh list from its argument's physical
/// type, dropping the OID marker. Recover it at the wire boundary only:
/// changing a list child field inside a recursive plan would also change the
/// Arrow type expected by its working table.
fn oid_array_column(plan: &LogicalPlan, index: usize) -> bool {
    match plan {
        LogicalPlan::Projection(p) => oid_array_expr(&p.expr[index], &p.input),
        LogicalPlan::Aggregate(a) => {
            let first = a.schema.fields().len() - a.aggr_expr.len();
            index >= first && oid_array_expr(&a.aggr_expr[index - first], &a.input)
        }
        LogicalPlan::Filter(f) => oid_array_column(&f.input, index),
        LogicalPlan::SubqueryAlias(a) => oid_array_column(&a.input, index),
        LogicalPlan::Sort(s) => oid_array_column(&s.input, index),
        LogicalPlan::Limit(l) => oid_array_column(&l.input, index),
        LogicalPlan::Distinct(Distinct::All(input)) => oid_array_column(input, index),
        LogicalPlan::RecursiveQuery(q) => oid_array_column(&q.static_term, index),
        _ => false,
    }
}

fn oid_array_expr(expr: &Expr, input: &LogicalPlan) -> bool {
    match expr {
        Expr::Alias(a) => oid_array_expr(&a.expr, input),
        Expr::Column(c) => input
            .schema()
            .maybe_index_of_column(c)
            .is_some_and(|i| oid_array_column(input, i)),
        Expr::ScalarSubquery(s) => oid_array_column(&s.subquery, 0),
        Expr::Case(c)
            if c.else_expr
                .as_deref()
                .is_none_or(|e| matches!(e, Expr::Literal(ScalarValue::Null, _))) =>
        {
            c.when_then_expr
                .iter()
                .all(|(_, then)| oid_array_expr(then, input))
        }
        Expr::AggregateFunction(f) if f.func.name() == "array_agg" => {
            matches!(f.params.args.as_slice(), [Expr::Column(c)]
                if input.schema().field_from_column(c).is_ok_and(|field| field.metadata().contains_key(super::PG_OID_ALIAS_KEY)))
        }
        // `ARRAY(subquery)` plans as `coalesce(array_agg(col), [])` so that no
        // rows give `{}`; the first argument carries the aggregate.
        Expr::ScalarFunction(f) if f.name() == "coalesce" => {
            matches!(f.args.as_slice(), [arg, _] if oid_array_expr(arg, input))
        }
        _ => false,
    }
}

/// Use the same PostgreSQL types for Describe and for encoding the result.
pub fn plan_to_pg_fields(
    plan: &LogicalPlan,
    format: &Format,
    options: Option<Arc<FormatOptions>>,
) -> PgWireResult<Vec<FieldInfo>> {
    let mut fields = arrow_schema_to_pg_fields(plan.schema().as_arrow(), format, options)?;
    for (i, field) in fields.iter_mut().enumerate() {
        if *field.datatype() == Type::INT4_ARRAY && oid_array_column(plan, i) {
            *field = FieldInfo::new(
                field.name().into(),
                None,
                None,
                Type::OID_ARRAY,
                field.format(),
            )
            .with_format_options(field.format_options().clone());
        }
    }
    Ok(fields)
}

pub async fn encode_dataframe(
    df: DataFrame,
    format: &Format,
    data_format_options: Option<Arc<FormatOptions>>,
) -> PgWireResult<QueryResponse> {
    let fields = Arc::new(plan_to_pg_fields(
        df.logical_plan(),
        format,
        data_format_options,
    )?);

    let recordbatch_stream = df
        .execute_stream()
        .await
        .map_err(|e| PgWireError::ApiError(Box::new(e)))?;

    let fields_ref = fields.clone();
    let pg_row_stream = recordbatch_stream
        .map(move |rb: datafusion::error::Result<RecordBatch>| {
            let row_stream: Box<dyn Iterator<Item = PgWireResult<DataRow>> + Send + Sync> = match rb
            {
                Ok(rb) => encode_recordbatch(fields_ref.clone(), rb),
                Err(e) => Box::new(iter::once(Err(PgWireError::ApiError(e.into())))),
            };
            stream::iter(row_stream)
        })
        .flatten();
    Ok(QueryResponse::new(fields, pg_row_stream))
}

fn invalid_parameter_error(msg: impl Into<String>) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".to_owned(),
        "22023".to_owned(),
        msg.into(),
    )))
}

fn out_of_range_error(source: &str, value: i64, target: &DataType) -> PgWireError {
    invalid_parameter_error(format!(
        "{} value {} is out of range for {:?}",
        source, value, target
    ))
}

fn checked_int_cast<T>(value: i64, target: &DataType) -> PgWireResult<T>
where
    T: TryFrom<i64>,
{
    T::try_from(value).map_err(|_| out_of_range_error("INT", value, target))
}

/// [`checked_int_cast`] lifted to an optional value.
fn checked_int_cast_opt<T>(value: Option<i64>, target: &DataType) -> PgWireResult<Option<T>>
where
    T: TryFrom<i64>,
{
    value.map(|n| checked_int_cast(n, target)).transpose()
}

fn coerce_int_value(value: Option<i64>, target: &DataType) -> PgWireResult<ScalarValue> {
    match target {
        DataType::Int8 => Ok(ScalarValue::Int8(checked_int_cast_opt(value, target)?)),
        DataType::Int16 => Ok(ScalarValue::Int16(checked_int_cast_opt(value, target)?)),
        DataType::Int32 => Ok(ScalarValue::Int32(checked_int_cast_opt(value, target)?)),
        DataType::Int64 => Ok(ScalarValue::Int64(value)),
        DataType::UInt8 => Ok(ScalarValue::UInt8(checked_int_cast_opt(value, target)?)),
        DataType::UInt16 => Ok(ScalarValue::UInt16(checked_int_cast_opt(value, target)?)),
        DataType::UInt32 => Ok(ScalarValue::UInt32(checked_int_cast_opt(value, target)?)),
        DataType::UInt64 => Ok(ScalarValue::UInt64(checked_int_cast_opt(value, target)?)),
        DataType::Float16 => coerce_float_value(value.map(|n| n as f64), target),
        DataType::Float32 => Ok(ScalarValue::Float32(value.map(|n| n as f32))),
        DataType::Float64 => Ok(ScalarValue::Float64(value.map(|n| n as f64))),
        DataType::Timestamp(TimeUnit::Second, _) => Ok(ScalarValue::TimestampSecond(value, None)),
        DataType::Timestamp(TimeUnit::Millisecond, _) => Ok(ScalarValue::TimestampMillisecond(
            value.map(|n| n * 1000),
            None,
        )),
        DataType::Timestamp(TimeUnit::Microsecond, _) => Ok(ScalarValue::TimestampMicrosecond(
            value.map(|n| n * 1_000_000),
            None,
        )),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => Ok(ScalarValue::TimestampNanosecond(
            value.map(|n| n * 1_000_000_000),
            None,
        )),
        _ => Err(invalid_parameter_error(format!(
            "Cannot coerce integer value to {:?}",
            target
        ))),
    }
}

fn checked_float_cast<T>(value: f64, target: &DataType) -> PgWireResult<T>
where
    T: TryFrom<i64>,
{
    if !value.is_finite() {
        return Err(invalid_parameter_error(format!(
            "FLOAT value {} is out of range for {:?}",
            value, target
        )));
    }
    let n = value as i64;
    if (n as f64 - value).abs() > f64::EPSILON {
        return Err(out_of_range_error("FLOAT", n, target));
    }
    T::try_from(n).map_err(|_| out_of_range_error("FLOAT", n, target))
}

/// [`checked_float_cast`] lifted to an optional value.
fn checked_float_cast_opt<T>(value: Option<f64>, target: &DataType) -> PgWireResult<Option<T>>
where
    T: TryFrom<i64>,
{
    value.map(|n| checked_float_cast(n, target)).transpose()
}

fn coerce_float_value(value: Option<f64>, target: &DataType) -> PgWireResult<ScalarValue> {
    match target {
        DataType::Int8 => Ok(ScalarValue::Int8(checked_float_cast_opt(value, target)?)),
        DataType::Int16 => Ok(ScalarValue::Int16(checked_float_cast_opt(value, target)?)),
        DataType::Int32 => Ok(ScalarValue::Int32(checked_float_cast_opt(value, target)?)),
        DataType::Int64 => Ok(ScalarValue::Int64(checked_float_cast_opt(value, target)?)),
        DataType::UInt8 => Ok(ScalarValue::UInt8(checked_float_cast_opt(value, target)?)),
        DataType::UInt16 => Ok(ScalarValue::UInt16(checked_float_cast_opt(value, target)?)),
        DataType::UInt32 => Ok(ScalarValue::UInt32(checked_float_cast_opt(value, target)?)),
        DataType::UInt64 => Ok(ScalarValue::UInt64(checked_float_cast_opt(value, target)?)),
        DataType::Float16 => Ok(ScalarValue::Float16(value.map(f16::from_f64))),
        DataType::Float32 => Ok(ScalarValue::Float32(value.map(|n| n as f32))),
        DataType::Float64 => Ok(ScalarValue::Float64(value)),
        _ => Err(invalid_parameter_error(format!(
            "Cannot coerce float value to {:?}",
            target
        ))),
    }
}

fn coerce_timestamp_value(
    value: Option<NaiveDateTime>,
    target: &DataType,
) -> PgWireResult<ScalarValue> {
    match target {
        DataType::Timestamp(TimeUnit::Second, _) => Ok(ScalarValue::TimestampSecond(
            value.map(|t| t.and_utc().timestamp()),
            None,
        )),
        DataType::Timestamp(TimeUnit::Millisecond, _) => Ok(ScalarValue::TimestampMillisecond(
            value.map(|t| t.and_utc().timestamp_millis()),
            None,
        )),
        DataType::Timestamp(TimeUnit::Microsecond, _) => Ok(ScalarValue::TimestampMicrosecond(
            value.map(|t| t.and_utc().timestamp_micros()),
            None,
        )),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => Ok(ScalarValue::TimestampNanosecond(
            value.and_then(|t| t.and_utc().timestamp_nanos_opt()),
            None,
        )),
        _ => Err(invalid_parameter_error(format!(
            "Cannot coerce TIMESTAMP to {:?}",
            target
        ))),
    }
}

fn coerce_timestamptz_value(
    value: Option<DateTime<FixedOffset>>,
    target: &DataType,
) -> PgWireResult<ScalarValue> {
    match target {
        DataType::Timestamp(unit, tz) => {
            let tz = tz.clone();
            match unit {
                TimeUnit::Second => Ok(ScalarValue::TimestampSecond(
                    value.map(|t| t.timestamp()),
                    tz,
                )),
                TimeUnit::Millisecond => Ok(ScalarValue::TimestampMillisecond(
                    value.map(|t| t.timestamp_millis()),
                    tz,
                )),
                TimeUnit::Microsecond => Ok(ScalarValue::TimestampMicrosecond(
                    value.map(|t| t.timestamp_micros()),
                    tz,
                )),
                TimeUnit::Nanosecond => Ok(ScalarValue::TimestampNanosecond(
                    value.and_then(|t| t.timestamp_nanos_opt()),
                    tz,
                )),
            }
        }
        _ => Err(invalid_parameter_error(format!(
            "Cannot coerce TIMESTAMPTZ to {:?}",
            target
        ))),
    }
}

fn coerce_interval_value(value: Option<Interval>, target: &DataType) -> PgWireResult<ScalarValue> {
    match target {
        DataType::Interval(IntervalUnit::YearMonth) => {
            let Some(i) = value else {
                return Ok(ScalarValue::IntervalYearMonth(None));
            };
            if i.days != 0 || i.microseconds != 0 {
                return Err(invalid_parameter_error(
                    "Cannot coerce INTERVAL with days or time components to YearMonth interval",
                ));
            }
            Ok(ScalarValue::IntervalYearMonth(Some(i.months)))
        }
        DataType::Interval(IntervalUnit::DayTime) => {
            let Some(i) = value else {
                return Ok(ScalarValue::IntervalDayTime(None));
            };
            if i.months != 0 {
                return Err(invalid_parameter_error(
                    "Cannot coerce INTERVAL with months component to DayTime interval",
                ));
            }
            if i.microseconds % 1000 != 0 {
                return Err(invalid_parameter_error(
                    "Cannot coerce INTERVAL with sub-millisecond precision to DayTime interval",
                ));
            }
            Ok(ScalarValue::new_interval_dt(
                i.days,
                (i.microseconds / 1000) as i32,
            ))
        }
        DataType::Interval(IntervalUnit::MonthDayNano) | DataType::Duration(_) => {
            Ok(if let Some(i) = value {
                ScalarValue::new_interval_mdn(i.months, i.days, i.microseconds * 1_000i64)
            } else {
                ScalarValue::IntervalMonthDayNano(None)
            })
        }
        _ => Err(invalid_parameter_error(format!(
            "Cannot coerce INTERVAL to {:?}",
            target
        ))),
    }
}

/// Converts `value` to the mantissa of a decimal of type `D` with the precision
/// `p` and the scale `s`.
fn rescale_numeric<D: DecimalType>(
    value: Option<Decimal>,
    p: u8,
    s: i8,
    target: &DataType,
) -> PgWireResult<Option<D::Native>>
where
    D::Native: DecimalCast + ArrowNativeTypeOp,
{
    value
        .map(|n| {
            // A `Decimal` mantissa has at most 29 digits and a scale of at most
            // 28, so it is a valid `Decimal128(38, scale)`.
            rescale_decimal::<Decimal128Type, D>(n.mantissa(), 38, n.scale() as i8, p, s)
                .ok_or_else(|| {
                    invalid_parameter_error(format!(
                        "NUMERIC value {n} is out of range for {target:?}"
                    ))
                })
        })
        .transpose()
}

fn coerce_numeric_value(value: Option<Decimal>, target: &DataType) -> PgWireResult<ScalarValue> {
    Ok(match target {
        DataType::Decimal32(p, s) => ScalarValue::Decimal32(
            rescale_numeric::<Decimal32Type>(value, *p, *s, target)?,
            *p,
            *s,
        ),
        DataType::Decimal64(p, s) => ScalarValue::Decimal64(
            rescale_numeric::<Decimal64Type>(value, *p, *s, target)?,
            *p,
            *s,
        ),
        DataType::Decimal128(p, s) => ScalarValue::Decimal128(
            rescale_numeric::<Decimal128Type>(value, *p, *s, target)?,
            *p,
            *s,
        ),
        DataType::Decimal256(p, s) => ScalarValue::Decimal256(
            rescale_numeric::<Decimal256Type>(value, *p, *s, target)?,
            *p,
            *s,
        ),
        DataType::UInt64 => ScalarValue::UInt64(value.and_then(|n| n.to_u64())),
        DataType::UInt32 => ScalarValue::UInt32(value.and_then(|n| n.to_u32())),
        DataType::Int64 => ScalarValue::Int64(value.and_then(|n| n.to_i64())),
        DataType::Int32 => ScalarValue::Int32(value.and_then(|n| n.to_i32())),
        DataType::Float64 => ScalarValue::Float64(value.and_then(|n| n.to_f64())),
        DataType::Float32 => ScalarValue::Float32(value.and_then(|n| n.to_f32())),
        _ => {
            return Err(invalid_parameter_error(format!(
                "Cannot coerce NUMERIC to {:?}",
                target
            )));
        }
    })
}

/// The `Decimal128` type of numeric parameters without an expected type.
///
/// The largest scale of the values keeps every value exact: rescaling up never
/// loses digits and 38 digits fit any `Decimal` mantissa at any `Decimal`
/// scale.
fn default_numeric_type<'a>(values: impl IntoIterator<Item = &'a Decimal>) -> DataType {
    let scale = values.into_iter().map(|n| n.scale()).max().unwrap_or(0);
    DataType::Decimal128(38, scale as i8)
}

/// The Arrow type of a `timestamptz` parameter when DataFusion has no
/// expected type: the decoded instants are converted to UTC.
fn default_timestamptz_type() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into()))
}

fn coerce_time_value(value: Option<NaiveTime>, target: &DataType) -> ScalarValue {
    match target {
        DataType::Time64(TimeUnit::Microsecond) => {
            ScalarValue::Time64Microsecond(value.map(time_to_time64us))
        }
        DataType::Time32(TimeUnit::Millisecond) => {
            ScalarValue::Time32Millisecond(value.map(time_to_time32ms))
        }
        DataType::Time32(TimeUnit::Second) => ScalarValue::Time32Second(value.map(time_to_time32s)),
        _ => ScalarValue::Time64Nanosecond(value.map(time_to_time64ns)),
    }
}

fn coerce_uuid_value(value: Option<uuid::Uuid>, target: &DataType) -> ScalarValue {
    let as_text = || value.map(|uuid| uuid.to_string());
    match target {
        DataType::Utf8 => ScalarValue::Utf8(as_text()),
        DataType::LargeUtf8 => ScalarValue::LargeUtf8(as_text()),
        DataType::Utf8View => ScalarValue::Utf8View(as_text()),
        _ => ScalarValue::FixedSizeBinary(16, value.map(|uuid| uuid.into_bytes().into())),
    }
}

fn coerce_text_value(value: Option<String>, target: &DataType) -> ScalarValue {
    match target {
        DataType::LargeUtf8 => ScalarValue::LargeUtf8(value),
        DataType::Utf8View => ScalarValue::Utf8View(value),
        _ => ScalarValue::Utf8(value),
    }
}

fn coerce_binary_value(value: Option<Vec<u8>>, target: &DataType) -> ScalarValue {
    match target {
        DataType::LargeBinary => ScalarValue::LargeBinary(value),
        DataType::BinaryView => ScalarValue::BinaryView(value),
        DataType::FixedSizeBinary(n) if value.as_ref().is_none_or(|v| v.len() == *n as usize) => {
            ScalarValue::FixedSizeBinary(*n, value)
        }
        _ => ScalarValue::Binary(value),
    }
}

/// Wraps `value`, coerced towards [`logical_type`]`(target)`, into the
/// dictionary or run-end encoding of `target`. A value that could not be
/// coerced to the type of the encoded values is left as is.
fn encode_scalar(value: ScalarValue, target: &DataType) -> ScalarValue {
    let (values_type, wrap): (_, Box<dyn FnOnce(ScalarValue) -> ScalarValue>) = match target {
        DataType::Dictionary(key_type, value_type) => (
            value_type.as_ref(),
            Box::new(|v| ScalarValue::Dictionary(key_type.clone(), Box::new(v))),
        ),
        DataType::RunEndEncoded(run_ends_field, value_field) => (
            value_field.data_type(),
            Box::new(|v| {
                ScalarValue::RunEndEncoded(run_ends_field.clone(), value_field.clone(), Box::new(v))
            }),
        ),
        _ => return value,
    };
    let value = encode_scalar(value, values_type);
    if value.data_type() == *values_type {
        wrap(value)
    } else {
        value
    }
}

/// The element type of the list type DataFusion inferred for an array
/// parameter, used as the coercion target of each element.
fn inferred_element_type(inferred: Option<&DataType>) -> Option<&DataType> {
    list_element_field(inferred?).map(|field| field.data_type())
}

/// Tags `field` with an Arrow extension type if its data type is one of the
/// extension storage types, e.g. not for UUIDs coerced to text.
fn try_tag_extension(field: &mut Field, extension: impl ExtensionType) {
    // On error the field is left unchanged.
    let _ = field.try_with_extension_type(extension);
}

/// Builds the `ScalarValue::List` of an array parameter by converting each
/// element with `convert`, and its element field tagged by `tag`.
///
/// The list element type is the type `convert` gives to a null element: it
/// only depends on the coercion target, so it matches the type of every
/// converted element, and empty or null arrays get the same type as the
/// non-empty ones.
fn list_param_value<T>(
    values: Option<Vec<Option<T>>>,
    convert: impl Fn(Option<T>) -> PgWireResult<ScalarValue>,
    tag: impl FnOnce(&mut Field),
) -> PgWireResult<ScalarValue> {
    let mut field = Field::new_list_field(convert(None)?.data_type(), true);
    tag(&mut field);
    let Some(values) = values else {
        return Ok(ScalarValue::List(Arc::new(ListArray::new_null(
            Arc::new(field),
            1,
        ))));
    };
    let values = if values.is_empty() {
        new_empty_array(field.data_type())
    } else {
        let values = values
            .into_iter()
            .map(convert)
            .collect::<PgWireResult<Vec<_>>>()?;
        ScalarValue::iter_to_array(values).map_err(|e| PgWireError::ApiError(Box::new(e)))?
    };
    Ok(SingleRowListArrayBuilder::new(values)
        .with_field(&field)
        .build_list_scalar())
}

/// The values of a parameter decoded by [`ParamDecoder::convert`].
enum Decoded<T> {
    Single(Option<T>),
    /// `None` for a null array.
    Array(Option<Vec<Option<T>>>),
}

impl<T> Decoded<T> {
    /// The non-null values.
    fn values(&self) -> impl Iterator<Item = &T> {
        let (single, array) = match self {
            Decoded::Single(value) => (value.as_ref(), None),
            Decoded::Array(values) => (None, values.as_ref()),
        };
        single
            .into_iter()
            .chain(array.into_iter().flatten().flatten())
    }
}

/// Decodes a parameter that is either a single value or an array of values,
/// so that each Postgres type is described once for both shapes.
///
/// An array is decoded as values of its element type, each converted like a
/// single value towards the element type of the inferred list type.
struct ParamDecoder<'p, S> {
    portal: &'p Portal<S>,
    index: usize,
    pg_type: &'p Type,
    is_array: bool,
    /// The type of the single value or of the array elements.
    element_type: &'p Type,
    /// The inferred type of the single value or of the array elements.
    target: Option<&'p DataType>,
}

impl<'p, S: Clone> ParamDecoder<'p, S> {
    fn new(
        portal: &'p Portal<S>,
        index: usize,
        pg_type: &'p Type,
        inferred: Option<&'p DataType>,
    ) -> Self {
        let (is_array, element_type, target) = if let Kind::Array(element_type) = pg_type.kind() {
            (true, element_type, inferred_element_type(inferred))
        } else {
            (false, pg_type, inferred)
        };
        Self {
            portal,
            index,
            pg_type,
            is_array,
            element_type,
            target,
        }
    }

    /// Decodes the values as `T` and converts them with `convert`, called with
    /// the inferred target type or, when there is none, the type `default`
    /// gives for the decoded values. `tag` sets the Arrow extension type of the
    /// value field, or of the list element field for arrays.
    fn convert<T>(
        &self,
        default: impl FnOnce(&Decoded<T>) -> DataType,
        convert: impl Fn(Option<T>, &DataType) -> PgWireResult<ScalarValue>,
        tag: impl FnOnce(&mut Field),
    ) -> PgWireResult<ScalarAndMetadata>
    where
        T: FromSqlOwned + for<'a> FromSqlText<'a>,
    {
        let values = if self.is_array {
            Decoded::Array(self.portal.parameter(self.index, self.pg_type)?)
        } else {
            Decoded::Single(self.portal.parameter(self.index, self.pg_type)?)
        };
        let default_target;
        let target = if let Some(target) = self.target {
            target
        } else {
            default_target = default(&values);
            &default_target
        };
        let convert = |v| Ok(encode_scalar(convert(v, logical_type(target))?, target));
        let value = match values {
            Decoded::Array(values) => return Ok(list_param_value(values, convert, tag)?.into()),
            Decoded::Single(value) => convert(value)?,
        };
        let mut field = Field::new("", value.data_type(), true);
        tag(&mut field);
        let metadata = (!field.metadata().is_empty()).then(|| (&field).into());
        Ok(ScalarAndMetadata::new(value, metadata))
    }
}

/// A [`ParamDecoder::convert`] tag for values without an Arrow extension type.
fn no_extension(_: &mut Field) {}

/// A Postgres `oid` parameter decoded as a signed `i32`.
///
/// Postgres has no unsigned integer types, and DataFusion catalog `oid` columns
/// are stored as `Int32`, so decode the 4-byte OID value directly as `i32`
/// rather than going through `u32`.
#[derive(Debug)]
struct OidParam(i32);

impl<'a> postgres_types::FromSql<'a> for OidParam {
    fn from_sql(
        _ty: &Type,
        raw: &'a [u8],
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        let bytes = raw
            .try_into()
            .map_err(|_| "oid parameter must be exactly 4 bytes")?;
        Ok(OidParam(i32::from_be_bytes(bytes)))
    }

    fn accepts(ty: &Type) -> bool {
        ty == &Type::OID
    }
}

impl<'a> FromSqlText<'a> for OidParam {
    fn from_sql_text(
        _ty: &Type,
        input: &'a [u8],
        _format_options: &FormatOptions,
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        let text = std::str::from_utf8(input)?;
        let value: i64 = text.trim().parse()?;
        Ok(OidParam(value as i32))
    }
}

/// A Postgres `json` or `jsonb` parameter decoded as its JSON text.
#[derive(Debug)]
struct JsonParam(String);

impl<'a> postgres_types::FromSql<'a> for JsonParam {
    #[inline]
    fn from_sql(
        ty: &Type,
        raw: &'a [u8],
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        // The binary `jsonb` format is the JSON text prefixed by a version byte,
        // and `1` is the only version Postgres defines.
        let text = if *ty == Type::JSONB {
            let Some((1, text)) = raw.split_first() else {
                return Err("unsupported jsonb binary format version".into());
            };
            text
        } else {
            raw
        };
        Ok(JsonParam(std::str::from_utf8(text)?.to_owned()))
    }

    #[inline]
    fn accepts(ty: &Type) -> bool {
        matches!(*ty, Type::JSON | Type::JSONB)
    }
}

impl<'a> FromSqlText<'a> for JsonParam {
    #[inline]
    fn from_sql_text(
        _ty: &Type,
        input: &'a [u8],
        _format_options: &FormatOptions,
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(JsonParam(std::str::from_utf8(input)?.to_owned()))
    }
}

/// Decode a pgvector parameter value sent by a client over the wire. A
/// `halfvec` value holds its elements widened from half precision.
#[cfg(feature = "pgvector")]
#[derive(Debug)]
struct VectorParam(Vec<f32>);

#[cfg(feature = "pgvector")]
impl VectorParam {
    fn kind(ty: &Type) -> Result<PgVectorKind, Box<dyn std::error::Error + Send + Sync>> {
        PgVectorKind::from_oid(ty.oid())
            .ok_or_else(|| format!("{} is not a pgvector type", ty.name()).into())
    }

    /// The pgvector binary layout is a big-endian `u16` dimension, an unused
    /// `u16` that must be 0, then that many big-endian IEEE elements at the
    /// precision of `kind`.
    fn from_binary(
        kind: PgVectorKind,
        raw: &[u8],
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let name = kind.name();
        let Some((header, elements)) = raw.split_first_chunk::<4>() else {
            return Err(format!("{name} parameter binary payload too short").into());
        };
        let dim = u16::from_be_bytes([header[0], header[1]]) as usize;
        let unused = u16::from_be_bytes([header[2], header[3]]);
        if unused != 0 {
            return Err(
                format!("{name} parameter binary payload has a non-zero unused word").into(),
            );
        }
        if dim == 0 {
            return Err(format!("{name} parameter dimension must be positive").into());
        }
        let element_size = kind.element_type().primitive_width().unwrap_or_default();
        if elements.len() != dim * element_size {
            return Err(format!("{name} parameter binary payload has wrong length").into());
        }
        let values = match kind {
            PgVectorKind::Vector => elements
                .as_chunks::<4>()
                .0
                .iter()
                .map(|e| f32::from_be_bytes(*e))
                .collect(),
            PgVectorKind::HalfVec => elements
                .as_chunks::<2>()
                .0
                .iter()
                .map(|e| f16::from_be_bytes(*e).to_f32())
                .collect(),
        };
        Ok(VectorParam(values))
    }

    /// The pgvector text form is `[1,2,3]`. Like pgvector's `halfvec_in`, a
    /// `halfvec` element is rounded to half precision, and rejected if it
    /// overflows it.
    fn from_text(
        kind: PgVectorKind,
        raw: &[u8],
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let text = std::str::from_utf8(raw)?;
        let Some(mut values) = parse_vector_text(text) else {
            return Err(format!(
                "invalid {} text parameter (expected e.g. [1,2,3])",
                kind.name()
            )
            .into());
        };
        if kind == PgVectorKind::HalfVec {
            for v in &mut values {
                *v = f16::from_f32(*v).to_f32();
                if !v.is_finite() {
                    return Err("halfvec parameter element out of range".into());
                }
            }
        }
        Ok(VectorParam(values))
    }
}

/// Parse a pgvector text literal such as `[1,2,3]` into its `f32` elements.
///
/// This is the single home for the pgvector text format: it is used by the
/// wire parameter decoder above and by the SQL-level rewrite in
/// `datafusion-postgres`. It rejects malformed input and non-finite elements
/// (`inf`/`NaN`), which cannot be re-rendered as valid SQL number literals.
pub fn parse_vector_text(text: &str) -> Option<Vec<f32>> {
    let inner = text.trim().strip_prefix('[')?.strip_suffix(']')?;
    if inner.trim().is_empty() {
        return None;
    }
    inner
        .split(',')
        .map(|part| part.trim().parse::<f32>().ok().filter(|v| v.is_finite()))
        .collect()
}

#[cfg(feature = "pgvector")]
impl<'a> postgres_types::FromSql<'a> for VectorParam {
    fn from_sql(
        ty: &Type,
        raw: &'a [u8],
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        VectorParam::from_binary(VectorParam::kind(ty)?, raw)
    }

    fn accepts(ty: &Type) -> bool {
        PgVectorKind::from_oid(ty.oid()).is_some()
    }
}

#[cfg(feature = "pgvector")]
impl<'a> FromSqlText<'a> for VectorParam {
    fn from_sql_text(
        ty: &Type,
        input: &'a [u8],
        _format_options: &FormatOptions,
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        VectorParam::from_text(VectorParam::kind(ty)?, input)
    }
}

/// Turn a decoded `kind` parameter into the DataFusion scalar expected by the
/// `vector(n)`/`halfvec(n)` column it is bound to.
#[cfg(feature = "pgvector")]
fn vector_param_to_scalar(
    kind: PgVectorKind,
    value: Option<VectorParam>,
    target: &DataType,
) -> PgWireResult<ScalarValue> {
    use datafusion::arrow::array::{FixedSizeListArray, Float32Array};
    use datafusion::arrow::compute::cast;

    let (dim, inner) = match target {
        DataType::FixedSizeList(field, n) => (*n as usize, field.clone()),
        DataType::List(field) => (0, field.clone()),
        _ => (
            0,
            Arc::new(Field::new_list_field(kind.element_type(), true)),
        ),
    };

    let Some(VectorParam(values)) = value else {
        // SQL NULL vector: a single null FixedSizeList element.
        let array = FixedSizeListArray::new_null(inner, dim as i32, 1);
        return Ok(ScalarValue::FixedSizeList(Arc::new(array)));
    };
    let len = values.len();
    // The column decides the element precision: a `vector` parameter may be
    // bound to a `halfvec` column and conversely, as Postgres casts them.
    let elements = cast(&Float32Array::from(values), inner.data_type())
        .map_err(|e| invalid_parameter_error(e.to_string()))?;

    // Fixed-dimension vector column (`vector(n)`): honor the declared size.
    if dim > 0 {
        if len != dim {
            return Err(invalid_parameter_error(format!(
                "expected {dim} dimensions for {} parameter, got {len}",
                kind.name(),
            )));
        }
        let array = FixedSizeListArray::try_new(inner, dim as i32, elements, None)
            .map_err(|e| invalid_parameter_error(e.to_string()))?;
        return Ok(ScalarValue::FixedSizeList(Arc::new(array)));
    }

    // Bare `vector` (no declared dimension): a plain list.
    Ok(SingleRowListArrayBuilder::new(elements)
        .with_field(&inner)
        .build_list_scalar())
}

/// Deserialize client provided parameter data.
///
/// First we try to use the type information from `pg_type_hint`, which is
/// provided by the client.
/// If the type is empty or unknown, we fallback to datafusion inferenced type
/// from `inferenced_types`.
/// An error will be raised when neither sources can provide type information.
///
/// This is a convenience wrapper that passes no server-decided parameter types
/// (see [`deserialize_parameters_with_server_types`]).
pub fn deserialize_parameters<S>(
    portal: &Portal<S>,
    inferenced_types: &[Option<&DataType>],
) -> PgWireResult<ParamValues>
where
    S: Clone,
{
    deserialize_parameters_with_server_types(portal, inferenced_types, &[])
}

/// Deserialize client provided parameter data using the server-decided
/// parameter wire types.
///
/// pgwire does not persist the parameter types it advertised in
/// `ParameterDescription` onto the portal, so the caller recomputes them from
/// the logical plan (see the planner's parameter overrides) and passes them in
/// `server_types` (positionally aligned with the parameters). A value of `None`
/// for a position means "no server-decided type", falling back to the client's
/// `pg_type_hint` and then the DataFusion-inferred type.
///
/// This is what lets semantically-typed parameters (e.g. a pgvector `vector`
/// bound to a `vector(n)` column) be decoded with their real wire format rather
/// than the physical Arrow type mapping (`FixedSizeList` -> `float4[]`).
pub fn deserialize_parameters_with_server_types<S>(
    portal: &Portal<S>,
    inferenced_types: &[Option<&DataType>],
    server_types: &[Option<&Type>],
) -> PgWireResult<ParamValues>
where
    S: Clone,
{
    fn get_pg_type(
        server_type: Option<&Type>,
        pg_type_hint: Option<Type>,
        inferenced_type: Option<&DataType>,
    ) -> PgWireResult<Type> {
        // The client-provided hint (Parse parameter type OIDs) wins: it is the
        // type the client actually encoded the parameter with. The
        // server-decided type is only a fallback for clients that send no
        // types (e.g. tokio-postgres); it carries the semantically-typed
        // overrides (oid-alias, pgvector) that the physical Arrow mapping
        // would otherwise lose.
        if let Some(ty) = pg_type_hint {
            Ok(ty)
        } else if let Some(ty) = server_type
            && *ty != Type::UNKNOWN
        {
            Ok(ty.clone())
        } else if let Some(infer_type) = inferenced_type {
            into_pg_type(infer_type)
        } else {
            Ok(Type::UNKNOWN)
        }
    }

    let param_len = portal.parameter_len();
    let mut deserialized_params = Vec::with_capacity(param_len);
    for i in 0..param_len {
        let inferenced_type = inferenced_types.get(i).copied().flatten();
        let server_type = server_types.get(i).and_then(|t| *t);
        let pg_type = get_pg_type(
            server_type,
            portal
                .statement
                .parameter_types
                .get(i)
                .and_then(|f| f.clone()),
            inferenced_type,
        )?;

        let param = ParamDecoder::new(portal, i, &pg_type, inferenced_type);
        // pgvector parameters (binary or text form).
        #[cfg(feature = "pgvector")]
        if let Some(kind) = PgVectorKind::from_oid(param.element_type.oid()) {
            deserialized_params.push(param.convert::<VectorParam>(
                |_| DataType::new_list(kind.element_type(), true),
                |v, t| vector_param_to_scalar(kind, v, t),
                no_extension,
            )?);
            continue;
        }
        deserialized_params.push(match *param.element_type {
            Type::BOOL => param.convert::<bool>(
                |_| DataType::Boolean,
                |v, _| Ok(ScalarValue::Boolean(v)),
                no_extension,
            )?,
            Type::CHAR => param.convert::<i8>(
                |_| DataType::Int8,
                |v, _| Ok(ScalarValue::Int8(v)),
                no_extension,
            )?,
            Type::INT2 => param.convert::<i16>(
                |_| DataType::Int16,
                |v, t| coerce_int_value(v.map(i64::from), t),
                no_extension,
            )?,
            Type::INT4 => param.convert::<i32>(
                |_| DataType::Int32,
                |v, t| coerce_int_value(v.map(i64::from), t),
                no_extension,
            )?,
            // Postgres `oid` is unsigned 32-bit on the wire, but DataFusion
            // catalog oid columns are Int32.
            Type::OID => param.convert::<OidParam>(
                |_| DataType::Int32,
                |v, t| coerce_int_value(v.map(|OidParam(oid)| i64::from(oid)), t),
                no_extension,
            )?,
            Type::INT8 => {
                param.convert::<i64>(|_| DataType::Int64, coerce_int_value, no_extension)?
            }
            Type::FLOAT4 => param.convert::<f32>(
                |_| DataType::Float32,
                |v, t| coerce_float_value(v.map(f64::from), t),
                no_extension,
            )?,
            Type::FLOAT8 => {
                param.convert::<f64>(|_| DataType::Float64, coerce_float_value, no_extension)?
            }
            Type::NUMERIC => param.convert::<Decimal>(
                |values| default_numeric_type(values.values()),
                coerce_numeric_value,
                no_extension,
            )?,
            Type::TEXT | Type::VARCHAR => param.convert::<String>(
                |_| DataType::Utf8,
                |v, t| Ok(coerce_text_value(v, t)),
                no_extension,
            )?,
            Type::BYTEA => param.convert::<Vec<u8>>(
                |_| DataType::Binary,
                |v, t| Ok(coerce_binary_value(v, t)),
                no_extension,
            )?,
            Type::TIMESTAMP => param.convert::<NaiveDateTime>(
                |_| DataType::Timestamp(TimeUnit::Microsecond, None),
                coerce_timestamp_value,
                no_extension,
            )?,
            Type::TIMESTAMPTZ => param.convert::<DateTime<FixedOffset>>(
                |_| default_timestamptz_type(),
                coerce_timestamptz_value,
                no_extension,
            )?,
            Type::DATE => param.convert::<NaiveDate>(
                |_| DataType::Date32,
                |v, _| Ok(ScalarValue::Date32(v.map(Date32Type::from_naive_date))),
                no_extension,
            )?,
            Type::TIME => param.convert::<NaiveTime>(
                |_| DataType::Time64(TimeUnit::Nanosecond),
                |v, t| Ok(coerce_time_value(v, t)),
                no_extension,
            )?,
            Type::INTERVAL => param.convert::<Interval>(
                |_| DataType::Interval(IntervalUnit::MonthDayNano),
                coerce_interval_value,
                no_extension,
            )?,
            Type::UUID => param.convert::<uuid::Uuid>(
                |_| DataType::FixedSizeBinary(16),
                |v, t| Ok(coerce_uuid_value(v, t)),
                |field| try_tag_extension(field, Uuid),
            )?,
            Type::JSON | Type::JSONB => param.convert::<JsonParam>(
                |_| DataType::Utf8,
                |v, t| Ok(coerce_text_value(v.map(|JsonParam(text)| text), t)),
                |field| try_tag_extension(field, Json::default()),
            )?,
            // Money is stored as int64 cents.
            Type::MONEY => param.convert::<i64>(
                |_| DataType::Int64,
                |v, _| Ok(ScalarValue::Int64(v)),
                no_extension,
            )?,
            // IP and MAC addresses are stored as strings for now.
            Type::INET | Type::MACADDR => param.convert::<String>(
                |_| DataType::Utf8,
                |v, t| Ok(coerce_text_value(v, t)),
                no_extension,
            )?,
            // TODO: add more advanced types (composite types, ranges, etc.)
            _ => unknown_param_value(portal, i, &pg_type)?.into(),
        });
    }

    Ok(ParamValues::List(deserialized_params))
}

/// Decodes a parameter of a type that is not supported, or that neither the
/// client nor DataFusion could provide, as a string, or a list of strings if it
/// looks like an array.
fn unknown_param_value<S: Clone>(
    portal: &Portal<S>,
    index: usize,
    pg_type: &Type,
) -> PgWireResult<ScalarValue> {
    let Some(value) = portal.parameter::<String>(index, pg_type)? else {
        return Ok(ScalarValue::Utf8(None));
    };
    if !(value.starts_with('{') && value.ends_with('}')) {
        return Ok(ScalarValue::Utf8(Some(value)));
    }
    let items = value.trim_matches(|c| c == '{' || c == '}' || c == ' ');
    let items = items
        .split(',')
        .map(|s| Some(s.trim().to_string()))
        .collect();
    list_param_value(Some(items), |v| Ok(ScalarValue::Utf8(v)), no_extension)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::Array;
    use arrow::datatypes::{DataType, Field, i256};
    use arrow_schema::extension::{ExtensionType, Json, Uuid};
    use bytes::{Bytes, BytesMut};
    use chrono::{FixedOffset, NaiveDate, NaiveTime, TimeZone};
    use datafusion::{
        arrow::datatypes::{IntervalUnit, TimeUnit},
        common::{ParamValues, metadata::ScalarAndMetadata},
        scalar::ScalarValue,
    };
    use pg_interval::Interval;
    use pgwire::{
        api::{portal::Portal, stmt::StoredStatement},
        messages::{
            data::{FORMAT_CODE_BINARY, FORMAT_CODE_TEXT},
            extendedquery::Bind,
        },
    };
    use postgres_types::{ToSql, Type};
    use rust_decimal::Decimal;

    use crate::datatypes::df::deserialize_parameters;

    fn encode_param<T: ToSql + Sync>(value: &T, pg_type: &Type) -> Bytes {
        let mut buf = BytesMut::new();
        value.to_sql(pg_type, &mut buf).unwrap();
        buf.freeze()
    }

    fn make_raw_portal(data: Option<Bytes>, format: i16, pg_type: Type) -> Portal<&'static str> {
        let bind = Bind::new(None, None, vec![format], vec![data], vec![]);
        let stmt = StoredStatement::new("id".into(), "s", vec![Some(pg_type)]);
        Portal::try_new(&bind, Arc::new(stmt)).unwrap()
    }

    fn make_portal<T: ToSql + Sync>(value: &T, pg_type: Type) -> Portal<&'static str> {
        let data = encode_param(value, &pg_type);
        make_raw_portal(Some(data), FORMAT_CODE_BINARY, pg_type)
    }

    fn make_null_portal(pg_type: Type) -> Portal<&'static str> {
        make_raw_portal(None, FORMAT_CODE_BINARY, pg_type)
    }

    fn get_scalar(result: ParamValues) -> ScalarValue {
        let ParamValues::List(list) = result else {
            panic!("expected list");
        };
        assert_eq!(list.len(), 1);
        list.into_iter().next().unwrap().value().clone()
    }

    fn get_result(portal: &Portal<&'static str>, inferred: Option<&DataType>) -> ScalarValue {
        let result = deserialize_parameters(portal, &[inferred]).unwrap();
        get_scalar(result)
    }

    // -- Basic types --

    #[test]
    fn test_bool() {
        let portal = make_portal(&true, Type::BOOL);
        assert_eq!(get_result(&portal, None), ScalarValue::Boolean(Some(true)));

        let portal = make_null_portal(Type::BOOL);
        assert_eq!(get_result(&portal, None), ScalarValue::Boolean(None));
    }

    #[test]
    fn test_char() {
        let portal = make_portal(&42i8, Type::CHAR);
        assert_eq!(get_result(&portal, None), ScalarValue::Int8(Some(42)));
    }

    #[test]
    fn test_text_varchar() {
        for pg_type in [Type::TEXT, Type::VARCHAR] {
            let portal = make_portal(&"hello".to_string(), pg_type.clone());
            assert_eq!(
                get_result(&portal, None),
                ScalarValue::Utf8(Some("hello".to_string()))
            );
        }
    }

    #[test]
    fn test_text_large_utf8() {
        let portal = make_portal(&"hello".to_string(), Type::TEXT);
        assert_eq!(
            get_result(&portal, Some(&DataType::LargeUtf8)),
            ScalarValue::LargeUtf8(Some("hello".to_string()))
        );
    }

    #[test]
    fn test_bytea() {
        let portal = make_portal(&vec![1u8, 2, 3], Type::BYTEA);
        assert_eq!(
            get_result(&portal, None),
            ScalarValue::Binary(Some(vec![1, 2, 3]))
        );
    }

    #[test]
    fn test_bytea_coerce_to_binary_flavors() {
        let portal = make_portal(&vec![1u8, 2], Type::BYTEA);
        assert_eq!(
            get_result(&portal, Some(&DataType::LargeBinary)),
            ScalarValue::LargeBinary(Some(vec![1, 2]))
        );
        assert_eq!(
            get_result(&portal, Some(&DataType::BinaryView)),
            ScalarValue::BinaryView(Some(vec![1, 2]))
        );
        assert_eq!(
            get_result(&portal, Some(&DataType::FixedSizeBinary(2))),
            ScalarValue::FixedSizeBinary(2, Some(vec![1, 2]))
        );
        assert_eq!(
            get_result(&portal, Some(&DataType::FixedSizeBinary(3))),
            ScalarValue::Binary(Some(vec![1, 2]))
        );
    }

    #[test]
    fn test_text_coerce_to_encoded_types() {
        let portal = make_portal(&"hello".to_string(), Type::TEXT);
        let hello = || Box::new(ScalarValue::Utf8View(Some("hello".to_string())));
        let dictionary =
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8View));
        assert_eq!(
            get_result(&portal, Some(&dictionary)),
            ScalarValue::Dictionary(Box::new(DataType::Int32), hello())
        );
        let run_ends = Arc::new(Field::new("run_ends", DataType::Int32, false));
        let values = Arc::new(Field::new("values", DataType::Utf8View, true));
        assert_eq!(
            get_result(
                &portal,
                Some(&DataType::RunEndEncoded(run_ends.clone(), values.clone()))
            ),
            ScalarValue::RunEndEncoded(run_ends, values, hello())
        );
        // A value that can't have the type of the dictionary values is kept as is.
        let dictionary = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Int64));
        assert_eq!(
            get_result(&portal, Some(&dictionary)),
            ScalarValue::Utf8(Some("hello".to_string()))
        );
    }

    #[test]
    fn test_text_array_coerce_to_dictionary() {
        let portal = make_portal(&vec![Some("a"), None], Type::TEXT_ARRAY);
        let dictionary = DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8));
        let value = |v: Option<&str>| {
            ScalarValue::Dictionary(
                Box::new(DataType::Int8),
                Box::new(ScalarValue::Utf8(v.map(str::to_string))),
            )
        };
        assert_eq!(
            get_list_result(&portal, &dictionary),
            list(&[value(Some("a")), value(None)], &dictionary)
        );
    }

    // -- INT2 coercion --

    #[test]
    fn test_int2_direct() {
        let portal = make_portal(&42i16, Type::INT2);
        assert_eq!(get_result(&portal, None), ScalarValue::Int16(Some(42)));
    }

    #[test]
    fn test_int2_coerce_to_int32() {
        let portal = make_portal(&100i16, Type::INT2);
        assert_eq!(
            get_result(&portal, Some(&DataType::Int32)),
            ScalarValue::Int32(Some(100))
        );
    }

    #[test]
    fn test_int2_coerce_to_int64() {
        let portal = make_portal(&100i16, Type::INT2);
        assert_eq!(
            get_result(&portal, Some(&DataType::Int64)),
            ScalarValue::Int64(Some(100))
        );
    }

    #[test]
    fn test_int2_coerce_to_float64() {
        let portal = make_portal(&100i16, Type::INT2);
        assert_eq!(
            get_result(&portal, Some(&DataType::Float64)),
            ScalarValue::Float64(Some(100.0))
        );
    }

    #[test]
    fn test_int2_coerce_to_uint32() {
        let portal = make_portal(&100i16, Type::INT2);
        assert_eq!(
            get_result(&portal, Some(&DataType::UInt32)),
            ScalarValue::UInt32(Some(100))
        );
    }

    #[test]
    fn test_int2_null_coercion() {
        let portal = make_null_portal(Type::INT2);
        assert_eq!(
            get_result(&portal, Some(&DataType::Int64)),
            ScalarValue::Int64(None)
        );
    }

    // -- INT4 coercion --

    #[test]
    fn test_int4_coerce_to_int8() {
        let portal = make_portal(&42i32, Type::INT4);
        assert_eq!(
            get_result(&portal, Some(&DataType::Int8)),
            ScalarValue::Int8(Some(42))
        );
    }

    #[test]
    fn test_int4_coerce_to_int64() {
        let portal = make_portal(&100i32, Type::INT4);
        assert_eq!(
            get_result(&portal, Some(&DataType::Int64)),
            ScalarValue::Int64(Some(100))
        );
    }

    #[test]
    fn test_int4_coerce_to_uint64() {
        let portal = make_portal(&100i32, Type::INT4);
        assert_eq!(
            get_result(&portal, Some(&DataType::UInt64)),
            ScalarValue::UInt64(Some(100))
        );
    }

    #[test]
    fn test_int4_coerce_out_of_range() {
        let portal = make_portal(&300i32, Type::INT4);
        assert!(deserialize_parameters(&portal, &[Some(&DataType::Int8)]).is_err());
    }

    #[test]
    fn test_int4_coerce_negative_to_unsigned() {
        let portal = make_portal(&(-1i32), Type::INT4);
        assert!(deserialize_parameters(&portal, &[Some(&DataType::UInt64)]).is_err());
    }

    // -- INT8 coercion --

    #[test]
    fn test_int8_direct() {
        let portal = make_portal(&42i64, Type::INT8);
        assert_eq!(get_result(&portal, None), ScalarValue::Int64(Some(42)));
    }

    #[test]
    fn test_int8_coerce_to_int16() {
        let portal = make_portal(&100i64, Type::INT8);
        assert_eq!(
            get_result(&portal, Some(&DataType::Int16)),
            ScalarValue::Int16(Some(100))
        );
    }

    #[test]
    fn test_int8_coerce_to_uint32() {
        let portal = make_portal(&100i64, Type::INT8);
        assert_eq!(
            get_result(&portal, Some(&DataType::UInt32)),
            ScalarValue::UInt32(Some(100))
        );
    }

    #[test]
    fn test_int8_coerce_out_of_range() {
        let portal = make_portal(&100000i64, Type::INT8);
        assert!(deserialize_parameters(&portal, &[Some(&DataType::Int8)]).is_err());
    }

    // -- FLOAT4 coercion --

    #[test]
    fn test_float4_direct() {
        let portal = make_portal(&2.5f32, Type::FLOAT4);
        assert_eq!(
            get_result(&portal, None),
            ScalarValue::Float32(Some(2.5f32))
        );
    }

    #[test]
    fn test_float4_coerce_to_float64() {
        let portal = make_portal(&2.5f32, Type::FLOAT4);
        assert_eq!(
            get_result(&portal, Some(&DataType::Float64)),
            ScalarValue::Float64(Some(2.5f32 as f64))
        );
    }

    #[test]
    fn test_float4_coerce_to_int32() {
        let portal = make_portal(&42.0f32, Type::FLOAT4);
        assert_eq!(
            get_result(&portal, Some(&DataType::Int32)),
            ScalarValue::Int32(Some(42))
        );
    }

    // -- FLOAT8 coercion --

    #[test]
    fn test_float8_direct() {
        let portal = make_portal(&2.5f64, Type::FLOAT8);
        assert_eq!(get_result(&portal, None), ScalarValue::Float64(Some(2.5)));
    }

    #[test]
    fn test_float8_coerce_to_float32() {
        let portal = make_portal(&2.5f64, Type::FLOAT8);
        assert_eq!(
            get_result(&portal, Some(&DataType::Float32)),
            ScalarValue::Float32(Some(2.5f64 as f32))
        );
    }

    #[test]
    fn test_float_and_int_coerce_to_float16() {
        let portal = make_portal(&1.5f64, Type::FLOAT8);
        assert_eq!(
            get_result(&portal, Some(&DataType::Float16)),
            ScalarValue::Float16(Some(half::f16::from_f32(1.5)))
        );
        let portal = make_portal(&2i32, Type::INT4);
        assert_eq!(
            get_result(&portal, Some(&DataType::Float16)),
            ScalarValue::Float16(Some(half::f16::from_f32(2.0)))
        );
    }

    #[test]
    fn test_float8_coerce_to_int64() {
        let portal = make_portal(&42.0f64, Type::FLOAT8);
        assert_eq!(
            get_result(&portal, Some(&DataType::Int64)),
            ScalarValue::Int64(Some(42))
        );
    }

    #[test]
    fn test_float8_coerce_fractional_to_int_error() {
        let portal = make_portal(&2.5f64, Type::FLOAT8);
        assert!(deserialize_parameters(&portal, &[Some(&DataType::Int64)]).is_err());
    }

    // -- NUMERIC coercion --

    #[test]
    fn test_numeric_direct() {
        let portal = make_portal(&Decimal::new(123, 1), Type::NUMERIC);
        assert_eq!(
            get_result(&portal, None),
            ScalarValue::Decimal128(Some(123), 38, 1)
        );
    }

    #[test]
    fn test_numeric_null_default() {
        let portal = make_null_portal(Type::NUMERIC);
        assert_eq!(
            get_result(&portal, None),
            ScalarValue::Decimal128(None, 38, 0)
        );
    }

    #[test]
    fn test_numeric_coerce_out_of_precision() {
        let portal = make_portal(&Decimal::new(12_345, 0), Type::NUMERIC);
        assert!(deserialize_parameters(&portal, &[Some(&DataType::Decimal128(3, 0))]).is_err());
    }

    #[test]
    fn test_numeric_coerce_to_decimal128_with_rescale() {
        // Decimal::new(123, 1) = 12.3, rescale to scale 3 => 12.300 => mantissa 12300
        let portal = make_portal(&Decimal::new(123, 1), Type::NUMERIC);
        assert_eq!(
            get_result(&portal, Some(&DataType::Decimal128(10, 3))),
            ScalarValue::Decimal128(Some(12300), 10, 3)
        );
    }

    #[test]
    fn test_numeric_coerce_to_decimal_flavors() {
        let portal = make_portal(&Decimal::new(-12_345, 2), Type::NUMERIC);
        assert_eq!(
            get_result(&portal, Some(&DataType::Decimal32(9, 3))),
            ScalarValue::Decimal32(Some(-123_450), 9, 3)
        );
        assert_eq!(
            get_result(&portal, Some(&DataType::Decimal64(18, 1))),
            ScalarValue::Decimal64(Some(-1_235), 18, 1)
        );
        assert_eq!(
            get_result(&portal, Some(&DataType::Decimal256(76, 2))),
            ScalarValue::Decimal256(Some(i256::from_i128(-12_345)), 76, 2)
        );
        let inferred = DataType::Decimal32(4, 2);
        assert!(deserialize_parameters(&portal, &[Some(&inferred)]).is_err());
    }

    #[test]
    fn test_numeric_coerce_to_uint64() {
        let portal = make_portal(&Decimal::from(42u64), Type::NUMERIC);
        assert_eq!(
            get_result(&portal, Some(&DataType::UInt64)),
            ScalarValue::UInt64(Some(42))
        );
    }

    #[test]
    fn test_numeric_coerce_to_float64() {
        let portal = make_portal(&Decimal::new(25, 1), Type::NUMERIC);
        assert_eq!(
            get_result(&portal, Some(&DataType::Float64)),
            ScalarValue::Float64(Some(2.5))
        );
    }

    #[test]
    fn test_numeric_coerce_to_int32() {
        let portal = make_portal(&Decimal::from(42i32), Type::NUMERIC);
        assert_eq!(
            get_result(&portal, Some(&DataType::Int32)),
            ScalarValue::Int32(Some(42))
        );
    }

    #[test]
    fn test_numeric_null() {
        let portal = make_null_portal(Type::NUMERIC);
        assert_eq!(
            get_result(&portal, Some(&DataType::Decimal128(10, 2))),
            ScalarValue::Decimal128(None, 10, 2)
        );
    }

    // -- TIMESTAMP coercion --

    #[test]
    fn test_timestamp_direct() {
        let ts = chrono::DateTime::from_timestamp(1700000000, 0)
            .unwrap()
            .naive_utc();
        let portal = make_portal(&ts, Type::TIMESTAMP);
        assert_eq!(
            get_result(&portal, None),
            ScalarValue::TimestampMicrosecond(Some(ts.and_utc().timestamp_micros()), None)
        );
    }

    #[test]
    fn test_timestamp_coerce_to_seconds() {
        let ts = chrono::DateTime::from_timestamp(1700000000, 0)
            .unwrap()
            .naive_utc();
        let portal = make_portal(&ts, Type::TIMESTAMP);
        assert_eq!(
            get_result(&portal, Some(&DataType::Timestamp(TimeUnit::Second, None))),
            ScalarValue::TimestampSecond(Some(1700000000), None)
        );
    }

    #[test]
    fn test_timestamp_coerce_to_milliseconds() {
        let ts = chrono::DateTime::from_timestamp(1700000000, 0)
            .unwrap()
            .naive_utc();
        let portal = make_portal(&ts, Type::TIMESTAMP);
        assert_eq!(
            get_result(
                &portal,
                Some(&DataType::Timestamp(TimeUnit::Millisecond, None))
            ),
            ScalarValue::TimestampMillisecond(Some(1700000000000), None)
        );
    }

    #[test]
    fn test_timestamp_coerce_to_nanoseconds() {
        let ts = chrono::DateTime::from_timestamp(1700000000, 0)
            .unwrap()
            .naive_utc();
        let portal = make_portal(&ts, Type::TIMESTAMP);
        assert_eq!(
            get_result(
                &portal,
                Some(&DataType::Timestamp(TimeUnit::Nanosecond, None))
            ),
            ScalarValue::TimestampNanosecond(
                Some(ts.and_utc().timestamp_nanos_opt().unwrap()),
                None
            )
        );
    }

    // -- TIMESTAMPTZ coercion --

    #[test]
    fn test_timestamptz_direct() {
        let ts = FixedOffset::east_opt(3600).unwrap().from_utc_datetime(
            &chrono::DateTime::from_timestamp(1700000000, 0)
                .unwrap()
                .naive_utc(),
        );
        let portal = make_portal(&ts, Type::TIMESTAMPTZ);
        let value = get_result(&portal, None);
        // `ScalarValue` equality ignores the timezone.
        assert_eq!(
            value.data_type(),
            DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into()))
        );
        assert_eq!(
            value,
            ScalarValue::TimestampMicrosecond(Some(ts.timestamp_micros()), None)
        );
    }

    #[test]
    fn test_timestamptz_coerce_to_seconds() {
        let ts = FixedOffset::east_opt(3600).unwrap().from_utc_datetime(
            &chrono::DateTime::from_timestamp(1700000000, 0)
                .unwrap()
                .naive_utc(),
        );
        let portal = make_portal(&ts, Type::TIMESTAMPTZ);
        assert_eq!(
            get_result(&portal, Some(&DataType::Timestamp(TimeUnit::Second, None))),
            ScalarValue::TimestampSecond(Some(1700000000), None)
        );
    }

    #[test]
    fn test_timestamptz_coerce_to_nanoseconds() {
        let ts = FixedOffset::east_opt(3600).unwrap().from_utc_datetime(
            &chrono::DateTime::from_timestamp(1700000000, 0)
                .unwrap()
                .naive_utc(),
        );
        let portal = make_portal(&ts, Type::TIMESTAMPTZ);
        assert_eq!(
            get_result(
                &portal,
                Some(&DataType::Timestamp(TimeUnit::Nanosecond, None))
            ),
            ScalarValue::TimestampNanosecond(Some(ts.timestamp_nanos_opt().unwrap()), None)
        );
    }

    // -- DATE --

    #[test]
    fn test_date() {
        let date = NaiveDate::from_ymd_opt(2024, 1, 15).unwrap();
        let portal = make_portal(&date, Type::DATE);
        assert_eq!(
            get_result(&portal, None),
            ScalarValue::Date32(Some(
                datafusion::arrow::datatypes::Date32Type::from_naive_date(date)
            ))
        );
    }

    // -- TIME with all unit coercions --

    #[test]
    fn test_deserialise_time_params() {
        let portal = make_portal(
            &NaiveTime::from_num_seconds_from_midnight_opt(1, 0).unwrap(),
            Type::TIME,
        );

        for (arrow_type, expected) in [
            (
                DataType::Time32(TimeUnit::Second),
                ScalarValue::Time32Second(Some(1)),
            ),
            (
                DataType::Time32(TimeUnit::Millisecond),
                ScalarValue::Time32Millisecond(Some(1000)),
            ),
            (
                DataType::Time64(TimeUnit::Microsecond),
                ScalarValue::Time64Microsecond(Some(1000000)),
            ),
            (
                DataType::Time64(TimeUnit::Nanosecond),
                ScalarValue::Time64Nanosecond(Some(1000000000)),
            ),
        ] {
            assert_eq!(get_result(&portal, Some(&arrow_type)), expected);
        }
    }

    #[test]
    fn test_time_default_nanosecond() {
        let time = NaiveTime::from_num_seconds_from_midnight_opt(1, 0).unwrap();
        let portal = make_portal(&time, Type::TIME);
        // No inferred type: should default to Time64Nanosecond
        assert_eq!(
            get_result(&portal, None),
            ScalarValue::Time64Nanosecond(Some(1_000_000_000))
        );
    }

    // -- INTERVAL coercion --

    #[test]
    fn test_interval_direct() {
        let interval = Interval::new(1, 2, 3_000_000);
        let portal = make_portal(&interval, Type::INTERVAL);
        assert_eq!(
            get_result(&portal, None),
            ScalarValue::new_interval_mdn(1, 2, 3_000_000_000i64)
        );
    }

    #[test]
    fn test_interval_coerce_to_month_day_nano() {
        let interval = Interval::new(1, 2, 3_000_000);
        let portal = make_portal(&interval, Type::INTERVAL);
        assert_eq!(
            get_result(
                &portal,
                Some(&DataType::Interval(IntervalUnit::MonthDayNano))
            ),
            ScalarValue::new_interval_mdn(1, 2, 3_000_000_000i64)
        );
    }

    #[test]
    fn test_interval_coerce_to_year_month() {
        let interval = Interval::new(3, 0, 0);
        let portal = make_portal(&interval, Type::INTERVAL);
        assert_eq!(
            get_result(&portal, Some(&DataType::Interval(IntervalUnit::YearMonth))),
            ScalarValue::IntervalYearMonth(Some(3))
        );
    }

    #[test]
    fn test_interval_coerce_to_year_month_with_days_error() {
        let interval = Interval::new(3, 1, 0);
        let portal = make_portal(&interval, Type::INTERVAL);
        assert!(
            deserialize_parameters(
                &portal,
                &[Some(&DataType::Interval(IntervalUnit::YearMonth))]
            )
            .is_err()
        );
    }

    #[test]
    fn test_interval_coerce_to_day_time() {
        let interval = Interval::new(0, 5, 3_000_000);
        let portal = make_portal(&interval, Type::INTERVAL);
        assert_eq!(
            get_result(&portal, Some(&DataType::Interval(IntervalUnit::DayTime))),
            ScalarValue::new_interval_dt(5, 3000)
        );
    }

    #[test]
    fn test_interval_coerce_to_day_time_with_months_error() {
        let interval = Interval::new(1, 5, 3_000_000);
        let portal = make_portal(&interval, Type::INTERVAL);
        assert!(
            deserialize_parameters(&portal, &[Some(&DataType::Interval(IntervalUnit::DayTime))])
                .is_err()
        );
    }

    #[test]
    fn test_interval_coerce_to_day_time_sub_millis_error() {
        let interval = Interval::new(0, 5, 500);
        let portal = make_portal(&interval, Type::INTERVAL);
        assert!(
            deserialize_parameters(&portal, &[Some(&DataType::Interval(IntervalUnit::DayTime))])
                .is_err()
        );
    }

    #[test]
    fn test_interval_null() {
        let portal = make_null_portal(Type::INTERVAL);
        assert_eq!(
            get_result(&portal, None),
            ScalarValue::IntervalMonthDayNano(None)
        );
    }

    // -- Extension types (JSON, UUID) --

    fn get_extension_result<E: ExtensionType>(
        portal: &Portal<&'static str>,
        inferred: Option<&DataType>,
    ) -> ScalarAndMetadata {
        let ParamValues::List(list) = deserialize_parameters(portal, &[inferred]).unwrap() else {
            panic!("expected list");
        };
        let [param] = list.try_into().unwrap();
        let field = param.metadata.as_ref().unwrap().add_to_field(Field::new(
            "p",
            param.value.data_type(),
            true,
        ));
        assert!(field.try_extension_type::<E>().is_ok());
        param
    }

    #[test]
    fn test_json_binary() {
        let portal = make_raw_portal(
            Some(Bytes::from_static(br#"{"a":1}"#)),
            FORMAT_CODE_BINARY,
            Type::JSON,
        );
        assert_eq!(
            get_extension_result::<Json>(&portal, None).value,
            ScalarValue::Utf8(Some(r#"{"a":1}"#.to_string()))
        );
    }

    #[test]
    fn test_jsonb_binary() {
        let portal = make_raw_portal(
            Some(Bytes::from_static(b"\x01[1, 2]")),
            FORMAT_CODE_BINARY,
            Type::JSONB,
        );
        assert_eq!(
            get_extension_result::<Json>(&portal, Some(&DataType::LargeUtf8)).value,
            ScalarValue::LargeUtf8(Some("[1, 2]".to_string()))
        );
    }

    #[test]
    fn test_jsonb_binary_bad_version() {
        let portal = make_raw_portal(
            Some(Bytes::from_static(b"\x02[1, 2]")),
            FORMAT_CODE_BINARY,
            Type::JSONB,
        );
        assert!(deserialize_parameters(&portal, &[None]).is_err());
    }

    #[test]
    fn test_jsonb_text() {
        let portal = make_raw_portal(
            Some(Bytes::from_static(b"null")),
            FORMAT_CODE_TEXT,
            Type::JSONB,
        );
        assert_eq!(
            get_extension_result::<Json>(&portal, Some(&DataType::Utf8View)).value,
            ScalarValue::Utf8View(Some("null".to_string()))
        );
    }

    #[test]
    fn test_json_null() {
        let portal = make_null_portal(Type::JSON);
        assert_eq!(
            get_extension_result::<Json>(&portal, None).value,
            ScalarValue::Utf8(None)
        );
    }

    // -- UUID --

    const UUID: uuid::Uuid = uuid::uuid!("67e55044-10b1-426f-9247-bb680e5fe0c8");

    #[test]
    fn test_uuid_binary() {
        let portal = make_portal(&UUID, Type::UUID);
        assert_eq!(
            get_extension_result::<Uuid>(&portal, None).value,
            ScalarValue::FixedSizeBinary(16, Some(UUID.as_bytes().to_vec()))
        );
    }

    #[test]
    fn test_uuid_text_inferred_utf8() {
        let portal = make_raw_portal(
            Some(Bytes::from_static(b"67E55044-10B1-426F-9247-BB680E5FE0C8")),
            FORMAT_CODE_TEXT,
            Type::UUID,
        );
        assert_eq!(
            get_result(&portal, Some(&DataType::Utf8)),
            ScalarValue::Utf8(Some(UUID.to_string()))
        );
    }

    // -- Array types --

    fn list(values: &[ScalarValue], element_type: &DataType) -> ScalarValue {
        ScalarValue::List(ScalarValue::new_list_nullable(values, element_type))
    }

    fn get_list_result(portal: &Portal<&'static str>, element_type: &DataType) -> ScalarValue {
        get_result(
            portal,
            Some(&DataType::new_list(element_type.clone(), true)),
        )
    }

    /// The element extension type name and the elements of a one-row list.
    fn list_elements(value: &ScalarValue) -> (Option<&str>, Vec<ScalarValue>) {
        let ScalarValue::List(list) = value else {
            panic!("expected list, got {value:?}");
        };
        let DataType::List(field) = list.data_type() else {
            unreachable!()
        };
        let values = list.value(0);
        let elements = (0..values.len())
            .map(|i| ScalarValue::try_from_array(&values, i).unwrap())
            .collect();
        (field.extension_type_name(), elements)
    }

    #[test]
    fn test_char_array() {
        let portal = make_portal(&vec![Some(1i8), None], Type::CHAR_ARRAY);
        assert_eq!(
            get_result(&portal, None),
            list(
                &[ScalarValue::Int8(Some(1)), ScalarValue::Int8(None)],
                &DataType::Int8
            )
        );
    }

    #[test]
    fn test_oid_array() {
        let portal = make_portal(&vec![Some(26u32), None], Type::OID_ARRAY);
        assert_eq!(
            get_result(&portal, None),
            list(
                &[ScalarValue::Int32(Some(26)), ScalarValue::Int32(None)],
                &DataType::Int32
            )
        );
    }

    #[test]
    fn test_oid_array_coerce_to_int64() {
        let portal = make_raw_portal(
            Some(Bytes::from_static(b"{26,NULL}")),
            FORMAT_CODE_TEXT,
            Type::OID_ARRAY,
        );
        assert_eq!(
            get_list_result(&portal, &DataType::Int64),
            list(
                &[ScalarValue::Int64(Some(26)), ScalarValue::Int64(None)],
                &DataType::Int64
            )
        );
    }

    #[test]
    fn test_bytea_array() {
        let portal = make_portal(&vec![Some(vec![1u8, 2]), None], Type::BYTEA_ARRAY);
        assert_eq!(
            get_result(&portal, None),
            list(
                &[
                    ScalarValue::Binary(Some(vec![1, 2])),
                    ScalarValue::Binary(None)
                ],
                &DataType::Binary
            )
        );
    }

    #[test]
    fn test_bytea_array_text() {
        let portal = make_raw_portal(
            Some(Bytes::from_static(br#"{"\\x0102",NULL}"#)),
            FORMAT_CODE_TEXT,
            Type::BYTEA_ARRAY,
        );
        assert_eq!(
            get_result(&portal, None),
            list(
                &[
                    ScalarValue::Binary(Some(vec![1, 2])),
                    ScalarValue::Binary(None)
                ],
                &DataType::Binary
            )
        );
    }

    #[test]
    fn test_timestamp_array_default_microsecond() {
        let ts = NaiveDate::from_ymd_opt(2024, 1, 2)
            .unwrap()
            .and_hms_opt(3, 4, 5)
            .unwrap();
        let portal = make_portal(&vec![Some(ts), None], Type::TIMESTAMP_ARRAY);
        assert_eq!(
            get_result(&portal, None),
            list(
                &[
                    ScalarValue::TimestampMicrosecond(Some(ts.and_utc().timestamp_micros()), None),
                    ScalarValue::TimestampMicrosecond(None, None)
                ],
                &DataType::Timestamp(TimeUnit::Microsecond, None)
            )
        );
    }

    #[test]
    fn test_timestamp_array_text_coerce_to_seconds() {
        let portal = make_raw_portal(
            Some(Bytes::from_static(br#"{"2024-01-02 03:04:05",NULL}"#)),
            FORMAT_CODE_TEXT,
            Type::TIMESTAMP_ARRAY,
        );
        let element_type = DataType::Timestamp(TimeUnit::Second, None);
        assert_eq!(
            get_list_result(&portal, &element_type),
            list(
                &[
                    ScalarValue::TimestampSecond(Some(1_704_164_645), None),
                    ScalarValue::TimestampSecond(None, None)
                ],
                &element_type
            )
        );
    }

    #[test]
    fn test_timestamp_array_empty_coerce_to_nanoseconds() {
        let portal = make_portal(
            &Vec::<Option<chrono::NaiveDateTime>>::new(),
            Type::TIMESTAMP_ARRAY,
        );
        let element_type = DataType::Timestamp(TimeUnit::Nanosecond, None);
        assert_eq!(
            get_list_result(&portal, &element_type),
            list(&[], &element_type)
        );
    }

    #[test]
    fn test_timestamptz_array_default_utc() {
        let ts = FixedOffset::east_opt(3600)
            .unwrap()
            .with_ymd_and_hms(2024, 1, 2, 3, 4, 5)
            .unwrap();
        let portal = make_portal(&vec![Some(ts)], Type::TIMESTAMPTZ_ARRAY);
        assert_eq!(
            get_result(&portal, None),
            list(
                &[ScalarValue::TimestampMicrosecond(
                    Some(ts.timestamp_micros()),
                    Some("+00:00".into())
                )],
                &DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into()))
            )
        );
    }

    #[test]
    fn test_bool_array() {
        let portal = make_portal(&vec![Some(true), None], Type::BOOL_ARRAY);
        assert_eq!(
            get_result(&portal, None),
            list(
                &[ScalarValue::Boolean(Some(true)), ScalarValue::Boolean(None)],
                &DataType::Boolean
            )
        );
    }

    #[test]
    fn test_int4_array_default() {
        let portal = make_portal(&vec![Some(1i32), None], Type::INT4_ARRAY);
        assert_eq!(
            get_result(&portal, None),
            list(
                &[ScalarValue::Int32(Some(1)), ScalarValue::Int32(None)],
                &DataType::Int32
            )
        );
    }

    #[test]
    fn test_int2_array_coerce_to_int64() {
        let portal = make_portal(&vec![Some(1i16), None], Type::INT2_ARRAY);
        assert_eq!(
            get_list_result(&portal, &DataType::Int64),
            list(
                &[ScalarValue::Int64(Some(1)), ScalarValue::Int64(None)],
                &DataType::Int64
            )
        );
    }

    #[test]
    fn test_int8_array_coerce_out_of_range() {
        let portal = make_portal(&vec![Some(i64::MAX)], Type::INT8_ARRAY);
        let inferred = DataType::new_list(DataType::Int32, true);
        assert!(deserialize_parameters(&portal, &[Some(&inferred)]).is_err());
    }

    #[test]
    fn test_float4_array_coerce_to_float64() {
        let portal = make_portal(&vec![Some(1.5f32), None], Type::FLOAT4_ARRAY);
        assert_eq!(
            get_list_result(&portal, &DataType::Float64),
            list(
                &[ScalarValue::Float64(Some(1.5)), ScalarValue::Float64(None)],
                &DataType::Float64
            )
        );
    }

    #[test]
    fn test_float8_array_default() {
        let portal = make_portal(&vec![Some(1.5f64)], Type::FLOAT8_ARRAY);
        assert_eq!(
            get_result(&portal, None),
            list(&[ScalarValue::Float64(Some(1.5))], &DataType::Float64)
        );
    }

    #[test]
    fn test_text_array_coerce_to_utf8_view() {
        let portal = make_raw_portal(
            Some(Bytes::from_static(b"{a,NULL}")),
            FORMAT_CODE_TEXT,
            Type::TEXT_ARRAY,
        );
        assert_eq!(
            get_list_result(&portal, &DataType::Utf8View),
            list(
                &[
                    ScalarValue::Utf8View(Some("a".to_string())),
                    ScalarValue::Utf8View(None)
                ],
                &DataType::Utf8View
            )
        );
    }

    #[test]
    fn test_interval_array_coerce_to_year_month() {
        let portal = make_portal(
            &vec![Some(Interval::new(14, 0, 0)), None],
            Type::INTERVAL_ARRAY,
        );
        let element_type = DataType::Interval(IntervalUnit::YearMonth);
        assert_eq!(
            get_list_result(&portal, &element_type),
            list(
                &[
                    ScalarValue::IntervalYearMonth(Some(14)),
                    ScalarValue::IntervalYearMonth(None)
                ],
                &element_type
            )
        );
    }

    #[test]
    fn test_numeric_array_default_uses_largest_scale() {
        let portal = make_portal(
            &vec![
                Some(Decimal::from_i128_with_scale(
                    70_000_000_000_000_000_000_000_000_000,
                    0,
                )),
                Some(Decimal::new(15, 1)),
                None,
            ],
            Type::NUMERIC_ARRAY,
        );
        assert_eq!(
            get_result(&portal, None),
            list(
                &[
                    ScalarValue::Decimal128(Some(700_000_000_000_000_000_000_000_000_000), 38, 1),
                    ScalarValue::Decimal128(Some(15), 38, 1),
                    ScalarValue::Decimal128(None, 38, 1)
                ],
                &DataType::Decimal128(38, 1)
            )
        );
    }

    #[test]
    fn test_numeric_array_coerce_to_int64() {
        let portal = make_portal(&vec![Some(Decimal::new(42, 0))], Type::NUMERIC_ARRAY);
        assert_eq!(
            get_list_result(&portal, &DataType::Int64),
            list(&[ScalarValue::Int64(Some(42))], &DataType::Int64)
        );
    }

    #[test]
    fn test_numeric_coerce_to_lower_and_negative_scale() {
        let portal = make_portal(&Decimal::new(-12_345, 2), Type::NUMERIC);
        assert_eq!(
            get_result(&portal, Some(&DataType::Decimal128(10, 1))),
            ScalarValue::Decimal128(Some(-1_235), 10, 1)
        );
        assert_eq!(
            get_result(&portal, Some(&DataType::Decimal128(10, -1))),
            ScalarValue::Decimal128(Some(-12), 10, -1)
        );
    }

    #[test]
    fn test_timestamptz_array_coerce_with_timezone() {
        let ts = FixedOffset::east_opt(3600)
            .unwrap()
            .with_ymd_and_hms(2024, 1, 2, 3, 4, 5)
            .unwrap();
        let portal = make_portal(&vec![Some(ts), None], Type::TIMESTAMPTZ_ARRAY);
        let element_type = DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into()));
        assert_eq!(
            get_list_result(&portal, &element_type),
            list(
                &[
                    ScalarValue::TimestampMillisecond(
                        Some(ts.timestamp_millis()),
                        Some("UTC".into())
                    ),
                    ScalarValue::TimestampMillisecond(None, Some("UTC".into()))
                ],
                &element_type
            )
        );
    }

    #[test]
    fn test_date_array_text() {
        let portal = make_raw_portal(
            Some(Bytes::from_static(b"{2024-01-02,NULL}")),
            FORMAT_CODE_TEXT,
            Type::DATE_ARRAY,
        );
        assert_eq!(
            get_result(&portal, None),
            list(
                &[ScalarValue::Date32(Some(19_724)), ScalarValue::Date32(None)],
                &DataType::Date32
            )
        );
    }

    #[test]
    fn test_date_array_null() {
        let portal = make_null_portal(Type::DATE_ARRAY);
        assert_eq!(
            get_result(&portal, None),
            ScalarValue::new_null_list(DataType::Date32, true, 1)
        );
    }

    #[test]
    fn test_time_array_coerce_to_microseconds() {
        let time = NaiveTime::from_hms_micro_opt(1, 2, 3, 4).unwrap();
        let portal = make_portal(&vec![Some(time), None], Type::TIME_ARRAY);
        let element_type = DataType::Time64(TimeUnit::Microsecond);
        assert_eq!(
            get_list_result(&portal, &element_type),
            list(
                &[
                    ScalarValue::Time64Microsecond(Some(3_723_000_004)),
                    ScalarValue::Time64Microsecond(None)
                ],
                &element_type
            )
        );
    }

    #[test]
    fn test_uuid_array() {
        let portal = make_portal(&vec![Some(UUID), None], Type::UUID_ARRAY);
        let value = get_result(&portal, None);
        assert_eq!(
            list_elements(&value),
            (
                Some(Uuid::NAME),
                vec![
                    ScalarValue::FixedSizeBinary(16, Some(UUID.as_bytes().to_vec())),
                    ScalarValue::FixedSizeBinary(16, None)
                ]
            )
        );
    }

    #[test]
    fn test_uuid_array_text_inferred_utf8() {
        let portal = make_raw_portal(
            Some(Bytes::from_static(
                b"{67E55044-10B1-426F-9247-BB680E5FE0C8,NULL}",
            )),
            FORMAT_CODE_TEXT,
            Type::UUID_ARRAY,
        );
        assert_eq!(
            get_list_result(&portal, &DataType::Utf8),
            list(
                &[
                    ScalarValue::Utf8(Some(UUID.to_string())),
                    ScalarValue::Utf8(None)
                ],
                &DataType::Utf8
            )
        );
    }

    #[test]
    fn test_json_array_text() {
        let portal = make_raw_portal(
            Some(Bytes::from_static(br#"{"{\"a\":1}",NULL}"#)),
            FORMAT_CODE_TEXT,
            Type::JSON_ARRAY,
        );
        let value = get_result(&portal, None);
        assert_eq!(
            list_elements(&value),
            (
                Some(Json::NAME),
                vec![
                    ScalarValue::Utf8(Some(r#"{"a":1}"#.to_string())),
                    ScalarValue::Utf8(None)
                ]
            )
        );
    }

    #[test]
    fn test_jsonb_array_binary() {
        // One-dimensional binary array: ndim, has-null flag, element OID,
        // dimension size and lower bound, then each element's length and bytes.
        let mut raw = Vec::new();
        raw.extend_from_slice(&1i32.to_be_bytes());
        raw.extend_from_slice(&1i32.to_be_bytes());
        raw.extend_from_slice(&Type::JSONB.oid().to_be_bytes());
        raw.extend_from_slice(&2i32.to_be_bytes());
        raw.extend_from_slice(&1i32.to_be_bytes());
        raw.extend_from_slice(&7i32.to_be_bytes());
        raw.extend_from_slice(b"\x01[1, 2]");
        raw.extend_from_slice(&(-1i32).to_be_bytes());
        let portal = make_raw_portal(Some(raw.into()), FORMAT_CODE_BINARY, Type::JSONB_ARRAY);
        let value = get_list_result(&portal, &DataType::LargeUtf8);
        assert_eq!(
            list_elements(&value),
            (
                Some(Json::NAME),
                vec![
                    ScalarValue::LargeUtf8(Some("[1, 2]".to_string())),
                    ScalarValue::LargeUtf8(None)
                ]
            )
        );
    }

    // -- Advanced types (MONEY, INET, MACADDR) --
    // pgwire's FromSql<String> doesn't accept MONEY/INET/MACADDR. Testing them
    // requires a postgres round-trip, so we skip unit tests for these.

    // -- Null parameters --

    #[test]
    fn test_null_int4() {
        let portal = make_null_portal(Type::INT4);
        assert_eq!(
            get_result(&portal, Some(&DataType::Int32)),
            ScalarValue::Int32(None)
        );
    }

    #[test]
    fn test_null_timestamp() {
        let portal = make_null_portal(Type::TIMESTAMP);
        assert_eq!(
            get_result(
                &portal,
                Some(&DataType::Timestamp(TimeUnit::Millisecond, None))
            ),
            ScalarValue::TimestampMillisecond(None, None)
        );
    }

    // -- Fallback: unknown type as string --

    #[test]
    fn test_unknown_type_null_keeps_parameter_positions() {
        let bind = Bind::new(
            None,
            None,
            vec![FORMAT_CODE_BINARY],
            vec![None, Some(encode_param(&7i32, &Type::INT4))],
            vec![],
        );
        let stmt = StoredStatement::new("id".into(), "s", vec![Some(Type::NAME), Some(Type::INT4)]);
        let portal = Portal::try_new(&bind, Arc::new(stmt)).unwrap();
        let ParamValues::List(list) = deserialize_parameters(&portal, &[None, None]).unwrap()
        else {
            panic!("expected list");
        };
        let values: Vec<_> = list.into_iter().map(|p| p.value).collect();
        assert_eq!(
            values,
            [ScalarValue::Utf8(None), ScalarValue::Int32(Some(7))]
        );
    }

    #[test]
    fn test_unknown_type_string() {
        let portal = make_portal(&"hello".to_string(), Type::NAME);
        assert_eq!(
            get_result(&portal, None),
            ScalarValue::Utf8(Some("hello".to_string()))
        );
    }

    #[cfg(feature = "pgvector")]
    mod vector {
        use datafusion::arrow::array::{FixedSizeListArray, Float16Array};
        use datafusion::arrow::datatypes::Field;
        use half::f16;
        use pgwire::messages::data::FORMAT_CODE_TEXT;

        use super::*;
        use crate::datatypes::PgVectorKind;

        fn halfvec_portal(data: &'static [u8], format: i16) -> Portal<&'static str> {
            make_raw_portal(
                Some(Bytes::from_static(data)),
                format,
                PgVectorKind::HalfVec.pg_type(),
            )
        }

        /// `[1, 0.1, -2]` at half precision.
        fn halfvec_elements() -> Float16Array {
            Float16Array::from_iter_values([1.0, 0.1, -2.0].map(f16::from_f32))
        }

        #[test]
        fn test_halfvec_binary_fixed_size() {
            let portal = halfvec_portal(
                &[0, 3, 0, 0, 0x3c, 0x00, 0x2e, 0x66, 0xc0, 0x00],
                FORMAT_CODE_BINARY,
            );
            let element = Arc::new(Field::new_list_field(DataType::Float16, true));
            let expected =
                FixedSizeListArray::try_new(element.clone(), 3, Arc::new(halfvec_elements()), None)
                    .unwrap();
            assert_eq!(
                get_result(&portal, Some(&DataType::FixedSizeList(element, 3))),
                ScalarValue::FixedSizeList(Arc::new(expected))
            );
        }

        #[test]
        fn test_halfvec_text_rounds_to_half_precision() {
            let portal = halfvec_portal(b"[1,0.1,-2]", FORMAT_CODE_TEXT);
            let expected: Vec<ScalarValue> = halfvec_elements()
                .values()
                .iter()
                .map(|v| ScalarValue::Float16(Some(*v)))
                .collect();
            assert_eq!(
                get_result(&portal, None),
                ScalarValue::List(ScalarValue::new_list_nullable(
                    &expected,
                    &DataType::Float16
                ))
            );
        }

        #[test]
        fn test_halfvec_text_out_of_range() {
            let portal = halfvec_portal(b"[70000]", FORMAT_CODE_TEXT);
            assert!(deserialize_parameters(&portal, &[None]).is_err());
        }
    }
}
