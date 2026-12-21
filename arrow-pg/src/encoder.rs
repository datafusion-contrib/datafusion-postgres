use std::str::FromStr;
use std::sync::Arc;

use bytes::{BufMut, BytesMut};
#[cfg(feature = "pgvector")]
use half::f16;

#[cfg(not(feature = "datafusion"))]
use arrow::{array::*, compute::cast, datatypes::*, temporal_conversions::*};
#[cfg(feature = "datafusion")]
use datafusion::arrow::{array::*, compute::cast, datatypes::*, temporal_conversions::*};
use pg_interval::Interval as PgInterval;
use pgwire::api::Type;
use pgwire::api::results::{CopyEncoder, DataRowEncoder, FieldInfo};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::copy::CopyData;
use pgwire::messages::data::DataRow;
use pgwire::types::ToSqlText;
use postgres_types::{Kind, ToSql};
use rust_decimal::Decimal;
use timezone::Tz;

#[cfg(feature = "pgvector")]
use crate::datatypes::PgVectorKind;
use crate::datatypes::logical_type;
use crate::error::ToSqlError;
#[cfg(feature = "postgis")]
use crate::geo_encoder::encode_geo;
use crate::struct_encoder::{encode_struct, encode_structs};

pub trait Encoder {
    type Item;

    fn encode_field<T>(&mut self, value: &T, pg_field: &FieldInfo) -> PgWireResult<()>
    where
        T: ToSql + ToSqlText + Sized;

    fn take_row(&mut self) -> Self::Item;
}

impl Encoder for DataRowEncoder {
    type Item = DataRow;

    fn encode_field<T>(&mut self, value: &T, pg_field: &FieldInfo) -> PgWireResult<()>
    where
        T: ToSql + ToSqlText + Sized,
    {
        self.encode_field_with_type_and_format(
            value,
            pg_field.datatype(),
            pg_field.format(),
            pg_field.format_options(),
        )
    }

    fn take_row(&mut self) -> Self::Item {
        self.take_row()
    }
}

impl Encoder for CopyEncoder {
    type Item = CopyData;

    fn encode_field<T>(&mut self, value: &T, _pg_field: &FieldInfo) -> PgWireResult<()>
    where
        T: ToSql + ToSqlText + Sized,
    {
        self.encode_field(value)
    }

    fn take_row(&mut self) -> Self::Item {
        self.take_copy()
    }
}

/// A Postgres internal `"char"` value, stored as a single-character string:
/// the raw byte of the character in binary format (decoded by clients as an
/// `i8`), and the character itself in text format.
#[derive(Debug)]
struct PgChar<'a>(&'a str);

impl ToSql for PgChar<'_> {
    fn to_sql(&self, ty: &Type, out: &mut BytesMut) -> Result<postgres_types::IsNull, ToSqlError> {
        let byte = *self.0.as_bytes().first().ok_or("pg.char value is empty")?;
        (byte as i8).to_sql(ty, out)
    }

    fn accepts(ty: &Type) -> bool {
        <i8 as ToSql>::accepts(ty)
    }

    postgres_types::to_sql_checked!();
}

impl ToSqlText for PgChar<'_> {
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        format_options: &pgwire::types::format::FormatOptions,
    ) -> Result<postgres_types::IsNull, ToSqlError> {
        self.0.to_sql_text(ty, out, format_options)
    }
}

/// A Postgres `json` or `jsonb` value stored as a UTF-8 string: in binary
/// format, `jsonb` is prefixed with version byte `1` while `json` writes the
/// raw bytes directly; in text format, both write the raw JSON string.
#[derive(Debug)]
struct PgJson<'a>(&'a str);

impl ToSql for PgJson<'_> {
    fn to_sql(&self, ty: &Type, out: &mut BytesMut) -> Result<postgres_types::IsNull, ToSqlError> {
        if *ty == Type::JSONB {
            out.put_u8(1);
        }
        out.put_slice(self.0.as_bytes());
        Ok(postgres_types::IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        matches!(*ty, Type::JSON | Type::JSONB)
    }

    postgres_types::to_sql_checked!();
}

impl ToSqlText for PgJson<'_> {
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        format_options: &pgwire::types::format::FormatOptions,
    ) -> Result<postgres_types::IsNull, ToSqlError> {
        self.0.to_sql_text(ty, out, format_options)
    }
}

/// A Postgres `uuid` value stored as a UTF-8 string: in binary format, parses
/// the string into a 16-byte UUID and writes the binary representation; in text
/// format, writes the raw UUID string directly.
#[derive(Debug)]
struct PgUuid<'a>(&'a str);

impl ToSql for PgUuid<'_> {
    fn to_sql(&self, ty: &Type, out: &mut BytesMut) -> Result<postgres_types::IsNull, ToSqlError> {
        let parsed = uuid::Uuid::parse_str(self.0)?;
        parsed.to_sql(ty, out)
    }

    fn accepts(ty: &Type) -> bool {
        <uuid::Uuid as ToSql>::accepts(ty)
    }

    postgres_types::to_sql_checked!();
}

impl ToSqlText for PgUuid<'_> {
    fn to_sql_text(
        &self,
        ty: &Type,
        out: &mut BytesMut,
        format_options: &pgwire::types::format::FormatOptions,
    ) -> Result<postgres_types::IsNull, ToSqlError> {
        self.0.to_sql_text(ty, out, format_options)
    }
}

/// The elements of one pgvector row, borrowed from the Arrow values buffer.
#[cfg(feature = "pgvector")]
#[derive(Debug)]
enum PgVectorElements<'a> {
    Float32(&'a [f32]),
    Float16(&'a [f16]),
}

/// A pgvector value that pgwire serializes in the format the client requested:
/// binary (pgvector layout, big-endian `int16` dimension, an unused `int16`,
/// then the big-endian IEEE elements at the precision of `kind`) or text
/// (`[1,2,3]`).
#[cfg(feature = "pgvector")]
#[derive(Debug)]
struct PgVectorValue<'a> {
    kind: PgVectorKind,
    elements: PgVectorElements<'a>,
}

#[cfg(feature = "pgvector")]
impl PgVectorValue<'_> {
    fn len(&self) -> usize {
        match self.elements {
            PgVectorElements::Float32(v) => v.len(),
            PgVectorElements::Float16(v) => v.len(),
        }
    }

    /// Element `i` as the client sees it: a `halfvec` element has the half
    /// precision pgvector stores it with.
    fn element(&self, i: usize) -> f32 {
        match (self.kind, &self.elements) {
            (_, PgVectorElements::Float16(v)) => v[i].to_f32(),
            (PgVectorKind::Vector, PgVectorElements::Float32(v)) => v[i],
            (PgVectorKind::HalfVec, PgVectorElements::Float32(v)) => f16::from_f32(v[i]).to_f32(),
        }
    }
}

#[cfg(feature = "pgvector")]
impl postgres_types::ToSql for PgVectorValue<'_> {
    fn to_sql(
        &self,
        ty: &postgres_types::Type,
        out: &mut BytesMut,
    ) -> Result<postgres_types::IsNull, Box<dyn std::error::Error + Sync + Send>> {
        use bytes::BufMut as _;
        if PgVectorKind::from_oid(ty.oid()) != Some(self.kind) {
            return Err(format!(
                "{} value bound to a {} result type",
                self.kind.name(),
                ty.name()
            )
            .into());
        }
        out.put_u16(self.len() as u16);
        out.put_u16(0);
        match (self.kind, &self.elements) {
            (PgVectorKind::Vector, _) => (0..self.len()).for_each(|i| out.put_f32(self.element(i))),
            (PgVectorKind::HalfVec, PgVectorElements::Float16(v)) => {
                v.iter().for_each(|e| out.put_u16(e.to_bits()))
            }
            (PgVectorKind::HalfVec, PgVectorElements::Float32(v)) => v
                .iter()
                .for_each(|e| out.put_u16(f16::from_f32(*e).to_bits())),
        }
        Ok(postgres_types::IsNull::No)
    }

    fn accepts(ty: &postgres_types::Type) -> bool {
        PgVectorKind::from_oid(ty.oid()).is_some()
    }

    postgres_types::to_sql_checked!();
}

#[cfg(feature = "pgvector")]
impl pgwire::types::ToSqlText for PgVectorValue<'_> {
    fn to_sql_text(
        &self,
        _ty: &postgres_types::Type,
        out: &mut BytesMut,
        _format_options: &pgwire::types::format::FormatOptions,
    ) -> Result<postgres_types::IsNull, Box<dyn std::error::Error + Sync + Send>> {
        use bytes::BufMut as _;
        use std::fmt::Write as _;
        // Element formatting uses Rust's shortest round-trip `Display` for
        // `f32` (`1.0` -> `1`), matching pgvector's `vector_out`. `halfvec_out`
        // also prints its elements as `float4`, after widening them.
        out.put_u8(b'[');
        for i in 0..self.len() {
            if i > 0 {
                out.put_u8(b',');
            }
            write!(out, "{}", self.element(i))?;
        }
        out.put_u8(b']');
        Ok(postgres_types::IsNull::No)
    }
}

/// Encode a pgvector column (an Arrow `List`/`FixedSizeList` of `Float32` or
/// `Float16`) as the pgvector type `kind` for a single row.
///
/// pgwire picks the encoding from the result `FieldInfo` format: text produces
/// `[1,2,3]` (as psql shows), binary produces the pgvector wire layout that
/// typed drivers decode.
#[cfg(feature = "pgvector")]
fn encode_pg_vector<T: Encoder>(
    encoder: &mut T,
    arr: &Arc<dyn Array>,
    idx: usize,
    kind: PgVectorKind,
    pg_field: &FieldInfo,
) -> PgWireResult<()> {
    if arr.is_null(idx) {
        return encoder.encode_field(&None::<PgVectorValue>, pg_field);
    }

    // The row is a range of the flattened values, read in place: slicing the
    // list into a per-row array would allocate for every cell.
    let list: &dyn ListLikeArray = match arr.data_type() {
        DataType::FixedSizeList(_, _) => arr.as_fixed_size_list(),
        DataType::List(_) => arr.as_list::<i32>(),
        DataType::LargeList(_) => arr.as_list::<i64>(),
        DataType::ListView(_) => arr.as_list_view::<i32>(),
        DataType::LargeListView(_) => arr.as_list_view::<i64>(),
        other => {
            return Err(PgWireError::ApiError(ToSqlError::from(format!(
                "{} column has unsupported arrow type {other}",
                kind.name()
            ))));
        }
    };
    let (values, range) = (list.values(), list.element_range(idx));
    let elements = match values.data_type() {
        DataType::Float32 => {
            PgVectorElements::Float32(&values.as_primitive::<Float32Type>().values()[range])
        }
        DataType::Float16 => {
            PgVectorElements::Float16(&values.as_primitive::<Float16Type>().values()[range])
        }
        other => {
            return Err(PgWireError::ApiError(ToSqlError::from(format!(
                "{} list values must be Float32 or Float16, not {other}",
                kind.name()
            ))));
        }
    };

    encoder.encode_field(&Some(PgVectorValue { kind, elements }), pg_field)
}

fn numeric_out_of_range(message: String) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".to_string(),
        "22003".to_string(), // numeric_value_out_of_range
        message,
    )))
}

/// Converts an Arrow decimal mantissa and scale to a `Decimal`.
fn decimal_from_i128(value: i128, scale: i8) -> PgWireResult<Decimal> {
    // A negative scale multiplies the mantissa by a power of ten.
    let (value, scale) = if scale < 0 {
        let value = 10i128
            .checked_pow(scale.unsigned_abs().into())
            .and_then(|factor| value.checked_mul(factor))
            .ok_or_else(|| {
                numeric_out_of_range(format!(
                    "Numeric value {value}e{} is out of range",
                    scale.unsigned_abs()
                ))
            })?;
        (value, 0)
    } else {
        (value, scale as u32)
    };
    Decimal::try_from_i128_with_scale(value, scale).map_err(|e| match e {
        rust_decimal::Error::ScaleExceedsMaximumPrecision(scale) => numeric_out_of_range(format!(
            "Scale {scale} exceeds maximum precision for numeric type"
        )),
        e => numeric_out_of_range(format!("Numeric value conversion failed: {e}")),
    })
}

/// Converts an Arrow 256-bit decimal mantissa and scale to a `Decimal`.
fn decimal_from_i256(value: i256, scale: i8) -> PgWireResult<Decimal> {
    let mantissa = value
        .to_i128()
        .ok_or_else(|| numeric_out_of_range(format!("Numeric value {value} is out of range")))?;
    decimal_from_i128(mantissa, scale)
}

/// Where [`encode_values`] writes the converted values of an array: one row
/// as a single value, or all the rows as the elements of a Postgres array.
trait ValueSink {
    /// The Postgres type of the values.
    fn value_type(&self) -> &Type;

    /// Encodes the values of `array`, with `convert` converting each non-null
    /// one.
    fn encode<A: ArrayAccessor, V: ToSql + ToSqlText>(
        self,
        array: A,
        convert: impl Fn(A::Item) -> PgWireResult<Option<V>>,
    ) -> PgWireResult<()>;
}

/// Encodes the row `idx` of an array as a single value.
struct SingleValue<'a, E> {
    encoder: &'a mut E,
    idx: usize,
    pg_field: &'a FieldInfo,
}

impl<E: Encoder> ValueSink for SingleValue<'_, E> {
    fn value_type(&self) -> &Type {
        self.pg_field.datatype()
    }

    fn encode<A: ArrayAccessor, V: ToSql + ToSqlText>(
        self,
        array: A,
        convert: impl Fn(A::Item) -> PgWireResult<Option<V>>,
    ) -> PgWireResult<()> {
        let value = if array.is_null(self.idx) {
            None
        } else {
            convert(array.value(self.idx))?
        };
        self.encoder.encode_field(&value, self.pg_field)
    }
}

/// Encodes all the rows of an array as the elements of a Postgres array.
struct ArrayElements<'a, E> {
    encoder: &'a mut E,
    pg_field: &'a FieldInfo,
}

impl<E: Encoder> ValueSink for ArrayElements<'_, E> {
    fn value_type(&self) -> &Type {
        if let Kind::Array(element_type) = self.pg_field.datatype().kind() {
            element_type
        } else {
            self.pg_field.datatype()
        }
    }

    fn encode<A: ArrayAccessor, V: ToSql + ToSqlText>(
        self,
        array: A,
        convert: impl Fn(A::Item) -> PgWireResult<Option<V>>,
    ) -> PgWireResult<()> {
        let values = ArrayIter::new(array)
            .map(|value| Ok(value.map(&convert).transpose()?.flatten()))
            .collect::<PgWireResult<Vec<_>>>()?;
        self.encoder.encode_field(&values, self.pg_field)
    }
}

/// Wraps an infallible conversion result for [`ValueSink::encode`].
fn ok<V>(value: V) -> PgWireResult<Option<V>> {
    Ok(Some(value))
}

/// Converts the values of `arr`, which must not be a nested type (list,
/// struct or dictionary), to Postgres values and encodes them into `sink`.
fn encode_values(sink: impl ValueSink, arr: &dyn Array) -> PgWireResult<()> {
    match arr.data_type() {
        // An unknown element type (e.g. `ARRAY[NULL]`) is encoded as `text`,
        // aligning with PostgreSQL, so that `ARRAY[NULL]` yields `{NULL}`
        // rather than a SQL NULL.
        DataType::Null => sink.encode(
            new_null_array(&DataType::Utf8, arr.len()).as_string::<i32>(),
            ok,
        ),
        DataType::Boolean => sink.encode(arr.as_boolean(), ok),
        // Postgres has no 1-byte integer type (its internal `"char"` is not an
        // integer), so Int8 is widened to int2 like the unsigned types below.
        // postgres-types' `i8` writes a single byte, which would be misread by
        // clients as a 2-byte int2.
        DataType::Int8 => sink.encode(arr.as_primitive::<Int8Type>(), |v| ok(i16::from(v))),
        DataType::Int16 => sink.encode(arr.as_primitive::<Int16Type>(), ok),
        // Postgres `oid` is unsigned 32-bit, but is stored as Arrow Int32.
        DataType::Int32 if *sink.value_type() == Type::OID => {
            sink.encode(arr.as_primitive::<Int32Type>(), |v| ok(v as u32))
        }
        DataType::Int32 => sink.encode(arr.as_primitive::<Int32Type>(), ok),
        DataType::Int64 => sink.encode(arr.as_primitive::<Int64Type>(), ok),
        // Unsigned integers are widened to the next signed Postgres type.
        DataType::UInt8 => sink.encode(arr.as_primitive::<UInt8Type>(), |v| ok(i16::from(v))),
        DataType::UInt16 => sink.encode(arr.as_primitive::<UInt16Type>(), |v| ok(i32::from(v))),
        DataType::UInt32 => sink.encode(arr.as_primitive::<UInt32Type>(), |v| ok(i64::from(v))),
        DataType::UInt64 => sink.encode(arr.as_primitive::<UInt64Type>(), |v| ok(Decimal::from(v))),
        DataType::Float16 => sink.encode(arr.as_primitive::<Float16Type>(), |v| ok(v.to_f32())),
        DataType::Float32 => sink.encode(arr.as_primitive::<Float32Type>(), ok),
        DataType::Float64 => sink.encode(arr.as_primitive::<Float64Type>(), ok),
        DataType::Decimal32(_, s) => sink.encode(arr.as_primitive::<Decimal32Type>(), |v| {
            decimal_from_i128(v.into(), *s).map(Some)
        }),
        DataType::Decimal64(_, s) => sink.encode(arr.as_primitive::<Decimal64Type>(), |v| {
            decimal_from_i128(v.into(), *s).map(Some)
        }),
        DataType::Decimal128(_, s) => sink.encode(arr.as_primitive::<Decimal128Type>(), |v| {
            decimal_from_i128(v, *s).map(Some)
        }),
        DataType::Decimal256(_, s) => sink.encode(arr.as_primitive::<Decimal256Type>(), |v| {
            decimal_from_i256(v, *s).map(Some)
        }),
        DataType::Utf8 => encode_strings(sink, arr.as_string::<i32>()),
        DataType::LargeUtf8 => encode_strings(sink, arr.as_string::<i64>()),
        DataType::Utf8View => encode_strings(sink, arr.as_string_view()),
        DataType::Binary => sink.encode(arr.as_binary::<i32>(), ok),
        DataType::LargeBinary => sink.encode(arr.as_binary::<i64>(), ok),
        DataType::BinaryView => sink.encode(arr.as_binary_view(), ok),
        DataType::FixedSizeBinary(_) if *sink.value_type() == Type::UUID => {
            sink.encode(arr.as_fixed_size_binary(), |v| {
                uuid::Uuid::from_slice(v)
                    .map(Some)
                    .map_err(|e| PgWireError::ApiError(Box::new(e)))
            })
        }
        DataType::FixedSizeBinary(_) => sink.encode(arr.as_fixed_size_binary(), ok),
        DataType::Date32 => encode_dates::<Date32Type>(sink, arr),
        DataType::Date64 => encode_dates::<Date64Type>(sink, arr),
        DataType::Time32(TimeUnit::Second) => encode_times::<Time32SecondType>(sink, arr),
        DataType::Time32(TimeUnit::Millisecond) => encode_times::<Time32MillisecondType>(sink, arr),
        DataType::Time64(TimeUnit::Microsecond) => encode_times::<Time64MicrosecondType>(sink, arr),
        DataType::Time64(TimeUnit::Nanosecond) => encode_times::<Time64NanosecondType>(sink, arr),
        DataType::Timestamp(unit, tz) => {
            let tz = tz
                .as_deref()
                .map(Tz::from_str)
                .transpose()
                .map_err(ToSqlError::from)?;
            match unit {
                TimeUnit::Second => encode_timestamps::<TimestampSecondType>(sink, arr, tz),
                TimeUnit::Millisecond => {
                    encode_timestamps::<TimestampMillisecondType>(sink, arr, tz)
                }
                TimeUnit::Microsecond => {
                    encode_timestamps::<TimestampMicrosecondType>(sink, arr, tz)
                }
                TimeUnit::Nanosecond => encode_timestamps::<TimestampNanosecondType>(sink, arr, tz),
            }
        }
        DataType::Duration(TimeUnit::Second) => {
            encode_durations::<DurationSecondType>(sink, arr, |v| v * 1_000_000)
        }
        DataType::Duration(TimeUnit::Millisecond) => {
            encode_durations::<DurationMillisecondType>(sink, arr, |v| v * 1_000)
        }
        DataType::Duration(TimeUnit::Microsecond) => {
            encode_durations::<DurationMicrosecondType>(sink, arr, |v| v)
        }
        DataType::Duration(TimeUnit::Nanosecond) => {
            encode_durations::<DurationNanosecondType>(sink, arr, |v| v / 1_000)
        }
        DataType::Interval(IntervalUnit::YearMonth) => sink
            .encode(arr.as_primitive::<IntervalYearMonthType>(), |v| {
                ok(PgInterval::new(v, 0, 0))
            }),
        DataType::Interval(IntervalUnit::DayTime) => {
            sink.encode(arr.as_primitive::<IntervalDayTimeType>(), |v| {
                let (days, millis) = IntervalDayTimeType::to_parts(v);
                ok(PgInterval::new(0, days, i64::from(millis) * 1_000))
            })
        }
        DataType::Interval(IntervalUnit::MonthDayNano) => {
            sink.encode(arr.as_primitive::<IntervalMonthDayNanoType>(), |v| {
                let (months, days, nanos) = IntervalMonthDayNanoType::to_parts(v);
                ok(PgInterval::new(months, days, nanos / 1_000))
            })
        }
        data_type => Err(PgWireError::ApiError(ToSqlError::from(format!(
            "Unsupported Datatype {data_type} and array {arr:?}"
        )))),
    }
}

/// Encodes the strings of `arr` as the text-backed Postgres type of `sink`.
fn encode_strings<'a>(
    sink: impl ValueSink,
    arr: impl ArrayAccessor<Item = &'a str>,
) -> PgWireResult<()> {
    match *sink.value_type() {
        Type::JSON | Type::JSONB => sink.encode(arr, |v| ok(PgJson(v))),
        Type::UUID => sink.encode(arr, |v| ok(PgUuid(v))),
        Type::CHAR => sink.encode(arr, |v| ok(PgChar(v))),
        _ => sink.encode(arr, ok),
    }
}

/// Encodes the dates of `arr`.
fn encode_dates<T: ArrowPrimitiveType>(sink: impl ValueSink, arr: &dyn Array) -> PgWireResult<()>
where
    i64: From<T::Native>,
{
    sink.encode(arr.as_primitive::<T>(), |v| Ok(as_date::<T>(v.into())))
}

/// Encodes the times of day of `arr`.
fn encode_times<T: ArrowPrimitiveType>(sink: impl ValueSink, arr: &dyn Array) -> PgWireResult<()>
where
    i64: From<T::Native>,
{
    sink.encode(arr.as_primitive::<T>(), |v| Ok(as_time::<T>(v.into())))
}

/// Encodes the durations of `arr` as intervals, `to_micros` converting them to
/// microseconds.
fn encode_durations<T: ArrowPrimitiveType<Native = i64>>(
    sink: impl ValueSink,
    arr: &dyn Array,
    to_micros: impl Fn(i64) -> i64,
) -> PgWireResult<()> {
    sink.encode(arr.as_primitive::<T>(), |v| {
        ok(PgInterval::new(0, 0, to_micros(v)))
    })
}

/// Encodes the timestamps of `arr`, as `timestamptz` if they have a time zone.
fn encode_timestamps<T: ArrowTimestampType>(
    sink: impl ValueSink,
    arr: &dyn Array,
    tz: Option<Tz>,
) -> PgWireResult<()> {
    if let Some(tz) = tz {
        sink.encode(arr.as_primitive::<T>(), |v| {
            Ok(as_datetime_with_timezone::<T>(v, tz).map(|dt| dt.fixed_offset()))
        })
    } else {
        sink.encode(arr.as_primitive::<T>(), |v| Ok(as_datetime::<T>(v)))
    }
}

/// Encodes the elements of a list value as a Postgres array.
pub fn encode_list<T: Encoder>(
    encoder: &mut T,
    arr: ArrayRef,
    pg_field: &FieldInfo,
) -> PgWireResult<()> {
    match arr.data_type() {
        DataType::Struct(arrow_fields) => encode_structs(encoder, &arr, arrow_fields, pg_field),
        DataType::Dictionary(_, _) | DataType::RunEndEncoded(_, _) => {
            let values = cast(&arr, logical_type(arr.data_type()))
                .map_err(|e| PgWireError::ApiError(Box::new(e)))?;
            encode_list(encoder, values, pg_field)
        }
        _ => encode_values(ArrayElements { encoder, pg_field }, arr.as_ref()),
    }
}

pub fn encode_value<T: Encoder>(
    encoder: &mut T,
    arr: &Arc<dyn Array>,
    idx: usize,
    arrow_field: &Field,
    pg_field: &FieldInfo,
) -> PgWireResult<()> {
    let arrow_type = arrow_field.data_type();

    // Encoded arrays are resolved to the row of their values first, so that
    // the values get the same handling as plain arrays, including the
    // extension types named by the field metadata, which is kept.
    match arrow_type {
        DataType::Dictionary(_, value_type) => {
            let values_field = arrow_field
                .clone()
                .with_data_type(value_type.as_ref().clone());
            return downcast_dictionary_array!(
                arr => {
                    let Some(key) = arr.key(idx) else {
                        return encoder.encode_field(&None::<i8>, pg_field);
                    };
                    encode_value(encoder, arr.values(), key, &values_field, pg_field)
                }
                key_type => Err(PgWireError::ApiError(ToSqlError::from(format!(
                    "Unsupported dictionary key type {key_type}"
                )))),
            );
        }
        DataType::RunEndEncoded(_, value_field) => {
            let values_field = arrow_field
                .clone()
                .with_data_type(value_field.data_type().clone());
            return downcast_run_array!(
                arr => encode_value(
                    encoder,
                    arr.values(),
                    arr.get_physical_index(idx),
                    &values_field,
                    pg_field
                ),
                run_end_type => Err(PgWireError::ApiError(ToSqlError::from(format!(
                    "Unsupported run end type {run_end_type}"
                )))),
            );
        }
        _ => {}
    }

    #[cfg(feature = "postgis")]
    if let Some(geoarrow_type) = geoarrow_schema::GeoArrowType::from_extension_field(arrow_field)
        .map_err(|e| PgWireError::ApiError(Box::new(e)))?
    {
        let geoarrow_array: Arc<dyn geoarrow::array::GeoArrowArray> =
            geoarrow::array::from_arrow_array(arr, arrow_field)
                .map_err(|e| PgWireError::ApiError(Box::new(e)))?;

        return encode_geo(
            encoder,
            geoarrow_type,
            geoarrow_array.as_ref(),
            idx,
            pg_field,
        );
    }

    // pgvector columns are tagged with the `pg.vector` field metadata. Route
    // them through the vector encoder (text `[1,2,3]` / pgvector binary)
    // before the generic list handling below, which would otherwise emit them
    // as a Postgres float4[] (`{1,2,3}`). The resolved FieldInfo wire type is
    // the authoritative signal: some optimizer rewrites drop the arrow field
    // metadata while keeping the logical vector type.
    #[cfg(feature = "pgvector")]
    if let Some(kind) = PgVectorKind::from_oid(pg_field.datatype().oid())
        .or_else(|| PgVectorKind::from_field(arrow_field))
    {
        return encode_pg_vector(encoder, arr, idx, kind, pg_field);
    }

    match arrow_type {
        DataType::List(_)
        | DataType::FixedSizeList(_, _)
        | DataType::LargeList(_)
        | DataType::ListView(_)
        | DataType::LargeListView(_)
            if arr.is_null(idx) =>
        {
            encoder.encode_field(&None::<&[i8]>, pg_field)
        }
        DataType::List(_) => encode_list(encoder, arr.as_list::<i32>().value(idx), pg_field),
        DataType::FixedSizeList(_, _) => {
            encode_list(encoder, arr.as_fixed_size_list().value(idx), pg_field)
        }
        DataType::LargeList(_) => encode_list(encoder, arr.as_list::<i64>().value(idx), pg_field),
        DataType::ListView(_) => {
            encode_list(encoder, arr.as_list_view::<i32>().value(idx), pg_field)
        }
        DataType::LargeListView(_) => {
            encode_list(encoder, arr.as_list_view::<i64>().value(idx), pg_field)
        }
        // Avoids building a null array per row in `encode_values`.
        DataType::Null => encoder.encode_field(&None::<&str>, pg_field),
        DataType::Struct(arrow_fields) => encode_struct(encoder, arr, idx, arrow_fields, pg_field),
        _ => encode_values(
            SingleValue {
                encoder,
                idx,
                pg_field,
            },
            arr.as_ref(),
        ),
    }
}

#[cfg(test)]
mod tests {
    use arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
    use arrow_schema::extension::{ExtensionType, Json, Uuid};
    use chrono::{DateTime, FixedOffset, NaiveDateTime, NaiveTime};
    use pgwire::api::results::FieldFormat;
    use postgres_types::{FromSql, Type};

    use crate::datatypes::field_into_pg_type;

    use super::*;

    /// Wraps `values` in a single-row list column with an element field built by
    /// `element`.
    fn list_column(values: ArrayRef, element: impl FnOnce(Field) -> Field) -> ArrayRef {
        let element = element(Field::new_list_field(values.data_type().clone(), true));
        Arc::new(ListArray::new(
            Arc::new(element),
            OffsetBuffer::from_lengths([values.len()]),
            values,
            None,
        ))
    }

    /// The encoded value of the row `idx` of the column as `pg_type`.
    fn encode_as(
        column: &ArrayRef,
        idx: usize,
        pg_type: Type,
        format: FieldFormat,
    ) -> PgWireResult<Vec<u8>> {
        let field = Field::new("x", column.data_type().clone(), true);
        let pg_field = FieldInfo::new("x".to_string(), None, None, pg_type, format);
        let mut encoder = DataRowEncoder::new(Arc::new(vec![pg_field.clone()]));
        encode_value(&mut encoder, column, idx, &field, &pg_field)?;
        // Skips the 4-byte length prefix of the single encoded column.
        Ok(encoder.take_row().data[4..].to_vec())
    }

    /// The Postgres type of the column and the encoded value of its first row.
    fn encode(column: &ArrayRef, format: FieldFormat) -> PgWireResult<(Type, Vec<u8>)> {
        let field = Arc::new(Field::new("x", column.data_type().clone(), true));
        let pg_type = field_into_pg_type(&field)?;
        let bytes = encode_as(column, 0, pg_type.clone(), format)?;
        Ok((pg_type, bytes))
    }

    /// The text encoding of the first row of the column.
    fn encode_text(column: &ArrayRef) -> String {
        String::from_utf8(encode(column, FieldFormat::Text).unwrap().1).unwrap()
    }

    /// Encodes the first row of the column in binary and decodes it back as `T`.
    fn round_trip<T: for<'a> FromSql<'a>>(column: &ArrayRef) -> (Type, T) {
        let (pg_type, bytes) = encode(column, FieldFormat::Binary).unwrap();
        let value = T::from_sql(&pg_type, &bytes).unwrap();
        (pg_type, value)
    }

    /// Encodes the first row of the column as `pg_type` in binary and decodes
    /// it back as `T`.
    fn round_trip_as<T: for<'a> FromSql<'a>>(column: &ArrayRef, pg_type: Type) -> T {
        let bytes = encode_as(column, 0, pg_type.clone(), FieldFormat::Binary).unwrap();
        T::from_sql(&pg_type, &bytes).unwrap()
    }

    /// The same single-row string column as `Utf8`, `LargeUtf8` and `Utf8View`.
    fn string_columns(value: &str) -> [ArrayRef; 3] {
        [
            Arc::new(StringArray::from(vec![value])),
            Arc::new(LargeStringArray::from(vec![value])),
            Arc::new(StringViewArray::from(vec![value])),
        ]
    }

    #[derive(Debug, PartialEq, Eq)]
    struct TestJson(String);

    impl<'a> FromSql<'a> for TestJson {
        fn from_sql(
            ty: &Type,
            raw: &'a [u8],
        ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
            let text = if *ty == Type::JSONB {
                let Some((1, text)) = raw.split_first() else {
                    return Err("unsupported jsonb binary format version".into());
                };
                text
            } else {
                raw
            };
            Ok(TestJson(std::str::from_utf8(text)?.to_owned()))
        }

        fn accepts(ty: &Type) -> bool {
            matches!(*ty, Type::JSON | Type::JSONB)
        }
    }

    #[test]
    fn encodes_fixed_size_binary() {
        let uuid = uuid::uuid!("67e55044-10b1-426f-9247-bb680e5fe0c8");
        let arr: Arc<dyn Array> =
            Arc::new(FixedSizeBinaryArray::try_from_iter([uuid.as_bytes()].into_iter()).unwrap());
        let encode = |pg_type, format| encode_as(&arr, 0, pg_type, format).unwrap();

        assert_eq!(encode(Type::BYTEA, FieldFormat::Binary), uuid.as_bytes());
        assert_eq!(encode(Type::UUID, FieldFormat::Binary), uuid.as_bytes());
        assert_eq!(
            encode(Type::UUID, FieldFormat::Text),
            uuid.to_string().as_bytes()
        );
    }

    #[test]
    fn encodes_dictionary_array() {
        let val = "~!@&$[]()@@!!";
        let value = StringArray::from_iter_values([val]);
        let keys = Int8Array::from_iter_values([0, 0, 0, 0]);
        let dict_arr: Arc<dyn Array> =
            Arc::new(DictionaryArray::<Int8Type>::try_new(keys, Arc::new(value)).unwrap());
        assert_eq!(
            encode_as(&dict_arr, 2, Type::TEXT, FieldFormat::Text).unwrap(),
            val.as_bytes()
        );
    }

    #[test]
    fn encodes_null_struct_as_one_field() {
        // A NULL struct must still emit exactly one field (a NULL indicator),
        // otherwise the DataRow column count would be wrong.

        #[derive(Default)]
        struct CountingEncoder {
            call_count: usize,
        }

        impl Encoder for CountingEncoder {
            type Item = ();

            fn encode_field<T>(&mut self, _value: &T, _pg_field: &FieldInfo) -> PgWireResult<()>
            where
                T: ToSql + ToSqlText + Sized,
            {
                self.call_count += 1;
                Ok(())
            }

            fn take_row(&mut self) -> Self::Item {}
        }

        let fields = vec![
            Arc::new(Field::new("a", DataType::Utf8, true)),
            Arc::new(Field::new("b", DataType::Utf8, true)),
        ];
        let a = Arc::new(StringArray::from(vec![Some("hello"), Some("x")])) as Arc<dyn Array>;
        let b = Arc::new(StringArray::from(vec![Some("world"), Some("y")])) as Arc<dyn Array>;

        // Row 0: non-null struct, Row 1: null struct
        let null_buffer = NullBuffer::from(vec![true, false]);
        let struct_arr: Arc<dyn Array> = Arc::new(
            StructArray::try_new(fields.clone().into(), vec![a, b], Some(null_buffer)).unwrap(),
        );

        let arrow_field = Field::new("s", DataType::Struct(fields.into()), true);
        let pg_field = FieldInfo::new("s".to_string(), None, None, Type::TEXT, FieldFormat::Text);

        // Encode the NULL row (index 1).
        let mut encoder = CountingEncoder::default();
        let result = encode_value(&mut encoder, &struct_arr, 1, &arrow_field, &pg_field);
        assert!(result.is_ok());
        assert_eq!(
            encoder.call_count, 1,
            "encode_field must be called exactly once for a NULL struct to emit a NULL indicator"
        );
    }

    #[test]
    fn encodes_char_and_oid() {
        let chars: ArrayRef = Arc::new(StringArray::from(vec!["r"]));
        let dict_chars: ArrayRef = Arc::new(
            vec![Some("r")]
                .into_iter()
                .collect::<DictionaryArray<Int8Type>>(),
        );
        for column in [&chars, &dict_chars] {
            assert_eq!(
                encode_as(column, 0, Type::CHAR, FieldFormat::Binary).unwrap(),
                [b'r']
            );
            assert_eq!(
                encode_as(column, 0, Type::CHAR, FieldFormat::Text).unwrap(),
                b"r"
            );
        }

        let oids: ArrayRef = Arc::new(Int32Array::from(vec![-1]));
        assert_eq!(
            encode_as(&oids, 0, Type::OID, FieldFormat::Binary).unwrap(),
            u32::MAX.to_be_bytes()
        );
        assert_eq!(
            encode_as(&oids, 0, Type::OID, FieldFormat::Text).unwrap(),
            u32::MAX.to_string().as_bytes()
        );
    }

    #[test]
    fn encodes_null_list_as_text_array() {
        // `ARRAY[NULL]` (a List whose element type is Null) is a `text[]`
        // value `{NULL}` in Postgres, not a SQL NULL.
        let column = list_column(Arc::new(NullArray::new(1)), |f| f);
        let (pg_type, bytes) = encode(&column, FieldFormat::Text).unwrap();
        assert_eq!(pg_type, Type::TEXT_ARRAY);
        assert_eq!(bytes, b"{NULL}");
    }

    #[test]
    fn encodes_times() {
        let time = |column: ArrayRef| round_trip::<NaiveTime>(&column).1;
        assert_eq!(
            time(Arc::new(Time32SecondArray::from_iter_values([3723]))),
            NaiveTime::from_hms_opt(1, 2, 3).unwrap()
        );
        assert_eq!(
            time(Arc::new(Time32MillisecondArray::from_iter_values([
                3723001
            ]))),
            NaiveTime::from_hms_milli_opt(1, 2, 3, 1).unwrap()
        );
        assert_eq!(
            time(Arc::new(Time64MicrosecondArray::from_iter_values([
                3723001001
            ]))),
            NaiveTime::from_hms_micro_opt(1, 2, 3, 1001).unwrap()
        );
        // Postgres times have a microsecond precision.
        assert_eq!(
            time(Arc::new(Time64NanosecondArray::from_iter_values([
                3723001001001
            ]))),
            NaiveTime::from_hms_micro_opt(1, 2, 3, 1001).unwrap()
        );
    }

    #[test]
    fn encodes_null_interval_as_null() {
        let column: ArrayRef = Arc::new(IntervalYearMonthArray::from(vec![None::<i32>]));
        let (pg_type, bytes) = encode(&column, FieldFormat::Binary).unwrap();
        assert_eq!(pg_type, Type::INTERVAL);
        // A NULL is only its -1 length prefix, so nothing follows it.
        assert_eq!(bytes, b"");
    }

    #[test]
    fn encodes_float16_elements() {
        let values = Float32Array::from(vec![Some(1.5), None]);
        let values = cast(&values, &DataType::Float16).unwrap();
        assert_eq!(
            round_trip::<Vec<Option<f32>>>(&list_column(values, |f| f)),
            (Type::FLOAT4_ARRAY, vec![Some(1.5), None])
        );
    }

    #[test]
    fn encodes_fixed_size_binary_elements() {
        let values = Arc::new(
            FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                [Some([1u8, 2]), None].into_iter(),
                2,
            )
            .unwrap(),
        );
        assert_eq!(
            round_trip::<Vec<Option<Vec<u8>>>>(&list_column(values, |f| f)),
            (Type::BYTEA_ARRAY, vec![Some(vec![1, 2]), None])
        );
    }

    #[test]
    fn encodes_uuid_elements() {
        let uuid = uuid::uuid!("67e55044-10b1-426f-9247-bb680e5fe0c8");
        let values: ArrayRef = Arc::new(
            FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                [Some(uuid.into_bytes()), None].into_iter(),
                16,
            )
            .unwrap(),
        );
        let column = list_column(values, |f| f.with_extension_type(Uuid));
        assert_eq!(
            round_trip::<Vec<Option<uuid::Uuid>>>(&column),
            (Type::UUID_ARRAY, vec![Some(uuid), None])
        );
        assert_eq!(encode_text(&column), format!("{{{uuid},NULL}}"));
    }

    #[test]
    fn encodes_json_elements() {
        let values = Arc::new(StringArray::from(vec![Some(r#"{"a":1}"#), None]));
        let column = list_column(values, |f| f.with_extension_type(Json::default()));
        let (pg_type, bytes) = encode(&column, FieldFormat::Text).unwrap();
        assert_eq!(pg_type, Type::JSON_ARRAY);
        assert_eq!(bytes, br#"{"{\"a\":1}",NULL}"#);
    }

    #[test]
    fn encodes_json_strings() {
        let json = r#"{"a":1}"#;
        for col in &string_columns(json) {
            for (pg_type, binary_prefix) in [(Type::JSON, &b""[..]), (Type::JSONB, &[1][..])] {
                let binary = encode_as(col, 0, pg_type.clone(), FieldFormat::Binary).unwrap();
                assert_eq!(
                    binary,
                    [binary_prefix, json.as_bytes()].concat(),
                    "{pg_type}"
                );
                let text = encode_as(col, 0, pg_type.clone(), FieldFormat::Text).unwrap();
                assert_eq!(text, json.as_bytes(), "{pg_type}");
            }
        }

        let list_col = list_column(Arc::new(StringArray::from(vec![Some(json), None])), |f| f);
        for pg_type in [Type::JSON_ARRAY, Type::JSONB_ARRAY] {
            let value = round_trip_as::<Vec<Option<TestJson>>>(&list_col, pg_type.clone());
            assert_eq!(value, [Some(TestJson(json.to_string())), None], "{pg_type}");
            let text = encode_as(&list_col, 0, pg_type.clone(), FieldFormat::Text).unwrap();
            assert_eq!(text, br#"{"{\"a\":1}",NULL}"#, "{pg_type}");
        }
    }

    #[test]
    fn encodes_uuid_strings() {
        let uuid_str = "67e55044-10b1-426f-9247-bb680e5fe0c8";
        let uuid = uuid::uuid!("67e55044-10b1-426f-9247-bb680e5fe0c8");
        for col in &string_columns(uuid_str) {
            let binary = encode_as(col, 0, Type::UUID, FieldFormat::Binary).unwrap();
            assert_eq!(binary, uuid.as_bytes());
            let text = encode_as(col, 0, Type::UUID, FieldFormat::Text).unwrap();
            assert_eq!(text, uuid_str.as_bytes());
        }

        let list_col = list_column(
            Arc::new(StringArray::from(vec![Some(uuid_str), None])),
            |f| f,
        );
        let value = round_trip_as::<Vec<Option<uuid::Uuid>>>(&list_col, Type::UUID_ARRAY);
        assert_eq!(value, [Some(uuid), None]);
        let text = encode_as(&list_col, 0, Type::UUID_ARRAY, FieldFormat::Text).unwrap();
        assert_eq!(text, format!("{{{uuid_str},NULL}}").as_bytes());

        let invalid: ArrayRef = Arc::new(StringArray::from(vec!["not-a-uuid"]));
        assert!(encode_as(&invalid, 0, Type::UUID, FieldFormat::Binary).is_err());
    }

    #[test]
    fn encodes_dictionary_elements() {
        let values = Arc::new(
            DictionaryArray::<Int8Type>::try_new(
                Int8Array::from(vec![Some(0), None, Some(1), Some(0)]),
                Arc::new(StringArray::from(vec!["a", "b,c"])),
            )
            .unwrap(),
        );
        let column = list_column(values, |f| f);
        assert_eq!(encode_text(&column), r#"{a,NULL,"b,c",a}"#);
        assert_eq!(
            round_trip::<Vec<Option<String>>>(&column),
            (
                Type::TEXT_ARRAY,
                vec![
                    Some("a".to_string()),
                    None,
                    Some("b,c".to_string()),
                    Some("a".to_string())
                ]
            )
        );
    }

    #[test]
    fn encodes_decimal128_elements_with_negative_scale() {
        let values = Arc::new(
            Decimal128Array::from(vec![Some(12), None])
                .with_precision_and_scale(5, -2)
                .unwrap(),
        );
        assert_eq!(
            round_trip::<Vec<Option<Decimal>>>(&list_column(values, |f| f)),
            (Type::NUMERIC_ARRAY, vec![Some(Decimal::from(1200)), None])
        );
    }

    #[test]
    fn fails_on_decimal128_elements_with_too_large_scale() {
        let values: ArrayRef = Arc::new(
            Decimal128Array::from(vec![1])
                .with_precision_and_scale(38, 30)
                .unwrap(),
        );
        assert!(encode(&list_column(values, |f| f), FieldFormat::Binary).is_err());
    }

    #[test]
    fn encodes_decimal256_elements() {
        let values = Arc::new(
            Decimal256Array::from(vec![Some(i256::from_i128(-12_345)), None])
                .with_precision_and_scale(40, 2)
                .unwrap(),
        );
        assert_eq!(
            round_trip::<Vec<Option<Decimal>>>(&list_column(values, |f| f)),
            (
                Type::NUMERIC_ARRAY,
                vec![Some(Decimal::new(-12_345, 2)), None]
            )
        );
    }

    #[test]
    fn encodes_timestamp_elements() {
        let values = Arc::new(TimestampSecondArray::from(vec![Some(1_700_000_000), None]));
        let expected = DateTime::from_timestamp(1_700_000_000, 0).unwrap();
        assert_eq!(
            round_trip::<Vec<Option<NaiveDateTime>>>(&list_column(values, |f| f)),
            (
                Type::TIMESTAMP_ARRAY,
                vec![Some(expected.naive_utc()), None]
            )
        );

        let values = Arc::new(
            TimestampSecondArray::from(vec![Some(1_700_000_000), None]).with_timezone("+01:00"),
        );
        assert_eq!(
            round_trip::<Vec<Option<DateTime<FixedOffset>>>>(&list_column(values, |f| f)),
            (
                Type::TIMESTAMPTZ_ARRAY,
                vec![Some(expected.fixed_offset()), None]
            )
        );
    }

    #[test]
    fn encodes_float16_and_decimal256_values() {
        let float16 = cast(&Float32Array::from(vec![1.5]), &DataType::Float16).unwrap();
        assert_eq!(encode(&float16, FieldFormat::Text).unwrap().1, b"1.5");
        let decimal256: ArrayRef = Arc::new(
            Decimal256Array::from(vec![i256::from_i128(-12_345)])
                .with_precision_and_scale(40, 2)
                .unwrap(),
        );
        assert_eq!(
            encode(&decimal256, FieldFormat::Text).unwrap().1,
            b"-123.45"
        );
    }

    /// Postgres has no 8-bit integer type: both `Int8` and `UInt8` columns are
    /// `int2` on the wire, as 2-byte values in binary format.
    #[test]
    fn encodes_int8_and_uint8_as_int2() {
        let int8: ArrayRef = Arc::new(Int8Array::from(vec![Some(-1), None]));
        assert_eq!(
            encode(&int8, FieldFormat::Text).unwrap(),
            (Type::INT2, b"-1".to_vec())
        );
        assert_eq!(round_trip::<i16>(&int8), (Type::INT2, -1));

        let uint8: ArrayRef = Arc::new(UInt8Array::from(vec![Some(255), None]));
        assert_eq!(round_trip::<i16>(&uint8), (Type::INT2, 255));

        let int8_list = list_column(
            Arc::new(Int8Array::from(vec![Some(1), None, Some(-2)])),
            |f| f,
        );
        assert_eq!(
            round_trip::<Vec<Option<i16>>>(&int8_list),
            (Type::INT2_ARRAY, vec![Some(1), None, Some(-2)])
        );
        assert_eq!(
            encode(&int8_list, FieldFormat::Text).unwrap().1,
            b"{1,NULL,-2}"
        );

        let uint8_list = list_column(
            Arc::new(UInt8Array::from(vec![Some(1), None, Some(254)])),
            |f| f,
        );
        assert_eq!(
            round_trip::<Vec<Option<i16>>>(&uint8_list),
            (Type::INT2_ARRAY, vec![Some(1), None, Some(254)])
        );
    }

    #[test]
    fn encodes_list_view_column() {
        let values = Arc::new(StringArray::from(vec!["a", "b", "c"]));
        let column: ArrayRef = Arc::new(ListViewArray::new(
            Arc::new(Field::new_list_field(DataType::Utf8, true)),
            ScalarBuffer::from(vec![1]),
            ScalarBuffer::from(vec![2]),
            values,
            None,
        ));
        let (pg_type, bytes) = encode(&column, FieldFormat::Text).unwrap();
        assert_eq!(pg_type, Type::TEXT_ARRAY);
        assert_eq!(bytes, b"{b,c}");
    }
    /// Wraps `values` into a dictionary array whose keys are the indices of
    /// the values.
    fn dictionary(values: ArrayRef) -> ArrayRef {
        let keys = Int32Array::from_iter_values(0..values.len() as i32);
        Arc::new(DictionaryArray::new(keys, values))
    }

    /// Wraps `values` into a run-end encoded array whose runs all have length
    /// `run_length`.
    fn run_end_encoded(values: ArrayRef, run_length: i32) -> ArrayRef {
        let run_ends =
            Int32Array::from_iter_values((1..=values.len() as i32).map(|i| run_length * i));
        Arc::new(RunArray::try_new(&run_ends, &values).unwrap())
    }

    #[test]
    fn encodes_all_string_and_binary_flavors() {
        let strings: [ArrayRef; 3] = [
            Arc::new(StringArray::from(vec![Some("a,b"), None])),
            Arc::new(LargeStringArray::from(vec![Some("a,b"), None])),
            Arc::new(StringViewArray::from(vec![Some("a,b"), None])),
        ];
        for column in strings {
            for column in [
                column.clone(),
                dictionary(column.clone()),
                run_end_encoded(column, 1),
            ] {
                assert_eq!(
                    round_trip::<Option<String>>(&column),
                    (Type::TEXT, Some("a,b".to_string()))
                );
                assert_eq!(
                    encode_as(&column, 0, Type::CHAR, FieldFormat::Binary).unwrap(),
                    [b'a']
                );
                assert_eq!(encode_text(&list_column(column, |f| f)), r#"{"a,b",NULL}"#);
            }
        }

        let binaries: [ArrayRef; 4] = [
            Arc::new(BinaryArray::from(vec![Some(b"ab".as_slice()), None])),
            Arc::new(LargeBinaryArray::from(vec![Some(b"ab".as_slice()), None])),
            Arc::new(BinaryViewArray::from(vec![Some(b"ab".as_slice()), None])),
            Arc::new(
                FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                    [Some(*b"ab"), None].into_iter(),
                    2,
                )
                .unwrap(),
            ),
        ];
        for column in binaries {
            for column in [
                column.clone(),
                dictionary(column.clone()),
                run_end_encoded(column, 1),
            ] {
                assert_eq!(
                    round_trip::<Option<Vec<u8>>>(&column),
                    (Type::BYTEA, Some(b"ab".to_vec()))
                );
                assert_eq!(
                    round_trip::<Vec<Option<Vec<u8>>>>(&list_column(column, |f| f)),
                    (Type::BYTEA_ARRAY, vec![Some(b"ab".to_vec()), None])
                );
            }
        }
    }

    #[test]
    fn encodes_sliced_run_end_encoded_values() {
        let column = run_end_encoded(Arc::new(Int32Array::from(vec![Some(1), None, Some(3)])), 2);
        // Logical rows: 1, 1, NULL, NULL, 3, 3.
        let column = column.slice(1, 4);
        let encode = |idx| encode_as(&column, idx, Type::INT4, FieldFormat::Text).unwrap();
        assert_eq!(encode(0), b"1");
        assert_eq!(encode(1), b"");
        assert_eq!(encode(3), b"3");
        assert_eq!(
            encode_text(&list_column(column.clone(), |f| f)),
            "{1,NULL,NULL,3}"
        );
    }

    #[test]
    fn encodes_dictionary_with_extension_type() {
        let uuid = uuid::uuid!("67e55044-10b1-426f-9247-bb680e5fe0c8");
        let values: ArrayRef =
            Arc::new(FixedSizeBinaryArray::try_from_iter([uuid.as_bytes()].into_iter()).unwrap());
        let column = dictionary(values);
        let field = Arc::new(
            Field::new("x", column.data_type().clone(), true).with_metadata([(
                arrow_schema::extension::EXTENSION_TYPE_NAME_KEY.to_string(),
                Uuid::NAME.to_string(),
            )]),
        );
        let pg_type = field_into_pg_type(&field).unwrap();
        assert_eq!(pg_type, Type::UUID);
        let pg_field = FieldInfo::new("x".to_string(), None, None, pg_type, FieldFormat::Text);
        let mut encoder = DataRowEncoder::new(Arc::new(vec![pg_field.clone()]));
        encode_value(&mut encoder, &column, 0, &field, &pg_field).unwrap();
        assert_eq!(encoder.take_row().data[4..], *uuid.to_string().as_bytes());
    }

    #[test]
    fn encodes_all_decimal_flavors() {
        let decimals: [ArrayRef; 4] = [
            Arc::new(
                Decimal32Array::from(vec![-12_345])
                    .with_precision_and_scale(9, 2)
                    .unwrap(),
            ),
            Arc::new(
                Decimal64Array::from(vec![-12_345])
                    .with_precision_and_scale(18, 2)
                    .unwrap(),
            ),
            Arc::new(
                Decimal128Array::from(vec![-12_345])
                    .with_precision_and_scale(38, 2)
                    .unwrap(),
            ),
            Arc::new(
                Decimal256Array::from(vec![i256::from_i128(-12_345)])
                    .with_precision_and_scale(40, 2)
                    .unwrap(),
            ),
        ];
        for column in decimals {
            assert_eq!(
                round_trip::<Decimal>(&column),
                (Type::NUMERIC, Decimal::new(-12_345, 2))
            );
            assert_eq!(encode_text(&list_column(column, |f| f)), "{-123.45}");
        }
    }

    #[cfg(feature = "pgvector")]
    mod vector {
        use std::collections::HashMap;

        use pgwire::types::format::FormatOptions;

        use super::*;

        #[derive(Default)]
        struct TextCapture {
            encoded: String,
        }

        impl Encoder for TextCapture {
            type Item = String;

            fn encode_field<T>(&mut self, value: &T, pg_field: &FieldInfo) -> PgWireResult<()>
            where
                T: ToSql + ToSqlText + Sized,
            {
                let mut bytes = BytesMut::new();
                value
                    .to_sql_text(pg_field.datatype(), &mut bytes, &FormatOptions::default())
                    .unwrap();
                self.encoded = String::from_utf8(bytes.to_vec()).unwrap();
                Ok(())
            }

            fn take_row(&mut self) -> Self::Item {
                std::mem::take(&mut self.encoded)
            }
        }

        fn vector_arrow_field(metadata: bool) -> Field {
            let mut field = Field::new(
                "embedding",
                DataType::FixedSizeList(
                    Arc::new(Field::new_list_field(DataType::Float32, true)),
                    3,
                ),
                true,
            );
            if metadata {
                field = field.with_metadata(HashMap::from([(
                    crate::datatypes::PG_VECTOR_KEY.to_string(),
                    "vector".to_string(),
                )]));
            }
            field
        }

        #[test]
        fn encodes_vector_fixed_size_list_as_pgvector_text() {
            // Two rows: [1,2,3] and [4.5,0,7]
            let values = Float32Array::from(vec![1.0, 2.0, 3.0, 4.5, 0.0, 7.0]);
            let array: Arc<dyn Array> = Arc::new(
                FixedSizeListArray::try_new(
                    Arc::new(Field::new_list_field(DataType::Float32, true)),
                    3,
                    Arc::new(values),
                    None,
                )
                .unwrap(),
            );

            let arrow_field = vector_arrow_field(true);
            let pg_field = FieldInfo::new(
                "embedding".to_string(),
                None,
                None,
                PgVectorKind::Vector.pg_type(),
                FieldFormat::Text,
            );

            let mut encoder = TextCapture::default();
            encode_value(&mut encoder, &array, 0, &arrow_field, &pg_field).unwrap();
            assert_eq!(encoder.encoded, "[1,2,3]");

            let mut encoder = TextCapture::default();
            encode_value(&mut encoder, &array, 1, &arrow_field, &pg_field).unwrap();
            assert_eq!(encoder.encoded, "[4.5,0,7]");
        }

        #[test]
        fn encodes_sliced_fixed_size_list_vector() {
            // A sliced FixedSizeListArray has a non-zero offset; row indexing
            // must account for it instead of using `idx * size`.
            let values = Float32Array::from(vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0]);
            let array: Arc<dyn Array> = Arc::new(
                FixedSizeListArray::try_new(
                    Arc::new(Field::new_list_field(DataType::Float32, true)),
                    3,
                    Arc::new(values),
                    None,
                )
                .unwrap(),
            );
            let sliced = array.slice(1, 2); // rows [4,5,6] and [7,8,9]

            let arrow_field = vector_arrow_field(true);
            let pg_field = FieldInfo::new(
                "embedding".to_string(),
                None,
                None,
                PgVectorKind::Vector.pg_type(),
                FieldFormat::Text,
            );

            let mut encoder = TextCapture::default();
            encode_value(&mut encoder, &sliced, 0, &arrow_field, &pg_field).unwrap();
            assert_eq!(encoder.encoded, "[4,5,6]");
        }

        #[derive(Default)]
        struct BinaryCapture {
            encoded: Vec<u8>,
        }

        impl Encoder for BinaryCapture {
            type Item = Vec<u8>;

            fn encode_field<T>(&mut self, value: &T, pg_field: &FieldInfo) -> PgWireResult<()>
            where
                T: ToSql + ToSqlText + Sized,
            {
                let mut bytes = BytesMut::new();
                value.to_sql(pg_field.datatype(), &mut bytes).unwrap();
                self.encoded = bytes.to_vec();
                Ok(())
            }

            fn take_row(&mut self) -> Self::Item {
                std::mem::take(&mut self.encoded)
            }
        }

        #[test]
        fn encodes_vector_fixed_size_list_as_pgvector_binary() {
            // pgvector binary layout: big-endian u16 dimension, an unused u16
            // (0), then big-endian IEEE float32s. [1,2,3] ->
            // 00 03 | 00 00 | 3f800000 40000000 40400000.
            let values = Float32Array::from(vec![1.0, 2.0, 3.0]);
            let array: Arc<dyn Array> = Arc::new(
                FixedSizeListArray::try_new(
                    Arc::new(Field::new_list_field(DataType::Float32, true)),
                    3,
                    Arc::new(values),
                    None,
                )
                .unwrap(),
            );

            let arrow_field = vector_arrow_field(true);
            let pg_field = FieldInfo::new(
                "embedding".to_string(),
                None,
                None,
                PgVectorKind::Vector.pg_type(),
                FieldFormat::Binary,
            );

            let mut encoder = BinaryCapture::default();
            encode_value(&mut encoder, &array, 0, &arrow_field, &pg_field).unwrap();
            assert_eq!(
                encoder.encoded,
                vec![
                    0x00, 0x03, // dim = 3
                    0x00, 0x00, // unused
                    0x3f, 0x80, 0x00, 0x00, // 1.0
                    0x40, 0x00, 0x00, 0x00, // 2.0
                    0x40, 0x40, 0x00, 0x00, // 3.0
                ]
            );
        }

        #[test]
        fn encodes_halfvec_list() {
            let array: Arc<dyn Array> =
                Arc::new(ListArray::from_iter_primitive::<Float16Type, _, _>([Some(
                    [1.0, 0.1, -2.0].map(|v| Some(f16::from_f32(v))),
                )]));
            let arrow_field = Field::new("embedding", array.data_type().clone(), true)
                .with_metadata(HashMap::from([(
                    crate::datatypes::PG_VECTOR_KEY.to_string(),
                    PgVectorKind::HalfVec.name().to_string(),
                )]));
            let pg_field = |format| {
                FieldInfo::new(
                    "embedding".to_string(),
                    None,
                    None,
                    PgVectorKind::HalfVec.pg_type(),
                    format,
                )
            };

            let mut encoder = BinaryCapture::default();
            encode_value(
                &mut encoder,
                &array,
                0,
                &arrow_field,
                &pg_field(FieldFormat::Binary),
            )
            .unwrap();
            assert_eq!(
                encoder.encoded,
                vec![
                    0x00, 0x03, // dim = 3
                    0x00, 0x00, // unused
                    0x3c, 0x00, // 1.0
                    0x2e, 0x66, // 0.1, rounded to 0.0999755859375
                    0xc0, 0x00, // -2.0
                ]
            );

            let mut encoder = TextCapture::default();
            encode_value(
                &mut encoder,
                &array,
                0,
                &arrow_field,
                &pg_field(FieldFormat::Text),
            )
            .unwrap();
            assert_eq!(encoder.encoded, "[1,0.099975586,-2]");
        }

        #[test]
        fn encodes_vector_from_all_list_flavors() {
            let values: ArrayRef = Arc::new(Float32Array::from(vec![0.0, 1.0, 2.0, 3.0]));
            let element = Arc::new(Field::new_list_field(DataType::Float32, true));
            let list: ArrayRef = Arc::new(ListArray::new(
                element.clone(),
                OffsetBuffer::new(vec![0, 1, 4].into()),
                values.clone(),
                None,
            ));
            let list_view: ArrayRef = Arc::new(ListViewArray::new(
                element.clone(),
                ScalarBuffer::from(vec![3, 1]),
                ScalarBuffer::from(vec![1, 3]),
                values,
                None,
            ));
            let columns = [
                cast(&list, &DataType::LargeList(element.clone())).unwrap(),
                cast(&list_view, &DataType::LargeListView(element)).unwrap(),
                list,
                list_view,
            ];
            let pg_field = FieldInfo::new(
                "embedding".to_string(),
                None,
                None,
                PgVectorKind::Vector.pg_type(),
                FieldFormat::Text,
            );
            for column in columns {
                let arrow_field = Field::new("embedding", column.data_type().clone(), true);
                let mut encoder = TextCapture::default();
                encode_value(&mut encoder, &column, 1, &arrow_field, &pg_field).unwrap();
                assert_eq!(encoder.encoded, "[1,2,3]");
            }
        }

        #[test]
        fn encodes_null_vector_as_null() {
            // `NullBuffer::from(Vec<bool>)` treats `true` as valid.
            let nulls = NullBuffer::from(vec![false, true]);
            let values = Float32Array::from(vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0]);
            let array: Arc<dyn Array> = Arc::new(
                FixedSizeListArray::try_new(
                    Arc::new(Field::new_list_field(DataType::Float32, true)),
                    3,
                    Arc::new(values),
                    Some(nulls),
                )
                .unwrap(),
            );

            let arrow_field = vector_arrow_field(true);
            let pg_field = FieldInfo::new(
                "embedding".to_string(),
                None,
                None,
                PgVectorKind::Vector.pg_type(),
                FieldFormat::Text,
            );

            // Row 0 is NULL: no value bytes.
            let mut encoder = TextCapture::default();
            encode_value(&mut encoder, &array, 0, &arrow_field, &pg_field).unwrap();
            assert!(encoder.encoded.is_empty(), "NULL must emit no bytes");

            // Row 1 is a valid vector.
            let mut encoder = TextCapture::default();
            encode_value(&mut encoder, &array, 1, &arrow_field, &pg_field).unwrap();
            assert_eq!(encoder.encoded, "[4,5,6]");
        }

        #[test]
        fn plain_fixed_size_list_encodes_as_float4_array() {
            // A non-pgvector fixed-size float list is a plain Postgres array.
            let values = Float32Array::from(vec![1.0, 2.0, 3.0]);
            let array: Arc<dyn Array> = Arc::new(
                FixedSizeListArray::try_new(
                    Arc::new(Field::new_list_field(DataType::Float32, true)),
                    3,
                    Arc::new(values),
                    None,
                )
                .unwrap(),
            );

            let arrow_field = vector_arrow_field(false);
            let pg_field = FieldInfo::new(
                "embedding".to_string(),
                None,
                None,
                Type::FLOAT4_ARRAY,
                FieldFormat::Text,
            );

            let mut encoder = TextCapture::default();
            encode_value(&mut encoder, &array, 0, &arrow_field, &pg_field).unwrap();
            assert_eq!(encoder.encoded, "{1.0,2.0,3.0}");
        }
    }
}
