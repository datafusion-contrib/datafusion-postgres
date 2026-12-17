#[cfg(not(feature = "datafusion"))]
use arrow::{
    array::{timezone::Tz, *},
    compute::cast,
    datatypes::*,
    temporal_conversions::*,
};
#[cfg(feature = "datafusion")]
use datafusion::arrow::{
    array::{timezone::Tz, *},
    compute::cast,
    datatypes::*,
    temporal_conversions::*,
};

use pg_interval::Interval as PgInterval;
use pgwire::api::Type;
use pgwire::api::results::FieldInfo;
use pgwire::error::{PgWireError, PgWireResult};
use pgwire::types::ToSqlText;
use postgres_types::ToSql;
use rust_decimal::Decimal;

use crate::encoder::{Encoder, PgUuid, decimal_from_i128, decimal_from_i256};
use crate::error::ToSqlError;
use crate::struct_encoder::encode_structs;

/// Encodes the values of a primitive array, each non-null value converted by
/// `convert`.
fn encode_primitives<T: ArrowPrimitiveType, U, E: Encoder>(
    encoder: &mut E,
    arr: &dyn Array,
    pg_field: &FieldInfo,
    convert: impl Fn(T::Native) -> Option<U>,
) -> PgWireResult<()>
where
    Vec<Option<U>>: ToSql + ToSqlText,
{
    let values: Vec<_> = arr
        .as_primitive::<T>()
        .iter()
        .map(|v| v.and_then(&convert))
        .collect();
    encoder.encode_field(&values, pg_field)
}

/// Encodes timestamps as `timestamptz` values in `timezone`, or as
/// `timestamp` values without one.
fn encode_timestamps<T: ArrowTimestampType, E: Encoder>(
    encoder: &mut E,
    arr: &dyn Array,
    timezone: Option<&str>,
    pg_field: &FieldInfo,
) -> PgWireResult<()> {
    let Some(timezone) = timezone else {
        return encode_primitives::<T, _, _>(encoder, arr, pg_field, as_datetime::<T>);
    };
    let tz: Tz = timezone.parse().map_err(ToSqlError::from)?;
    encode_primitives::<T, _, _>(encoder, arr, pg_field, |v| {
        as_datetime_with_timezone::<T>(v, tz).map(|dt| dt.fixed_offset())
    })
}

/// Encodes the elements of a list value as a Postgres array.
pub fn encode_list<T: Encoder>(
    encoder: &mut T,
    arr: ArrayRef,
    pg_field: &FieldInfo,
) -> PgWireResult<()> {
    macro_rules! encode_iter {
        ($array:expr) => {
            encoder.encode_field(&$array.iter().collect::<Vec<_>>(), pg_field)
        };
    }
    macro_rules! encode_primitives {
        ($t:ty, $convert:expr) => {
            encode_primitives::<$t, _, _>(encoder, &arr, pg_field, $convert)
        };
    }
    match arr.data_type() {
        // The element type is unknown (e.g. `ARRAY[NULL]`). Align with
        // PostgreSQL and treat the list as `text[]`, preserving the number of
        // (null) elements so that `ARRAY[NULL]` yields `{NULL}` rather than a
        // SQL NULL.
        DataType::Null => encoder.encode_field(&vec![None::<&str>; arr.len()], pg_field),
        DataType::Boolean => encode_iter!(arr.as_boolean()),
        DataType::Int8 => encode_primitives!(Int8Type, Some),
        DataType::Int16 => encode_primitives!(Int16Type, Some),
        DataType::Int32 => encode_primitives!(Int32Type, Some),
        DataType::Int64 => encode_primitives!(Int64Type, Some),
        // Unsigned integers are widened to the next signed Postgres type.
        DataType::UInt8 => encode_primitives!(UInt8Type, |v| Some(i16::from(v))),
        DataType::UInt16 => encode_primitives!(UInt16Type, |v| Some(i32::from(v))),
        DataType::UInt32 => encode_primitives!(UInt32Type, |v| Some(i64::from(v))),
        DataType::UInt64 => encode_primitives!(UInt64Type, |v| Some(Decimal::from(v))),
        DataType::Float16 => encode_primitives!(Float16Type, |v| Some(v.to_f32())),
        DataType::Float32 => encode_primitives!(Float32Type, Some),
        DataType::Float64 => encode_primitives!(Float64Type, Some),
        DataType::Decimal128(_, s) => {
            let value = arr
                .as_primitive::<Decimal128Type>()
                .iter()
                .map(|v| v.map(|v| decimal_from_i128(v, *s)).transpose())
                .collect::<PgWireResult<Vec<_>>>()?;
            encoder.encode_field(&value, pg_field)
        }
        DataType::Decimal256(_, s) => {
            let value = arr
                .as_primitive::<Decimal256Type>()
                .iter()
                .map(|v| v.map(|v| decimal_from_i256(v, *s)).transpose())
                .collect::<PgWireResult<Vec<_>>>()?;
            encoder.encode_field(&value, pg_field)
        }
        DataType::Utf8 => encode_iter!(arr.as_string::<i32>()),
        DataType::LargeUtf8 => encode_iter!(arr.as_string::<i64>()),
        DataType::Utf8View => encode_iter!(arr.as_string_view()),
        DataType::Binary => encode_iter!(arr.as_binary::<i32>()),
        DataType::LargeBinary => encode_iter!(arr.as_binary::<i64>()),
        DataType::BinaryView => encode_iter!(arr.as_binary_view()),
        DataType::FixedSizeBinary(_) if *pg_field.datatype() == Type::UUID_ARRAY => {
            let value = arr
                .as_fixed_size_binary()
                .iter()
                .map(|v| v.map(PgUuid::from_slice).transpose())
                .collect::<PgWireResult<Vec<_>>>()?;
            encoder.encode_field(&value, pg_field)
        }
        DataType::FixedSizeBinary(_) => encode_iter!(arr.as_fixed_size_binary()),
        DataType::Date32 => {
            encode_primitives!(Date32Type, |v| as_date::<Date32Type>(v.into()))
        }
        DataType::Date64 => encode_primitives!(Date64Type, as_date::<Date64Type>),
        DataType::Time32(TimeUnit::Second) => {
            encode_primitives!(Time32SecondType, |v| as_time::<Time32SecondType>(v.into()))
        }
        DataType::Time32(TimeUnit::Millisecond) => {
            encode_primitives!(Time32MillisecondType, |v| {
                as_time::<Time32MillisecondType>(v.into())
            })
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            encode_primitives!(Time64MicrosecondType, as_time::<Time64MicrosecondType>)
        }
        DataType::Time64(TimeUnit::Nanosecond) => {
            encode_primitives!(Time64NanosecondType, as_time::<Time64NanosecondType>)
        }
        DataType::Timestamp(unit, timezone) => {
            let encode: fn(&mut T, &dyn Array, Option<&str>, &FieldInfo) -> PgWireResult<()> =
                match unit {
                    TimeUnit::Second => encode_timestamps::<TimestampSecondType, T>,
                    TimeUnit::Millisecond => encode_timestamps::<TimestampMillisecondType, T>,
                    TimeUnit::Microsecond => encode_timestamps::<TimestampMicrosecondType, T>,
                    TimeUnit::Nanosecond => encode_timestamps::<TimestampNanosecondType, T>,
                };
            encode(encoder, &arr, timezone.as_deref(), pg_field)
        }
        DataType::Duration(TimeUnit::Second) => {
            encode_primitives!(DurationSecondType, |v| Some(PgInterval::new(
                0,
                0,
                v * 1_000_000
            )))
        }
        DataType::Duration(TimeUnit::Millisecond) => {
            encode_primitives!(DurationMillisecondType, |v| Some(PgInterval::new(
                0,
                0,
                v * 1_000
            )))
        }
        DataType::Duration(TimeUnit::Microsecond) => {
            encode_primitives!(DurationMicrosecondType, |v| Some(PgInterval::new(0, 0, v)))
        }
        DataType::Duration(TimeUnit::Nanosecond) => {
            encode_primitives!(DurationNanosecondType, |v| Some(PgInterval::new(
                0,
                0,
                v / 1_000
            )))
        }
        DataType::Interval(IntervalUnit::YearMonth) => {
            encode_primitives!(IntervalYearMonthType, |v| Some(PgInterval::new(v, 0, 0)))
        }
        DataType::Interval(IntervalUnit::DayTime) => encode_primitives!(IntervalDayTimeType, |v| {
            let (days, millis) = IntervalDayTimeType::to_parts(v);
            Some(PgInterval::new(0, days, i64::from(millis) * 1_000))
        }),
        DataType::Interval(IntervalUnit::MonthDayNano) => {
            encode_primitives!(IntervalMonthDayNanoType, |v| {
                let (months, days, nanos) = IntervalMonthDayNanoType::to_parts(v);
                Some(PgInterval::new(months, days, nanos / 1_000))
            })
        }
        DataType::Struct(arrow_fields) => encode_structs(encoder, &arr, arrow_fields, pg_field),
        DataType::Dictionary(_, value_type) => {
            let values = cast(&arr, value_type).map_err(|e| PgWireError::ApiError(Box::new(e)))?;
            encode_list(encoder, values, pg_field)
        }
        list_type => Err(PgWireError::ApiError(ToSqlError::from(format!(
            "Unsupported List Datatype {list_type} and array {arr:?}"
        )))),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{
        Decimal128Array, Decimal256Array, DictionaryArray, FixedSizeBinaryArray, Float32Array,
        Int8Array, ListArray, ListViewArray, StringArray, TimestampSecondArray,
    };
    use arrow::buffer::{OffsetBuffer, ScalarBuffer};
    use arrow::datatypes::{Field, i256};
    use arrow_schema::extension::{Json, Uuid};
    use chrono::{DateTime, FixedOffset, NaiveDateTime};
    use pgwire::api::results::{DataRowEncoder, FieldFormat};
    use postgres_types::FromSql;

    use super::*;
    use crate::datatypes::field_into_pg_type;
    use crate::encoder::encode_value;

    /// Wraps `values` in a single-row list column with an element field
    /// built by `element`.
    fn list_column(values: ArrayRef, element: impl FnOnce(Field) -> Field) -> ArrayRef {
        let element = element(Field::new_list_field(values.data_type().clone(), true));
        Arc::new(ListArray::new(
            Arc::new(element),
            OffsetBuffer::from_lengths([values.len()]),
            values,
            None,
        ))
    }

    /// The Postgres type of the column and the encoded value of its first row.
    fn encode(column: &ArrayRef, format: FieldFormat) -> PgWireResult<(Type, Vec<u8>)> {
        let field = Arc::new(Field::new("x", column.data_type().clone(), true));
        let pg_type = field_into_pg_type(&field)?;
        let pg_field = FieldInfo::new("x".to_string(), None, None, pg_type.clone(), format);
        let mut encoder = DataRowEncoder::new(Arc::new(vec![pg_field.clone()]));
        encode_value(&mut encoder, column, 0, &field, &pg_field)?;
        // Skips the 4-byte length prefix of the single encoded column.
        Ok((pg_type, encoder.take_row().data[4..].to_vec()))
    }

    /// Encodes the column in binary and decodes it back as a `T` array.
    fn round_trip<T: for<'a> FromSql<'a>>(column: &ArrayRef) -> (Type, Vec<Option<T>>) {
        let (pg_type, bytes) = encode(column, FieldFormat::Binary).unwrap();
        let values = Vec::<Option<T>>::from_sql(&pg_type, &bytes).unwrap();
        (pg_type, values)
    }

    fn encode_text(column: &ArrayRef) -> String {
        String::from_utf8(encode(column, FieldFormat::Text).unwrap().1).unwrap()
    }

    #[test]
    fn float16_elements() {
        let values = Float32Array::from(vec![Some(1.5), None]);
        let values = cast(&values, &DataType::Float16).unwrap();
        assert_eq!(
            round_trip::<f32>(&list_column(values, |f| f)),
            (Type::FLOAT4_ARRAY, vec![Some(1.5), None])
        );
    }

    #[test]
    fn fixed_size_binary_elements() {
        let values = Arc::new(
            FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                [Some([1u8, 2]), None].into_iter(),
                2,
            )
            .unwrap(),
        );
        assert_eq!(
            round_trip::<Vec<u8>>(&list_column(values, |f| f)),
            (Type::BYTEA_ARRAY, vec![Some(vec![1, 2]), None])
        );
    }

    #[test]
    fn uuid_elements() {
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
            round_trip::<uuid::Uuid>(&column),
            (Type::UUID_ARRAY, vec![Some(uuid), None])
        );
        assert_eq!(encode_text(&column), format!("{{{uuid},NULL}}"));
    }

    #[test]
    fn json_elements() {
        let values = Arc::new(StringArray::from(vec![Some(r#"{"a":1}"#), None]));
        let column = list_column(values, |f| f.with_extension_type(Json::default()));
        let (pg_type, bytes) = encode(&column, FieldFormat::Text).unwrap();
        assert_eq!(pg_type, Type::JSON_ARRAY);
        assert_eq!(bytes, br#"{"{\"a\":1}",NULL}"#);
    }

    #[test]
    fn dictionary_elements() {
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
            round_trip::<String>(&column),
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
    fn decimal128_elements_with_negative_scale() {
        let values = Arc::new(
            Decimal128Array::from(vec![Some(12), None])
                .with_precision_and_scale(5, -2)
                .unwrap(),
        );
        assert_eq!(
            round_trip::<Decimal>(&list_column(values, |f| f)),
            (Type::NUMERIC_ARRAY, vec![Some(Decimal::from(1200)), None])
        );
    }

    #[test]
    fn decimal128_elements_with_too_large_scale_fail() {
        let values: ArrayRef = Arc::new(
            Decimal128Array::from(vec![1])
                .with_precision_and_scale(38, 30)
                .unwrap(),
        );
        assert!(encode(&list_column(values, |f| f), FieldFormat::Binary).is_err());
    }

    #[test]
    fn decimal256_elements() {
        let values = Arc::new(
            Decimal256Array::from(vec![Some(i256::from_i128(-12_345)), None])
                .with_precision_and_scale(40, 2)
                .unwrap(),
        );
        assert_eq!(
            round_trip::<Decimal>(&list_column(values, |f| f)),
            (
                Type::NUMERIC_ARRAY,
                vec![Some(Decimal::new(-12_345, 2)), None]
            )
        );
    }

    #[test]
    fn timestamp_elements() {
        let values = Arc::new(TimestampSecondArray::from(vec![Some(1_700_000_000), None]));
        let expected = DateTime::from_timestamp(1_700_000_000, 0).unwrap();
        assert_eq!(
            round_trip::<NaiveDateTime>(&list_column(values, |f| f)),
            (
                Type::TIMESTAMP_ARRAY,
                vec![Some(expected.naive_utc()), None]
            )
        );

        let values = Arc::new(
            TimestampSecondArray::from(vec![Some(1_700_000_000), None]).with_timezone("+01:00"),
        );
        assert_eq!(
            round_trip::<DateTime<FixedOffset>>(&list_column(values, |f| f)),
            (
                Type::TIMESTAMPTZ_ARRAY,
                vec![Some(expected.fixed_offset()), None]
            )
        );
    }

    #[test]
    fn float16_and_decimal256_values() {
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

    #[test]
    fn list_view_column() {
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
}
