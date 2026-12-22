use std::error::Error;
use std::sync::Arc;

#[cfg(not(feature = "datafusion"))]
use arrow::array::{Array, AsArray, StructArray};
use arrow_schema::Fields;
#[cfg(feature = "datafusion")]
use datafusion::arrow::array::{Array, AsArray, StructArray};

use bytes::{BufMut, BytesMut};
use pgwire::api::results::{FieldFormat, FieldInfo};
use pgwire::error::PgWireResult;
use pgwire::types::format::FormatOptions;
use pgwire::types::{QUOTE_CHECK, QUOTE_ESCAPE, ToSqlText};
use postgres_types::{IsNull, ToSql, Type};

use crate::datatypes::field_into_pg_type;
use crate::encoder::{Encoder, encode_value};

/// An already encoded struct value, written as is. In text format, `quote`
/// wraps it in double quotes so it can be an element of a Postgres array.
#[derive(Debug)]
struct BytesWrapper {
    bytes: BytesMut,
    quote: bool,
}

impl ToSql for BytesWrapper {
    fn to_sql(
        &self,
        _ty: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn Error + Send + Sync>> {
        out.put_slice(&self.bytes);
        Ok(IsNull::No)
    }

    fn accepts(_ty: &Type) -> bool {
        true
    }

    postgres_types::to_sql_checked!();
}

impl ToSqlText for BytesWrapper {
    fn to_sql_text(
        &self,
        _ty: &Type,
        out: &mut BytesMut,
        _format_options: &FormatOptions,
    ) -> Result<IsNull, Box<dyn Error + Send + Sync>> {
        if self.quote {
            put_quoted(out, &String::from_utf8_lossy(&self.bytes));
        } else {
            out.put_slice(&self.bytes);
        }
        Ok(IsNull::No)
    }
}

/// Writes `value` as a double-quoted, backslash-escaped composite or array
/// element.
fn put_quoted(out: &mut BytesMut, value: &str) {
    out.put_u8(b'"');
    out.put_slice(QUOTE_ESCAPE.replace_all(value, r#"\$1"#).as_bytes());
    out.put_u8(b'"');
}

/// The result fields of the children of a struct, in the format of its parent.
fn child_fields(arrow_fields: &Fields, parent: &FieldInfo) -> PgWireResult<Vec<FieldInfo>> {
    arrow_fields
        .iter()
        .map(|f| {
            Ok(FieldInfo::new(
                f.name().clone(),
                None,
                None,
                field_into_pg_type(f)?,
                parent.format(),
            )
            .with_format_options(parent.format_options().clone()))
        })
        .collect()
}

/// Encodes the row `idx` of `arr`, which must not be null, as a composite value.
fn encode_struct_row(
    arr: &StructArray,
    idx: usize,
    arrow_fields: &Fields,
    pg_fields: &[FieldInfo],
) -> PgWireResult<BytesMut> {
    let mut row_encoder = StructEncoder::new(arrow_fields.len());
    for ((column, arrow_field), pg_field) in arr.columns().iter().zip(arrow_fields).zip(pg_fields) {
        encode_value(&mut row_encoder, column, idx, arrow_field, pg_field)?;
    }
    Ok(row_encoder.take_row())
}

pub(crate) fn encode_structs<T: Encoder>(
    encoder: &mut T,
    arr: &Arc<dyn Array>,
    arrow_fields: &Fields,
    parent_pg_field_info: &FieldInfo,
) -> PgWireResult<()> {
    let arr = arr.as_struct();
    let quote = parent_pg_field_info.format() == FieldFormat::Text;
    let pg_fields = child_fields(arrow_fields, parent_pg_field_info)?;

    let values = (0..arr.len())
        .map(|row| {
            if arr.is_null(row) {
                return Ok(None);
            }
            let bytes = encode_struct_row(arr, row, arrow_fields, &pg_fields)?;
            Ok(Some(BytesWrapper { bytes, quote }))
        })
        .collect::<PgWireResult<Vec<_>>>()?;
    encoder.encode_field(&values, parent_pg_field_info)
}

pub(crate) fn encode_struct<T: Encoder>(
    encoder: &mut T,
    arr: &Arc<dyn Array>,
    idx: usize,
    arrow_fields: &Fields,
    parent_pg_field_info: &FieldInfo,
) -> PgWireResult<()> {
    let arr = arr.as_struct();
    if arr.is_null(idx) {
        return encoder.encode_field(&None::<&[i8]>, parent_pg_field_info);
    }

    let pg_fields = child_fields(arrow_fields, parent_pg_field_info)?;
    let bytes = encode_struct_row(arr, idx, arrow_fields, &pg_fields)?;
    encoder.encode_field(
        &BytesWrapper {
            bytes,
            quote: false,
        },
        parent_pg_field_info,
    )
}

pub(crate) struct StructEncoder {
    num_cols: usize,
    curr_col: usize,
    row_buffer: BytesMut,
    /// Scratch space for a text field, which must be complete before it can
    /// be decided whether it needs quoting.
    field_buffer: BytesMut,
}

impl StructEncoder {
    pub(crate) fn new(num_cols: usize) -> Self {
        Self {
            num_cols,
            curr_col: 0,
            row_buffer: BytesMut::new(),
            field_buffer: BytesMut::new(),
        }
    }
}

impl Encoder for StructEncoder {
    type Item = BytesMut;

    fn encode_field<T>(&mut self, value: &T, pg_field: &FieldInfo) -> PgWireResult<()>
    where
        T: ToSql + ToSqlText + Sized,
    {
        let datatype = pg_field.datatype();
        let format = pg_field.format();

        if format == FieldFormat::Text {
            if self.curr_col == 0 {
                self.row_buffer.put_slice(b"(");
            }
            self.field_buffer.clear();
            value.to_sql_text(
                datatype,
                &mut self.field_buffer,
                pg_field.format_options().as_ref(),
            )?;
            let encoded_value = String::from_utf8_lossy(&self.field_buffer);
            if QUOTE_CHECK.is_match(&encoded_value) {
                put_quoted(&mut self.row_buffer, &encoded_value);
            } else {
                self.row_buffer.put_slice(&self.field_buffer);
            }
            if self.curr_col == self.num_cols - 1 {
                self.row_buffer.put_slice(b")");
            } else {
                self.row_buffer.put_slice(b",");
            }
        } else {
            if self.curr_col == 0 {
                // Place Number of fields
                self.row_buffer.put_i32(self.num_cols as i32);
            }

            self.row_buffer.put_u32(datatype.oid());
            // remember the position of the 4-byte length field
            let prev_index = self.row_buffer.len();
            // write value length as -1 ahead of time
            self.row_buffer.put_i32(-1);
            let is_null = value.to_sql(datatype, &mut self.row_buffer)?;
            if let IsNull::No = is_null {
                let value_length = self.row_buffer.len() - prev_index - 4;
                let mut length_bytes = &mut self.row_buffer[prev_index..(prev_index + 4)];
                length_bytes.put_i32(value_length as i32);
            }
        }
        self.curr_col += 1;
        Ok(())
    }

    fn take_row(&mut self) -> Self::Item {
        std::mem::take(&mut self.row_buffer)
    }
}
