//! PostgreSQL `to_json` / `to_jsonb` conversion functions.

use std::str;
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, StringBuilder};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::arrow::json::writer::{EncoderOptions, make_encoder};
use datafusion::common::{Result, exec_datafusion_err};
use datafusion::functions::utils::make_scalar_function;
use datafusion::logical_expr::{ColumnarValue, Signature, Volatility};

fn invoke_to_json(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    make_scalar_function(
        |arrays: &[ArrayRef]| {
            let arr = &arrays[0];
            let field = Arc::new(Field::new("value", arr.data_type().clone(), true));
            let options = EncoderOptions::default().with_explicit_nulls(true);
            let mut encoder = make_encoder(&field, arr.as_ref(), &options)?;
            let mut builder = StringBuilder::with_capacity(arr.len(), arr.len() * 16);
            let mut buf = Vec::new();
            for i in 0..arr.len() {
                if encoder.is_null(i) {
                    builder.append_null();
                } else {
                    buf.clear();
                    encoder.encode(i, &mut buf);
                    let s = str::from_utf8(&buf)
                        .map_err(|e| exec_datafusion_err!("invalid utf-8 in json: {e}"))?;
                    builder.append_value(s);
                }
            }
            Ok(Arc::new(builder.finish()) as ArrayRef)
        },
        vec![],
    )(args)
}

crate::util::simple_udf!(
    ToJsonUDF,
    create_to_json_udf,
    "to_json",
    aliases = ["to_jsonb"],
    signature = Signature::any(1, Volatility::Immutable),
    returns = DataType::Utf8,
    return_field = super::util::json_return_field,
    invoke = invoke_to_json,
);
