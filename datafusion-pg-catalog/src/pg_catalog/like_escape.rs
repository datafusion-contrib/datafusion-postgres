//! Normalize PostgreSQL LIKE ... ESCAPE patterns for Arrow's backslash LIKE.
use datafusion::arrow::array::{AsArray, StringBuilder};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{Result, exec_err};
use datafusion::logical_expr::{ColumnarValue, ScalarUDF, Volatility};
use datafusion::prelude::create_udf;
use std::sync::Arc;

fn normalize(pattern: &str, escape: &str) -> Result<String> {
    let mut chars = escape.chars();
    let escape = chars.next();
    if chars.next().is_some() {
        return exec_err!("invalid escape string: expected one character or empty string");
    }
    let mut result = String::with_capacity(pattern.len());
    let mut pattern = pattern.chars();
    while let Some(ch) = pattern.next() {
        let ch = if Some(ch) == escape {
            let Some(next) = pattern.next() else {
                return exec_err!("LIKE pattern must not end with escape character");
            };
            if matches!(next, '%' | '_') {
                result.push('\\');
            }
            next
        } else {
            ch
        };
        if ch == '\\' {
            result.push('\\');
        }
        result.push(ch);
    }
    Ok(result)
}

pub(super) fn udf() -> ScalarUDF {
    create_udf(
        "like_escape",
        vec![DataType::Utf8, DataType::Utf8],
        DataType::Utf8,
        Volatility::Immutable,
        Arc::new(|args| {
            let arrays = ColumnarValue::values_to_arrays(args)?;
            let mut out = StringBuilder::new();
            for (pattern, escape) in arrays[0]
                .as_string::<i32>()
                .iter()
                .zip(arrays[1].as_string::<i32>())
            {
                if let (Some(pattern), Some(escape)) = (pattern, escape) {
                    out.append_value(normalize(pattern, escape)?);
                } else {
                    out.append_null();
                }
            }
            Ok(ColumnarValue::Array(Arc::new(out.finish())))
        }),
    )
}
