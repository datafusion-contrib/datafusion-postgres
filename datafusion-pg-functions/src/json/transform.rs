//! PostgreSQL JSON transformation functions: `json_strip_nulls` /
//! `jsonb_strip_nulls` and `jsonb_pretty`.

use datafusion::arrow::datatypes::DataType;
use datafusion::common::Result;
use datafusion::logical_expr::{ColumnarValue, Signature, Volatility};

use super::util::map_json_to_utf8;

fn strip_nulls(v: &mut serde_json::Value) {
    match v {
        serde_json::Value::Object(map) => {
            map.retain(|_, v| !v.is_null());
            for v in map.values_mut() {
                strip_nulls(v);
            }
        }
        serde_json::Value::Array(arr) => {
            for v in arr.iter_mut() {
                strip_nulls(v);
            }
        }
        _ => {}
    }
}

fn invoke_json_strip_nulls(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    map_json_to_utf8(args, false, strip_nulls)
}

crate::util::simple_udf!(
    JsonStripNullsUDF,
    create_json_strip_nulls_udf,
    "json_strip_nulls",
    aliases = ["jsonb_strip_nulls"],
    signature = Signature::string(1, Volatility::Immutable),
    returns = DataType::Utf8,
    return_field = super::util::json_return_field,
    invoke = invoke_json_strip_nulls,
);

fn invoke_jsonb_pretty(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    map_json_to_utf8(args, true, |_| {})
}

crate::util::simple_udf!(
    JsonbPrettyUDF,
    create_jsonb_pretty_udf,
    "jsonb_pretty",
    signature = Signature::string(1, Volatility::Immutable),
    returns = DataType::Utf8,
    invoke = invoke_jsonb_pretty,
);
