//! PostgreSQL JSON inspection functions: `json_typeof` / `jsonb_typeof` and
//! `json_array_length` / `jsonb_array_length`.

use datafusion::arrow::array::{Int32Array, StringArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{Result, exec_datafusion_err, exec_err};
use datafusion::logical_expr::{ColumnarValue, Signature, Volatility};
use serde::de::IgnoredAny;
use serde_json::error::Category;

use crate::util::map_utf8;

use super::util::{json_syntax_error, parse_json};

/// The `json_typeof` of a document, checked for validity without building it.
fn json_typeof(s: &str) -> Result<&'static str> {
    parse_json::<IgnoredAny>(s)?;
    // A valid document's first non-whitespace byte determines its type.
    Ok(match s.trim_ascii_start().as_bytes()[0] {
        b'{' => "object",
        b'[' => "array",
        b'"' => "string",
        b't' | b'f' => "boolean",
        b'n' => "null",
        _ => "number",
    })
}

fn invoke_json_typeof(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    map_utf8::<&'static str, StringArray>(args, |opt| opt.map(json_typeof).transpose())
}

crate::util::simple_udf!(
    JsonTypeofUDF,
    create_json_typeof_udf,
    "json_typeof",
    aliases = ["jsonb_typeof"],
    signature = Signature::string(1, Volatility::Immutable),
    returns = DataType::Utf8,
    invoke = invoke_json_typeof,
);

/// The `json_array_length` of a document, counting elements without building
/// them: `IgnoredAny` is zero-sized, so the `Vec` never allocates.
fn json_array_length(s: &str) -> Result<i32> {
    let items = match serde_json::from_str::<Vec<IgnoredAny>>(s) {
        Ok(items) => items,
        // A type mismatch is reported at the first byte, before the rest of the
        // document is checked, so only call it a non-array once it is valid.
        Err(e) if e.classify() == Category::Data => {
            parse_json::<IgnoredAny>(s)?;
            return exec_err!("cannot get array length of a non-array");
        }
        Err(e) => return Err(json_syntax_error(e)),
    };
    i32::try_from(items.len())
        .map_err(|_| exec_datafusion_err!("json array length overflows int32"))
}

fn invoke_json_array_length(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    map_utf8::<i32, Int32Array>(args, |opt| opt.map(json_array_length).transpose())
}

crate::util::simple_udf!(
    JsonArrayLengthUDF,
    create_json_array_length_udf,
    "json_array_length",
    aliases = ["jsonb_array_length"],
    signature = Signature::string(1, Volatility::Immutable),
    returns = DataType::Int32,
    invoke = invoke_json_array_length,
);
