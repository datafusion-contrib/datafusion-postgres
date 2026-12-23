//! PostgreSQL JSON path extraction functions and operators:
//! `json_extract_path` / `jsonb_extract_path` (`#>`) and
//! `json_extract_path_text` / `jsonb_extract_path_text` (`#>>`).

use std::borrow::Cow;
use std::iter;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, ListArray, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::types::NativeType;
use datafusion::common::{Result, plan_err};
use datafusion::functions::utils::make_scalar_function;
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};

use crate::util::with_string_array;

use super::util::{
    OutputMode, coerce_string_type, eval_lookups, json_array_get, output_mode_return_field,
    parse_pg_text_array,
};

fn extract_path<'a>(
    mut val: &'a serde_json::Value,
    path: &[impl AsRef<str>],
) -> Option<&'a serde_json::Value> {
    for segment in path {
        let key = segment.as_ref();
        match val {
            serde_json::Value::Object(map) => {
                val = map.get(key)?;
            }
            serde_json::Value::Array(arr) => {
                let idx: i64 = key.parse().ok()?;
                val = json_array_get(arr, idx)?;
            }
            _ => return None,
        }
    }
    Some(val)
}

/// The path arguments, in one of the shapes `coerce_types` produces.
enum PathArgs<'a> {
    /// A single PostgreSQL text-array literal such as `'{a,0}'`.
    TextArray(&'a StringArray),
    /// A single SQL array of path segments.
    List(&'a ListArray),
    /// One path segment per argument.
    Variadic(Vec<&'a StringArray>),
}

impl<'a> PathArgs<'a> {
    fn new(arrays: &'a [ArrayRef]) -> Self {
        match arrays {
            [arr] if arr.data_type().is_list() => Self::List(arr.as_list()),
            [arr] => Self::TextArray(arr.as_string()),
            _ => Self::Variadic(arrays.iter().map(|arr| arr.as_string()).collect()),
        }
    }

    /// The path segments of row `i`, or `None` if the path or any segment is
    /// NULL.
    fn segments(&self, i: usize) -> Option<Vec<Cow<'a, str>>> {
        let segment = |arr: &'a StringArray, j: usize| arr.is_valid(j).then(|| arr.value(j).into());
        match self {
            Self::TextArray(arr) => arr.is_valid(i).then(|| {
                parse_pg_text_array(arr.value(i))
                    .into_iter()
                    .map(Cow::Owned)
                    .collect()
            }),
            Self::List(list) => {
                if list.is_null(i) {
                    return None;
                }
                let offsets = list.value_offsets();
                let values = list.values().as_string();
                (offsets[i] as usize..offsets[i + 1] as usize)
                    .map(|j| segment(values, j))
                    .collect()
            }
            Self::Variadic(arrays) => arrays.iter().map(|arr| segment(arr, i)).collect(),
        }
    }
}

fn coerce_to_utf8(dt: &DataType) -> Result<DataType> {
    match NativeType::from(dt) {
        NativeType::String | NativeType::Null => Ok(DataType::Utf8),
        other => plan_err!("expected String argument, got {other}"),
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct JsonExtractPathUDF {
    mode: OutputMode,
    signature: Signature,
}

impl JsonExtractPathUDF {
    pub fn new(mode: OutputMode) -> Self {
        Self {
            mode,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for JsonExtractPathUDF {
    fn name(&self) -> &str {
        match self.mode {
            OutputMode::Json => "json_extract_path",
            OutputMode::Text => "json_extract_path_text",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(output_mode_return_field(self.name(), self.mode))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [doc, path @ ..] = arg_types else {
            return plan_err!("{} requires at least 2 arguments, got 0", self.name());
        };
        if path.is_empty() {
            return plan_err!("{} requires at least 2 arguments, got 1", self.name());
        }
        let doc = coerce_string_type(doc)?;
        if let [list] = path
            && list.is_list()
        {
            let segments = Field::new_list_field(DataType::Utf8, true);
            return Ok(vec![doc, DataType::List(Arc::new(segments))]);
        }
        iter::once(Ok(doc))
            .chain(path.iter().map(coerce_to_utf8))
            .collect()
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let mode = self.mode;
        // Parse a constant path once per batch rather than once per row.
        if let (ColumnarValue::Array(docs), path) = args.args.split_first().expect("coerced")
            && path
                .iter()
                .all(|arg| matches!(arg, ColumnarValue::Scalar(_)))
        {
            let path = ColumnarValue::values_to_arrays(path)?;
            let segments = PathArgs::new(&path).segments(0);
            let out = with_string_array!(docs, |docs| {
                let segments = iter::repeat(segments.as_deref());
                eval_lookups(docs.iter(), segments, mode, |val, path| {
                    extract_path(val, path)
                })
            })?;
            return Ok(ColumnarValue::Array(out));
        }

        make_scalar_function(
            move |arrays: &[ArrayRef]| {
                let path = PathArgs::new(&arrays[1..]);
                with_string_array!(arrays[0], |docs| {
                    let segments = (0..docs.len()).map(|i| path.segments(i));
                    eval_lookups(docs.iter(), segments, mode, |val, path| {
                        extract_path(val, &path)
                    })
                })
            },
            vec![],
        )(&args.args)
    }
}

pub fn create_json_extract_path_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(JsonExtractPathUDF::new(OutputMode::Json))
        .with_aliases(["jsonb_extract_path"])
}

pub fn create_json_extract_path_text_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(JsonExtractPathUDF::new(OutputMode::Text))
        .with_aliases(["jsonb_extract_path_text"])
}
