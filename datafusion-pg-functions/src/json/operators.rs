//! Operator-only JSON UDFs backing `->`, `->>`, `@>`, and `<@` (as `@>` with
//! swapped operands).
//!
//! These are used exclusively by [`super::planner::JsonExprPlanner`] and are
//! intentionally not registered as SQL functions in `FunctionRegistry`.

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, BooleanArray, StringArrayType};
use datafusion::arrow::datatypes::{DataType, FieldRef, Int64Type};
use datafusion::common::Result;
use datafusion::common::types::{NativeType, logical_int64, logical_string};
use datafusion::functions::utils::make_scalar_function;
use datafusion::logical_expr::{
    Coercion, ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl,
    Signature, TypeSignature, TypeSignatureClass, Volatility,
};

use crate::util::with_string_array;

use super::util::{CachedJson, OutputMode, eval_lookups, json_array_get, output_mode_return_field};

// ---------------------------------------------------------------------------
// -> and ->>
// ---------------------------------------------------------------------------

#[derive(Clone, Copy)]
enum JsonKey<'a> {
    Index(i64),
    Field(&'a str),
}

fn lookup_json_key<'a>(
    val: &'a serde_json::Value,
    key: JsonKey<'_>,
) -> Option<&'a serde_json::Value> {
    match (val, key) {
        (serde_json::Value::Array(items), JsonKey::Index(idx)) => json_array_get(items, idx),
        (serde_json::Value::Object(map), JsonKey::Field(field)) => map.get(field),
        _ => None,
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct JsonGetUDF {
    mode: OutputMode,
    signature: Signature,
}

impl JsonGetUDF {
    fn new(mode: OutputMode) -> Self {
        let string_arg = Coercion::new_exact(TypeSignatureClass::Native(logical_string()));
        let int_arg = Coercion::new_implicit(
            TypeSignatureClass::Native(logical_int64()),
            vec![TypeSignatureClass::Integer],
            NativeType::Int64,
        );
        Self {
            mode,
            signature: Signature::one_of(
                vec![
                    TypeSignature::Coercible(vec![string_arg.clone(), int_arg]),
                    TypeSignature::Coercible(vec![string_arg.clone(), string_arg]),
                ],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for JsonGetUDF {
    fn name(&self) -> &str {
        match self.mode {
            OutputMode::Json => "json_get",
            OutputMode::Text => "json_get_text",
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

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let mode = self.mode;
        make_scalar_function(
            move |arrays: &[ArrayRef]| {
                with_string_array!(arrays[0], |docs| match arrays[1].data_type() {
                    DataType::Int64 => {
                        let keys = arrays[1].as_primitive::<Int64Type>().iter();
                        let keys = keys.map(|key| key.map(JsonKey::Index));
                        eval_lookups(docs.iter(), keys, mode, lookup_json_key)
                    }
                    _ => with_string_array!(arrays[1], |keys| {
                        let keys = keys.iter().map(|key| key.map(JsonKey::Field));
                        eval_lookups(docs.iter(), keys, mode, lookup_json_key)
                    }),
                })
            },
            vec![],
        )(&args.args)
    }
}

pub(super) fn create_json_get_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(JsonGetUDF::new(OutputMode::Json))
}

pub(super) fn create_json_get_text_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(JsonGetUDF::new(OutputMode::Text))
}

// ---------------------------------------------------------------------------
// @> and <@
// ---------------------------------------------------------------------------

fn jsonb_contains_val(a: &serde_json::Value, b: &serde_json::Value) -> bool {
    match (a, b) {
        (serde_json::Value::Object(a_obj), serde_json::Value::Object(b_obj)) => {
            b_obj.iter().all(|(k, v)| {
                a_obj
                    .get(k)
                    .is_some_and(|a_val| jsonb_contains_val(a_val, v))
            })
        }
        (serde_json::Value::Array(a_arr), serde_json::Value::Array(b_arr)) => {
            b_arr.iter().all(|b_item| {
                a_arr
                    .iter()
                    .any(|a_item| jsonb_contains_val(a_item, b_item))
            })
        }
        (serde_json::Value::Array(a_arr), b_val) => {
            a_arr.iter().any(|a_item| jsonb_contains_val(a_item, b_val))
        }
        (a_val, b_val) => a_val == b_val,
    }
}

fn eval_contains<'a>(
    left: impl StringArrayType<'a>,
    right: impl StringArrayType<'a>,
) -> Result<ArrayRef> {
    let (mut left_json, mut right_json) = (CachedJson::default(), CachedJson::default());
    let out = left
        .iter()
        .zip(right.iter())
        .map(|(l, r)| {
            let (Some(l), Some(r)) = (l, r) else {
                return Ok(None);
            };
            Ok(Some(jsonb_contains_val(
                left_json.parse(l)?,
                right_json.parse(r)?,
            )))
        })
        .collect::<Result<BooleanArray>>()?;
    Ok(Arc::new(out))
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct JsonbContainsUDF {
    signature: Signature,
}

impl ScalarUDFImpl for JsonbContainsUDF {
    fn name(&self) -> &str {
        "jsonb_contains"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        make_scalar_function(
            |arrays: &[ArrayRef]| {
                with_string_array!(arrays[0], |l| {
                    with_string_array!(arrays[1], |r| eval_contains(l, r))
                })
            },
            vec![],
        )(&args.args)
    }
}

pub(super) fn create_jsonb_contains_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(JsonbContainsUDF {
        signature: Signature::string(2, Volatility::Immutable),
    })
}
