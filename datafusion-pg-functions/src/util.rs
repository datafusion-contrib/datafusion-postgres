//! Shared UDF helpers used across multiple category modules.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray};
use datafusion::common::Result;
use datafusion::functions::utils::make_scalar_function;
use datafusion::logical_expr::ColumnarValue;

/// Dispatch a `Utf8`, `LargeUtf8`, or `Utf8View` array onto an expression
/// binding `$typed` (which implements `arrow::array::StringArrayType`).
macro_rules! with_string_array {
    ($arr:expr, |$typed:ident| $body:expr) => {
        match $arr.data_type() {
            datafusion::arrow::datatypes::DataType::Utf8 => {
                let $typed = $arr.as_string::<i32>();
                $body
            }
            datafusion::arrow::datatypes::DataType::LargeUtf8 => {
                let $typed = $arr.as_string::<i64>();
                $body
            }
            datafusion::arrow::datatypes::DataType::Utf8View => {
                let $typed = $arr.as_string_view();
                $body
            }
            other => datafusion::common::exec_err!("expected string array, got {other}"),
        }
    };
}
pub(crate) use with_string_array;

/// Apply `f` to every value of the first argument, a string array or scalar
/// (`Utf8`, `LargeUtf8`, or `Utf8View`), collecting the results into an `A`
/// array. All-scalar input gives a scalar.
pub(crate) fn map_utf8<T, A>(
    args: &[ColumnarValue],
    f: impl Fn(Option<&str>) -> Result<Option<T>>,
) -> Result<ColumnarValue>
where
    A: Array + FromIterator<Option<T>> + 'static,
{
    make_scalar_function(
        |arrays: &[ArrayRef]| {
            with_string_array!(arrays[0], |arr| {
                let out: A = arr.iter().map(&f).collect::<Result<_>>()?;
                Ok(Arc::new(out) as ArrayRef)
            })
        },
        vec![],
    )(args)
}

/// Define a public UDF struct `$udf` named `$name`, plus its `$create`
/// constructor (with optional SQL aliases), from its signature, return type
/// and an `invoke: fn(&[ColumnarValue]) -> Result<ColumnarValue>`.
macro_rules! simple_udf {
    (
        $(#[$meta:meta])*
        $udf:ident, $create:ident, $name:literal,
        $(aliases = [$($alias:literal),* $(,)?],)?
        signature = $signature:expr,
        returns = $returns:expr,
        $(return_field = $return_field:expr,)?
        invoke = $invoke:expr $(,)?
    ) => {
        $(#[$meta])*
        #[derive(Debug, PartialEq, Eq, Hash)]
        pub struct $udf {
            signature: datafusion::logical_expr::Signature,
        }

        impl Default for $udf {
            fn default() -> Self {
                Self { signature: $signature }
            }
        }

        impl datafusion::logical_expr::ScalarUDFImpl for $udf {
            fn name(&self) -> &str {
                $name
            }

            fn signature(&self) -> &datafusion::logical_expr::Signature {
                &self.signature
            }

            fn return_type(
                &self,
                _arg_types: &[datafusion::arrow::datatypes::DataType],
            ) -> datafusion::common::Result<datafusion::arrow::datatypes::DataType> {
                Ok($returns)
            }

            $(
                fn return_field_from_args(
                    &self,
                    _args: datafusion::logical_expr::ReturnFieldArgs,
                ) -> datafusion::common::Result<datafusion::arrow::datatypes::FieldRef> {
                    let return_field: fn(&str) -> datafusion::arrow::datatypes::FieldRef =
                        $return_field;
                    Ok(return_field(self.name()))
                }
            )?

            fn invoke_with_args(
                &self,
                args: datafusion::logical_expr::ScalarFunctionArgs,
            ) -> datafusion::common::Result<datafusion::logical_expr::ColumnarValue> {
                let invoke: fn(
                    &[datafusion::logical_expr::ColumnarValue],
                ) -> datafusion::common::Result<datafusion::logical_expr::ColumnarValue> =
                    $invoke;
                invoke(&args.args)
            }
        }

        pub fn $create() -> datafusion::logical_expr::ScalarUDF {
            let udf = datafusion::logical_expr::ScalarUDF::new_from_impl($udf::default());
            $(let udf = udf.with_aliases([$($alias),*]);)?
            udf
        }
    };
}
pub(crate) use simple_udf;
