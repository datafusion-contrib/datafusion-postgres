//! PostgreSQL string functions.
//!
//! This module hosts the string UDFs listed in the "String Functions and
//! Operators" section of [`functions.md`](../functions.md). It is organized
//! as one file per logical group:
//!
//! - [`convert`]: `to_bin(integer)`, `to_oct(integer)` — integer-to-text
//!   base conversion.
//! - [`quote`]: `quote_literal(text)`, `quote_nullable(text)` — SQL quoting.
//! - [`unicode`]: `normalize(text)`, `casefold(text)`, `unicode_assigned(text)`,
//!   `unistr(text)` — Unicode string operations.
//! - [`format`]: `format(fmt, ...)`, `sprintf(fmt, ...)` — text formatting
//!   with `%s` / `%I` / `%L` specifiers.
//! - [`regexp`]: `regexp_substr(...)`, `regexp_split_to_array(...)` — regex
//!   helpers.
//! - [`encoding`]: `pg_client_encoding()`, `to_ascii(text)` — encoding
//!   utilities.
//!
//! Functions that DataFusion already provides with Postgres-compatible
//! semantics (`concat`, `lower`, `upper`, `length`, `replace`, `trim`, ...)
//! are *not* re-registered here.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray};
use datafusion::common::Result;
use datafusion::execution::FunctionRegistry;
use datafusion::functions::utils::make_scalar_function;
use datafusion::logical_expr::ColumnarValue;

pub mod convert;
pub mod encoding;
pub mod format;
pub mod quote;
pub mod regexp;
pub mod unicode;

/// Register every PostgreSQL string UDF provided by this crate against
/// `registry`.
///
/// Returns the number of UDFs that were registered. Functions already
/// provided by DataFusion are not re-registered.
pub fn register(registry: &mut dyn FunctionRegistry) -> usize {
    crate::register_udfs(
        registry,
        [
            // convert
            convert::create_to_bin_udf(),
            convert::create_to_oct_udf(),
            // quote
            quote::create_quote_literal_udf(),
            quote::create_quote_nullable_udf(),
            // unicode
            unicode::create_normalize_udf(),
            unicode::create_casefold_udf(),
            unicode::create_unicode_assigned_udf(),
            unicode::create_unistr_udf(),
            // format (also registers `sprintf` as an alias)
            format::create_format_udf(),
            // regexp
            regexp::create_regexp_substr_udf(),
            regexp::create_regexp_split_to_array_udf(),
            // encoding
            encoding::create_pg_client_encoding_udf(),
            encoding::create_to_ascii_udf(),
        ],
    )
}

/// Apply `f` to every value of the first argument, a `Utf8` array or scalar,
/// collecting the results into an `A` array. All-scalar input gives a scalar.
pub(crate) fn map_utf8<T, A>(
    args: &[ColumnarValue],
    f: impl Fn(Option<&str>) -> Result<Option<T>>,
) -> Result<ColumnarValue>
where
    A: Array + FromIterator<Option<T>> + 'static,
{
    make_scalar_function(
        |arrays: &[ArrayRef]| {
            let out: A = arrays[0]
                .as_string::<i32>()
                .iter()
                .map(&f)
                .collect::<Result<_>>()?;
            Ok(Arc::new(out) as ArrayRef)
        },
        vec![],
    )(args)
}

/// Define a public UDF struct `$udf` named `$name`, plus its `$create`
/// constructor, from its signature, return type and an
/// `invoke: fn(&[ColumnarValue]) -> Result<ColumnarValue>`.
macro_rules! simple_udf {
    (
        $(#[$meta:meta])*
        $udf:ident, $create:ident, $name:literal,
        signature = $signature:expr,
        returns = $returns:expr,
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
            datafusion::logical_expr::ScalarUDF::new_from_impl($udf::default())
        }
    };
}
pub(crate) use simple_udf;
