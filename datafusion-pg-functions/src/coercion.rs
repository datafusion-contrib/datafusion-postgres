//! Argument [`Coercion`]s shared by the UDF signatures of several categories.

#![allow(dead_code, reason = "each helper is unused under some feature sets")]

use datafusion::common::types::{logical_float64, logical_int64, logical_string};
use datafusion::logical_expr::{Coercion, TypeSignatureClass};

/// A string argument of any Arrow string type (`Utf8`, `LargeUtf8` or
/// `Utf8View`), passed to the UDF without a cast.
pub(crate) fn string_arg() -> Coercion {
    Coercion::new_exact(TypeSignatureClass::Native(logical_string()))
}

/// An integer argument of any width, cast to `Int64`.
pub(crate) fn int64_arg() -> Coercion {
    Coercion::new_implicit_native(logical_int64(), vec![TypeSignatureClass::Integer])
}

/// A numeric argument, cast to `Float64`.
pub(crate) fn float64_arg() -> Coercion {
    Coercion::new_implicit_native(logical_float64(), vec![TypeSignatureClass::Numeric])
}
