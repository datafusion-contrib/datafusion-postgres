//! conditional functions.
//!
//! See the corresponding section of `functions.md` for the catalog of
//! PostgreSQL built-ins in this category and their implementation status.

use datafusion::execution::FunctionRegistry;

/// Register every PostgreSQL built-in UDF in the conditional category against
/// `registry`.
///
/// Returns the number of UDFs that were registered.
pub fn register(registry: &mut dyn FunctionRegistry) -> usize {
    crate::register_udfs(registry, [])
}
