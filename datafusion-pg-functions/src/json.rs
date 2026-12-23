//! PostgreSQL JSON / JSONB functions and operators.
//!
//! Reference: <https://www.postgresql.org/docs/current/functions-json.html>.
//! See the corresponding section of [`functions.md`](../functions.md) for the
//! catalog of PostgreSQL built-ins in this category.
//!
//! DataFusion does not have dedicated `json` or `jsonb` Arrow types, so JSON
//! values are carried as UTF-8 text (`DataType::Utf8`). Consequently, `json_*`
//! and `jsonb_*` counterparts share implementations via SQL aliases.
//!
//! Calling [`register`] installs the documented PostgreSQL SQL functions and
//! [`JsonExprPlanner`] on the given [`FunctionRegistry`]. Operator-only
//! implementations (`->`, `->>`, `@>`, `<@`) are held directly by the planner
//! and are not registered as SQL functions.

use datafusion::execution::FunctionRegistry;
use std::sync::Arc;

pub mod extract_path;
pub mod inspect;
mod operators;
pub mod planner;
pub mod to_json;
pub mod transform;
mod util;

pub use planner::JsonExprPlanner;
pub use util::OutputMode;

/// Register every PostgreSQL built-in JSON SQL function and [`JsonExprPlanner`]
/// against `registry`.
///
/// Operator-only backing UDFs (`->`, `->>`, `@>`, `<@`) are embedded in
/// [`JsonExprPlanner`] and are not registered as callable SQL functions.
///
/// Returns the number of UDFs that were registered.
pub fn register(registry: &mut dyn FunctionRegistry) -> usize {
    let _ = registry.register_expr_planner(Arc::new(JsonExprPlanner::new()));
    crate::register_udfs(
        registry,
        [
            inspect::create_json_typeof_udf(),
            inspect::create_json_array_length_udf(),
            extract_path::create_json_extract_path_udf(),
            extract_path::create_json_extract_path_text_udf(),
            transform::create_json_strip_nulls_udf(),
            transform::create_jsonb_pretty_udf(),
            to_json::create_to_json_udf(),
        ],
    )
}
