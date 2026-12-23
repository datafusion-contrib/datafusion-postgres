//! PostgreSQL built-in functions implemented as DataFusion
//! [`ScalarUDF`]s.
//!
//! The goal of this crate is to provide the largest possible subset of the
//! built-in scalar functions documented in the PostgreSQL reference manual,
//! matching Postgres semantics on top of the Apache DataFusion execution
//! engine. Functions that DataFusion already ships with a Postgres-compatible
//! implementation of are *not* re-implemented here; the
//! [`register_all`](crate::register_all) entrypoint only installs UDFs that
//! DataFusion lacks.
//!
//! See `functions.md` at the crate root for the full catalog of PostgreSQL
//! built-ins, grouped by category, along with the implementation status of
//! each entry.
//!
//! # Cargo features
//!
//! Each PostgreSQL function category lives behind its own Cargo feature so
//! downstream crates can pay only for what they use. The `math` category is
//! enabled by default; pull in additional categories by enabling the matching
//! feature, or enable `full` for everything.
//!
//! ```toml
//! # Just math (the default)
//! datafusion-pg-functions = "0.1"
//!
//! # Math + string
//! datafusion-pg-functions = { version = "0.1", features = ["string"] }
//!
//! # Everything
//! datafusion-pg-functions = { version = "0.1", features = ["full"] }
//! ```
//!
//! Feature names match the PostgreSQL manual's category names. The single
//! naming exception is `math` (the feature) ↔ [`numeric`] (the module
//! directory); every other feature maps 1:1 to a module of the same name.
//!
//! | Feature         | Module            | PostgreSQL category                          |
//! |-----------------|-------------------|----------------------------------------------|
//! | `math`          | [`numeric`]       | Mathematical Functions and Operators         |
//! | `string`        | [`string`]        | String Functions and Operators               |
//! | `binary`        | [`binary`]        | Binary String Functions and Operators        |
//! | `bitstring`     | [`bitstring`]     | Bit String Functions and Operators           |
//! | `conditional`   | [`conditional`]   | Conditional / Comparison / Logical           |
//! | `datetime`      | [`datetime`]      | Date/Time Functions and Operators            |
//! | `crypto`        | [`crypto`]        | Hash / digest helpers                        |
//! | `array`         | [`array`]         | Array Functions and Operators                |
//! | `range`         | [`range`]         | Range / Multirange Functions and Operators   |
//! | `json`          | [`json`]          | JSON / JSONB Functions and Operators         |
//! | `network`       | [`network`]       | Network Address Functions and Operators      |
//! | `text_search`   | [`text_search`]   | Text Search Functions                        |
//! | `uuid`          | [`uuid`]          | UUID Functions                               |
//! | `xml`           | [`xml`]           | XML Functions                                |
//! | `system`        | [`system`]        | System Information / Administration          |
//! | `format`        | [`format`]        | Data Type Formatting Functions               |
//! | `geometric`     | [`geometric`]     | Geometric Functions and Operators            |
//! | `enum_type`     | [`enum_type`]     | Enum Support Functions                       |
//! | `sequence`      | [`sequence`]      | Sequence Manipulation Functions              |
//! | `row`           | [`row`]           | Row / Record Functions                       |
//!
//! # Usage
//!
//! Register every UDF in this crate against a
//! [`SessionContext`](datafusion::prelude::SessionContext):
//!
//! ```no_run
//! use datafusion::prelude::SessionContext;
//! use datafusion_pg_functions::register_all;
//!
//! let mut ctx = SessionContext::new();
//! register_all(&mut ctx);
//! ```
//!
//! To register a single category, call its `register` function directly.
//! For example, with the `math` feature enabled:
//!
//! ```ignore
//! use datafusion::prelude::SessionContext;
//! use datafusion_pg_functions::numeric;
//!
//! let mut ctx = SessionContext::new();
//! numeric::register(&mut ctx);
//! ```

use datafusion::execution::FunctionRegistry;

mod coercion;

#[cfg(any(feature = "string", feature = "json"))]
pub(crate) mod util;

// One module per PostgreSQL function category. Each module is gated by its
// matching Cargo feature (see lib.rs docs / Cargo.toml `[features]`).
#[cfg(feature = "array")]
pub mod array;
#[cfg(feature = "binary")]
pub mod binary;
#[cfg(feature = "bitstring")]
pub mod bitstring;
#[cfg(feature = "conditional")]
pub mod conditional;
#[cfg(feature = "crypto")]
pub mod crypto;
#[cfg(feature = "datetime")]
pub mod datetime;
#[cfg(feature = "enum_type")]
pub mod enum_type;
#[cfg(feature = "format")]
pub mod format;
#[cfg(feature = "geometric")]
pub mod geometric;
#[cfg(feature = "json")]
pub mod json;
#[cfg(feature = "network")]
pub mod network;
#[cfg(feature = "math")]
pub mod numeric;
#[cfg(feature = "range")]
pub mod range;
#[cfg(feature = "row")]
pub mod row;
#[cfg(feature = "sequence")]
pub mod sequence;
#[cfg(feature = "string")]
pub mod string;
#[cfg(feature = "system")]
pub mod system;
#[cfg(feature = "text_search")]
pub mod text_search;
#[cfg(feature = "uuid")]
pub mod uuid;
#[cfg(feature = "xml")]
pub mod xml;

/// Register every PostgreSQL built-in UDF provided by this crate against
/// `registry`, across every category whose Cargo feature is enabled.
///
/// Only functions that DataFusion does not already provide are installed, so
/// calling this on a freshly-created
/// [`SessionContext`](datafusion::prelude::SessionContext) brings the SQL
/// surface area closer to a vanilla PostgreSQL backend for whichever
/// categories are compiled in.
///
/// Returns the number of UDFs that were registered.
pub fn register_all(registry: &mut dyn FunctionRegistry) -> usize {
    let categories: &[fn(&mut dyn FunctionRegistry) -> usize] = &[
        #[cfg(feature = "math")]
        numeric::register,
        #[cfg(feature = "string")]
        string::register,
        #[cfg(feature = "binary")]
        binary::register,
        #[cfg(feature = "bitstring")]
        bitstring::register,
        #[cfg(feature = "conditional")]
        conditional::register,
        #[cfg(feature = "datetime")]
        datetime::register,
        #[cfg(feature = "crypto")]
        crypto::register,
        #[cfg(feature = "array")]
        array::register,
        #[cfg(feature = "range")]
        range::register,
        #[cfg(feature = "json")]
        json::register,
        #[cfg(feature = "network")]
        network::register,
        #[cfg(feature = "text_search")]
        text_search::register,
        #[cfg(feature = "uuid")]
        uuid::register,
        #[cfg(feature = "xml")]
        xml::register,
        #[cfg(feature = "system")]
        system::register,
        #[cfg(feature = "format")]
        format::register,
        #[cfg(feature = "geometric")]
        geometric::register,
        #[cfg(feature = "enum_type")]
        enum_type::register,
        #[cfg(feature = "sequence")]
        sequence::register,
        #[cfg(feature = "row")]
        row::register,
    ];
    categories.iter().map(|register| register(registry)).sum()
}

/// Register `udfs` against `registry`, returning how many were registered.
#[allow(dead_code, reason = "unused when no category feature is enabled")]
pub(crate) fn register_udfs(
    registry: &mut dyn FunctionRegistry,
    udfs: impl IntoIterator<Item = datafusion::logical_expr::ScalarUDF>,
) -> usize {
    let mut count = 0;
    for udf in udfs {
        // `register_udf` replaces same-name functions rather than failing; it
        // only errors for registries that do not support registration, in
        // which case skipping keeps registration best-effort.
        if registry.register_udf(udf.into()).is_ok() {
            count += 1;
        }
    }
    count
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::SessionContext;

    /// `register_all` must succeed against a stock SessionContext, and
    /// register nothing when no category with UDFs is enabled.
    #[test]
    fn register_all_runs_against_fresh_context() {
        let mut ctx = SessionContext::new();
        let n = register_all(&mut ctx);
        if cfg!(any(
            feature = "math",
            feature = "string",
            feature = "datetime",
            feature = "json"
        )) {
            assert!(n > 0, "enabled categories should register UDFs");
        } else {
            assert_eq!(n, 0, "with no UDF category enabled, nothing is registered");
        }
    }
}
