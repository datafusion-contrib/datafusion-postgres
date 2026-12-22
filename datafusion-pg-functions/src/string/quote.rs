//! PostgreSQL `quote_literal(text)` and `quote_nullable(text)`.
//!
//! <https://www.postgresql.org/docs/current/functions-string.html>
//!
//! ## Postgres compatibility
//!
//! Both functions render their argument as an SQL string literal, doubling
//! embedded single quotes. When the value contains a backslash, Postgres
//! emits the `E'...'` escape-string form with **both** single quotes and
//! backslashes doubled (verified on PostgreSQL 18 with the default
//! `standard_conforming_strings = on`): `quote_literal('a\b')` → `E'a\\b'`.
//! Values without backslashes get the plain `'...'` form.
//!
//! `quote_nullable` differs from `quote_literal` only on `NULL` input: it
//! returns the unquoted string `NULL` rather than a null value.

use datafusion::arrow::array::StringArray;
use datafusion::arrow::datatypes::DataType;
use datafusion::logical_expr::{Signature, Volatility};

use super::{map_utf8, simple_udf};

/// Render `s` as an SQL literal. If `s` contains a backslash, Postgres emits
/// the `E'...'` form with single quotes and backslashes doubled; otherwise
/// the plain `'...'` form with single quotes doubled.
/// (Both behaviors verified against PostgreSQL 18.)
pub(crate) fn pg_quote_literal(s: &str) -> String {
    let quotes_doubled = s.replace('\'', "''");
    if s.contains('\\') {
        format!("E'{}'", quotes_doubled.replace('\\', "\\\\"))
    } else {
        format!("'{quotes_doubled}'")
    }
}

simple_udf!(
    /// PostgreSQL `quote_literal(text)`.
    QuoteLiteralUDF,
    create_quote_literal_udf,
    "quote_literal",
    signature = Signature::exact(vec![DataType::Utf8], Volatility::Immutable),
    returns = DataType::Utf8,
    invoke = |args| map_utf8::<_, StringArray>(args, |v| Ok(v.map(pg_quote_literal))),
);

simple_udf!(
    /// PostgreSQL `quote_nullable(text)`.
    QuoteNullableUDF,
    create_quote_nullable_udf,
    "quote_nullable",
    signature = Signature::exact(vec![DataType::Utf8], Volatility::Immutable),
    returns = DataType::Utf8,
    invoke = |args| {
        map_utf8::<_, StringArray>(args, |v| {
            Ok(Some(v.map_or_else(|| "NULL".to_string(), pg_quote_literal)))
        })
    },
);

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Array, AsArray};
    use datafusion::prelude::SessionContext;

    async fn run_str(ctx: &SessionContext, sql: &str) -> Option<String> {
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        if batches[0].num_rows() == 0 {
            return None;
        }
        let col = batches[0].column(0);
        let arr = col.as_string::<i32>();
        if arr.is_null(0) {
            None
        } else {
            Some(arr.value(0).to_string())
        }
    }

    #[tokio::test]
    async fn quote_literal_basics() {
        // Expectations verified against PostgreSQL 18.4.
        let ctx = SessionContext::new();
        ctx.register_udf(create_quote_literal_udf());

        assert_eq!(
            run_str(&ctx, "SELECT quote_literal('hello')").await,
            Some("'hello'".into())
        );
        // Embedded single quote doubled; no backslash -> plain form.
        assert_eq!(
            run_str(&ctx, "SELECT quote_literal('a''b')").await,
            Some("'a''b'".into())
        );
        // Backslash present -> E'...' form with quotes AND backslashes doubled.
        assert_eq!(
            run_str(&ctx, "SELECT quote_literal('a''b\\c')").await,
            Some("E'a''b\\\\c'".into())
        );
        assert_eq!(
            run_str(&ctx, "SELECT quote_literal('plain\\slash')").await,
            Some("E'plain\\\\slash'".into())
        );
        assert_eq!(
            run_str(&ctx, "SELECT quote_literal(CAST(NULL AS TEXT))").await,
            None
        );
    }

    #[tokio::test]
    async fn quote_nullable_null_is_string_null() {
        let ctx = SessionContext::new();
        ctx.register_udf(create_quote_nullable_udf());

        assert_eq!(
            run_str(&ctx, "SELECT quote_nullable('hello')").await,
            Some("'hello'".into())
        );
        // NULL input -> the literal string "NULL", not a null value.
        assert_eq!(
            run_str(&ctx, "SELECT quote_nullable(CAST(NULL AS TEXT))").await,
            Some("NULL".into())
        );
        // Backslash -> E'' form, same rule as quote_literal.
        assert_eq!(
            run_str(&ctx, "SELECT quote_nullable('a\\b')").await,
            Some("E'a\\\\b'".into())
        );
    }

    #[tokio::test]
    async fn quote_nullable_vectorized_batch() {
        let ctx = SessionContext::new();
        ctx.register_udf(create_quote_nullable_udf());
        let df = ctx
            .sql("SELECT quote_nullable(c) FROM (VALUES ('a'), (CAST(NULL AS TEXT))) AS t(c)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let arr = df[0].column(0).as_string::<i32>();
        assert_eq!(arr.value(0), "'a'");
        assert_eq!(arr.value(1), "NULL");
    }
}
