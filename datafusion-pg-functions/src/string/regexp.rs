//! PostgreSQL regex-based string functions.
//!
//! * `regexp_substr(text, pattern [, start [, N [, flags [, subexpr]]]])` —
//!   extract the substring matching a regular expression.
//! * `regexp_split_to_array(text, pattern [, flags])` — split a string by a
//!   regular expression pattern and return a `text[]`.
//!
//! <https://www.postgresql.org/docs/current/functions-matching.html>
//!
//! `regexp_matches` (set-returning) and `regexp_split_to_table` are omitted
//! here because they require table-valued function support.
//!
//! ## Postgres compatibility
//!
//! `start` is a 1-based **character** position; it is converted to a byte
//! offset via `char_indices` so multibyte UTF-8 never panics. The `flags`
//! string supports the common Postgres flags (`i`, `c`, `g`, `m`/`n`, `s`,
//! `w`, `p`, `x`). The set-returning `regexp_matches` /
//! `regexp_split_to_table` are out of scope for a `ScalarUDF`.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, ListBuilder, StringBuilder};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{Result, ScalarValue, exec_datafusion_err, exec_err};
use datafusion::functions::utils::make_scalar_function;
use datafusion::logical_expr::{ColumnarValue, Signature, TypeSignature, Volatility};
use regex::Regex;

use super::{scalar_i64, scalar_str, simple_udf};
use crate::coercion::{int64_arg, string_arg};
use crate::util::with_string_array;

/// Build a `Regex` from a pattern string and optional Postgres flag letters.
///
/// Flags are applied in order: `i` enables case-insensitive matching and
/// `c` turns it back off (the default) — so `"ic"` is case-sensitive and
/// `"ci"` is case-insensitive, matching Postgres.
fn build_regex(pattern: &str, flags: &str) -> Result<Regex> {
    let mut pat = String::new();
    let mut case_insensitive = false;
    for f in flags.chars() {
        match f {
            'i' => case_insensitive = true,
            'c' => case_insensitive = false, // case-sensitive; overrides earlier 'i'
            'm' | 'n' => pat.push_str("(?m)"),
            's' => pat.push_str("(?s)"),
            'x' => pat.push_str("(?x)"),
            'g' | 'w' | 'p' => {} // global / ascii-/unicode-wildcard: no regex-crate effect
            _ => return exec_err!("regexp: unsupported flag '{f}'"),
        }
    }
    if case_insensitive {
        pat.push_str("(?i)");
    }
    pat.push_str(pattern);
    Regex::new(&pat).map_err(|e| exec_datafusion_err!("regexp: invalid pattern '{pattern}': {e}"))
}

/// Return the byte offset of the `skip`-th (0-based) char, or `None` if the
/// string has fewer than `skip+1` characters. Always lands on a char boundary.
fn char_offset(text: &str, skip: usize) -> Option<usize> {
    text.char_indices().nth(skip).map(|(b, _)| b)
}

// ---------------------------------------------------------------------------
// regexp_substr(text, pattern [, start [, N [, flags [, subexpr]]]]) → text
// ---------------------------------------------------------------------------

simple_udf!(
    /// PostgreSQL `regexp_substr(text, pattern [, start [, N [, flags [, subexpr]]]])`.
    RegexpSubstrUDF,
    create_regexp_substr_udf,
    "regexp_substr",
    signature = {
        let args = [
            string_arg(),
            string_arg(),
            int64_arg(),
            int64_arg(),
            string_arg(),
            int64_arg(),
        ];
        Signature::one_of(
            (2..=args.len())
                .map(|n| TypeSignature::Coercible(args[..n].to_vec()))
                .collect(),
            Volatility::Immutable,
        )
    },
    returns = DataType::Utf8,
    invoke = regexp_substr,
);

fn regexp_substr(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    let name = "regexp_substr";
    let Some(pattern) = scalar_str(name, args, 1)? else {
        return Ok(ColumnarValue::Scalar(ScalarValue::Utf8(None)));
    };
    let start = scalar_i64(name, args, 2)?.unwrap_or(1);
    let n = scalar_i64(name, args, 3)?.unwrap_or(1);
    let flags = scalar_str(name, args, 4)?.unwrap_or("");
    let subexpr = scalar_i64(name, args, 5)?;
    let re = build_regex(pattern, flags)?;
    make_scalar_function(
        |arrays: &[ArrayRef]| {
            with_string_array!(arrays[0], |arr| {
                let mut out = StringBuilder::with_capacity(arrays[0].len(), 0);
                for text in arr.iter() {
                    out.append_option(
                        text.and_then(|t| regexp_substr_with_regex(t, &re, start, n, subexpr)),
                    );
                }
                Ok(Arc::new(out.finish()) as ArrayRef)
            })
        },
        vec![],
    )(&args[..1])
}

/// Find the Nth match (1-based) of `re` in `text` starting at the 1-based
/// character position `start`. `subexpr` selects a capture group (0 = whole).
fn regexp_substr_with_regex<'a>(
    text: &'a str,
    re: &Regex,
    start: i64,
    n: i64,
    subexpr: Option<i64>,
) -> Option<&'a str> {
    let start = usize::try_from(start.checked_sub(1)?).ok()?;
    let n = usize::try_from(n.checked_sub(1)?).ok()?;
    let off = char_offset(text, start)?; // None => start beyond char length
    let mat = re.find_iter(&text[off..]).nth(n)?;
    match subexpr {
        None | Some(0) => Some(mat.as_str()),
        Some(sub) => re
            .captures(mat.as_str())?
            .get(usize::try_from(sub).ok()?)
            .map(|m| m.as_str()),
    }
}

// ---------------------------------------------------------------------------
// regexp_split_to_array(text, pattern [, flags]) → text[]
// ---------------------------------------------------------------------------

simple_udf!(
    /// PostgreSQL `regexp_split_to_array(text, pattern [, flags])`.
    RegexpSplitToArrayUDF,
    create_regexp_split_to_array_udf,
    "regexp_split_to_array",
    signature = Signature::one_of(
        vec![TypeSignature::String(2), TypeSignature::String(3)],
        Volatility::Immutable,
    ),
    returns = DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
    invoke = regexp_split_to_array,
);

fn regexp_split_to_array(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    let name = "regexp_split_to_array";
    let Some(pattern) = scalar_str(name, args, 1)? else {
        // A NULL of the declared List return type (not untyped Null).
        return Ok(ColumnarValue::Scalar(ScalarValue::new_null_list(
            DataType::Utf8,
            true,
            1,
        )));
    };
    let flags = scalar_str(name, args, 2)?.unwrap_or("");
    let re = build_regex(pattern, flags)?;
    make_scalar_function(
        |arrays: &[ArrayRef]| {
            with_string_array!(arrays[0], |arr| {
                let mut list = ListBuilder::with_capacity(
                    StringBuilder::with_capacity(arrays[0].len(), 0),
                    arrays[0].len(),
                );
                for text in arr.iter() {
                    let Some(text) = text else {
                        list.append_null();
                        continue;
                    };
                    for part in re.split(text) {
                        list.values().append_value(part);
                    }
                    list.append(true);
                }
                Ok(Arc::new(list.finish()) as ArrayRef)
            })
        },
        vec![],
    )(&args[..1])
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::AsArray;
    use datafusion::prelude::SessionContext;

    async fn run_str(ctx: &SessionContext, sql: &str) -> Option<String> {
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        if batches[0].num_rows() == 0 {
            return None;
        }
        let arr = batches[0].column(0).as_string::<i32>();
        if arr.is_null(0) {
            None
        } else {
            Some(arr.value(0).to_string())
        }
    }

    #[tokio::test]
    async fn regexp_substr_basic() {
        let ctx = SessionContext::new();
        ctx.register_udf(create_regexp_substr_udf());
        assert_eq!(
            run_str(&ctx, "SELECT regexp_substr('hello world', 'wor..')").await,
            Some("world".into())
        );
        assert_eq!(
            run_str(&ctx, "SELECT regexp_substr('abc123def', '[0-9]+')").await,
            Some("123".into())
        );
        assert_eq!(
            run_str(&ctx, "SELECT regexp_substr('hello', '[0-9]+')").await,
            None
        );
        assert_eq!(
            run_str(&ctx, "SELECT regexp_substr(CAST(NULL AS TEXT), 'abc')").await,
            None
        );
    }

    #[tokio::test]
    async fn regexp_substr_multibyte_does_not_panic() {
        // Regression: 'start' landing inside a multibyte char must not panic.
        let ctx = SessionContext::new();
        ctx.register_udf(create_regexp_substr_udf());
        // 'café' has 4 chars; start=4 (cast to int) starts at 'é'.
        assert_eq!(
            run_str(&ctx, "SELECT regexp_substr('café', 'é', CAST(4 AS INT))").await,
            Some("é".into())
        );
        // start beyond the last char returns NULL (no panic).
        assert_eq!(
            run_str(&ctx, "SELECT regexp_substr('café', 'x', CAST(5 AS INT))").await,
            None
        );
    }

    #[tokio::test]
    async fn regexp_substr_vectorized_batch() {
        let ctx = SessionContext::new();
        ctx.register_udf(create_regexp_substr_udf());
        let df = ctx
            .sql("SELECT regexp_substr(c, '[0-9]+') FROM (VALUES ('a1b'), ('no digits'), (CAST(NULL AS TEXT))) AS t(c)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let arr = df[0].column(0).as_string::<i32>();
        assert_eq!(arr.value(0), "1");
        assert!(arr.is_null(1));
        assert!(arr.is_null(2));
    }

    #[tokio::test]
    async fn regexp_substr_flag_c_is_case_sensitive() {
        // PG: 'c' = case-sensitive (the default); 'i' = insensitive; 'c' after
        // 'i' overrides it. Regression test for the flag that once mapped to (?i).
        let ctx = SessionContext::new();
        ctx.register_udf(create_regexp_substr_udf());
        // case-sensitive: 'ABC' does NOT match 'abc' -> NULL
        assert_eq!(
            run_str(
                &ctx,
                "SELECT regexp_substr('ABC', 'abc', CAST(1 AS INT), CAST(1 AS INT), 'c')",
            )
            .await,
            None
        );
        // 'i' alone: case-insensitive -> 'ABC'
        assert_eq!(
            run_str(
                &ctx,
                "SELECT regexp_substr('ABC', 'abc', CAST(1 AS INT), CAST(1 AS INT), 'i')",
            )
            .await,
            Some("ABC".into())
        );
        // Last flag wins: 'ic' -> case-sensitive -> NULL
        assert_eq!(
            run_str(
                &ctx,
                "SELECT regexp_substr('ABC', 'abc', CAST(1 AS INT), CAST(1 AS INT), 'ic')",
            )
            .await,
            None
        );
        // Last flag wins: 'ci' -> case-insensitive -> 'ABC'
        assert_eq!(
            run_str(
                &ctx,
                "SELECT regexp_substr('ABC', 'abc', CAST(1 AS INT), CAST(1 AS INT), 'ci')",
            )
            .await,
            Some("ABC".into())
        );
    }

    #[tokio::test]
    async fn regexp_split_to_array_scalar() {
        let ctx = SessionContext::new();
        ctx.register_udf(create_regexp_split_to_array_udf());
        let df = ctx
            .sql("SELECT regexp_split_to_array('a,b,,c', ',')")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let list = df[0].column(0).as_list::<i32>();
        let inner = list.value(0);
        let arr = inner.as_string::<i32>();
        let got: Vec<&str> = (0..arr.len()).map(|i| arr.value(i)).collect();
        assert_eq!(got, vec!["a", "b", "", "c"]);
    }

    #[tokio::test]
    async fn regexp_split_to_array_vectorized_batch() {
        let ctx = SessionContext::new();
        ctx.register_udf(create_regexp_split_to_array_udf());
        let df = ctx
            .sql("SELECT regexp_split_to_array(c, ',') FROM (VALUES ('a,b'), ('x,y,z'), (CAST(NULL AS TEXT))) AS t(c)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let list = df[0].column(0).as_list::<i32>();
        // row 0: [a, b]
        let r0 = list.value(0);
        let arr0 = r0.as_string::<i32>();
        assert_eq!(arr0.len(), 2);
        assert_eq!(arr0.value(0), "a");
        assert_eq!(arr0.value(1), "b");
        // row 1: [x, y, z]
        let r1 = list.value(1);
        let arr1 = r1.as_string::<i32>();
        assert_eq!(arr1.len(), 3);
        assert_eq!(arr1.value(2), "z");
        // row 2: NULL
        assert!(list.is_null(2));
    }
}
