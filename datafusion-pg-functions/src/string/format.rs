//! PostgreSQL `format(fmt, ...)` and `sprintf(fmt, ...)` — text formatting.
//!
//! <https://www.postgresql.org/docs/current/functions-string.html>
//!
//! ## Postgres compatibility
//!
//! Implements `format()`'s grammar as of PostgreSQL 18, verified against a
//! live 18.4 server: `format(formatstr text [, VARIADIC "any"])` with
//! specifiers
//!
//! * `%[position][flags][width]s` — format the argument as a simple string
//!   (NULL → empty).
//! * `%[position][flags][width]I` — format the argument as an SQL identifier
//!   (double-quoted unless bare; reserved words are not checked — see below).
//! * `%[position][flags][width]L` — format the argument as an SQL literal
//!   (`quote_nullable`).
//! * `%%` — a literal `%`.
//!
//! `[position]` is `N$` (1-based argument index; when omitted the next
//! automatic argument is consumed). `[flags]` is `-` (left-justify).
//! `[width]` is either digits (a leading `0` is part of the number — there is
//! no zero-fill flag) or `*`, which consumes the next automatic argument as
//! the width (negative width left-justifies, as in C `printf`).
//!
//! `sprintf` is an alias of `format` (it appears upstream after PG 18; the
//! catalog lists it as 🚧 there, so exposing it early is harmless).

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

/// Render `s` as an SQL identifier, double-quoting when it is not already a
/// bare identifier (lowercase ASCII letters/digits/underscore, not starting
/// with a digit). Mirrors the common case of Postgres' `quote_ident` — the
/// reserved-word check is not implemented (see the module docs).
fn pg_quote_ident(s: &str) -> String {
    let is_bare = !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        && !s.bytes().next().unwrap().is_ascii_digit();
    if is_bare {
        s.to_string()
    } else {
        format!("\"{}\"", s.replace('"', "\"\""))
    }
}

/// Render `s` as a single-quoted SQL literal, doubling single quotes.
/// (Backslashes are left as-is — standard_conforming_strings = on.)
fn pg_quote_literal_value(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('\'');
    for ch in s.chars() {
        if ch == '\'' {
            out.push_str("''");
        } else {
            out.push(ch);
        }
    }
    out.push('\'');
    out
}

fn format_spec(spec: char, val: Option<&str>) -> Result<String> {
    match spec {
        's' => Ok(val.unwrap_or("").to_string()),
        'I' => Ok(pg_quote_ident(val.unwrap_or(""))),
        'L' => match val {
            Some(s) => Ok(pg_quote_literal_value(s)),
            None => Ok("NULL".to_string()),
        },
        other => Err(DataFusionError::Execution(format!(
            "format: unrecognized format specifier '%{other}' \
             (Postgres allows only %s, %I, %L)"
        ))),
    }
}

fn pg_format(fmt: &str, args: &[Option<&str>]) -> Result<String> {
    let mut out = String::with_capacity(fmt.len() * 2);
    let mut chars = fmt.chars().peekable();
    let mut auto_idx: usize = 0;

    // Consume the next automatic argument (for values and `*` widths).
    macro_rules! next_auto {
        () => {{
            let i = auto_idx;
            auto_idx += 1;
            args.get(i).copied()
        }};
    }

    while let Some(ch) = chars.next() {
        if ch != '%' {
            out.push(ch);
            continue;
        }
        // %% -> literal %
        if chars.peek() == Some(&'%') {
            chars.next();
            out.push('%');
            continue;
        }

        // Optional positional index: digits followed by '$'. Digits not
        // followed by '$' are a width specifier.
        let mut pos_idx: Option<usize> = None;
        let mut digit_buf = String::new();
        while let Some(&c) = chars.peek() {
            if c.is_ascii_digit() {
                digit_buf.push(c);
                chars.next();
            } else {
                break;
            }
        }
        if !digit_buf.is_empty() && chars.peek() == Some(&'$') {
            chars.next();
            let n: usize = digit_buf.parse().map_err(|_| {
                DataFusionError::Execution(format!(
                    "format: invalid positional index '{digit_buf}'"
                ))
            })?;
            if n == 0 {
                return Err(DataFusionError::Execution(
                    "format: positional index must be >= 1".into(),
                ));
            }
            pos_idx = Some(n - 1);
            digit_buf.clear();
        }

        // Flags: '-' (left-justify); repeated '-' is allowed.
        let mut left_align = false;
        while chars.peek() == Some(&'-') {
            chars.next();
            left_align = true;
        }

        // Width: the digits gathered above, fresh digits, or '*'.
        let mut width: Option<usize> = None;
        if !digit_buf.is_empty() {
            width = Some(digit_buf.parse().unwrap_or(0));
        } else {
            let mut w = String::new();
            while let Some(&c) = chars.peek() {
                if c.is_ascii_digit() {
                    w.push(c);
                    chars.next();
                } else {
                    break;
                }
            }
            if !w.is_empty() {
                width = Some(w.parse().unwrap_or(0));
            } else if chars.peek() == Some(&'*') {
                chars.next();
                let warg = next_auto!().ok_or_else(|| {
                    DataFusionError::Execution("format: '*' width requires an argument".into())
                })?;
                let wv = warg.ok_or_else(|| {
                    DataFusionError::Execution("format: '*' width argument must not be NULL".into())
                })?;
                let wn: i64 = wv.parse().map_err(|_| {
                    DataFusionError::Execution(format!(
                        "format: '*' width must be an integer, got {wv:?}"
                    ))
                })?;
                if wn < 0 {
                    left_align = true;
                    width = Some(wn.unsigned_abs() as usize);
                } else {
                    width = Some(wn as usize);
                }
            }
        }

        let spec = chars.next().ok_or_else(|| {
            DataFusionError::Execution("format: incomplete format specifier".into())
        })?;
        let arg_i = pos_idx.unwrap_or_else(|| {
            let i = auto_idx;
            auto_idx += 1;
            i
        });
        let val = args.get(arg_i).ok_or_else(|| {
            DataFusionError::Execution(format!(
                "format: too few arguments (need at least {}, got {})",
                arg_i + 1,
                args.len()
            ))
        })?;
        let formatted = format_spec(spec, *val)?;
        match width {
            Some(w) if w > formatted.chars().count() => {
                let pad = w - formatted.chars().count();
                if left_align {
                    out.push_str(&formatted);
                    for _ in 0..pad {
                        out.push(' ');
                    }
                } else {
                    for _ in 0..pad {
                        out.push(' ');
                    }
                    out.push_str(&formatted);
                }
            }
            _ => out.push_str(&formatted),
        }
    }
    Ok(out)
}

/// `a` as a Utf8 array. Non-text values are rendered with `ScalarValue`'s
/// `Display`, not arrow's `cast`, which would print the float 1.0 as `1.0`
/// where Postgres prints `1`.
fn to_text_array(a: &ArrayRef) -> Result<ArrayRef> {
    if matches!(
        a.data_type(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null
    ) {
        return Ok(cast(a, &DataType::Utf8)?);
    }
    let texts = (0..a.len())
        .map(|i| {
            let s = ScalarValue::try_from_array(a, i)?;
            Ok((!s.is_null()).then(|| s.to_string()))
        })
        .collect::<Result<StringArray>>()?;
    Ok(Arc::new(texts))
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct FormatUDF {
    signature: Signature,
}

impl Default for FormatUDF {
    fn default() -> Self {
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for FormatUDF {
    fn name(&self) -> &str {
        "format"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        let Some(fmt_type) = arg_types.first() else {
            return Err(DataFusionError::Plan(
                "format: requires at least a format string argument".into(),
            ));
        };
        if !matches!(
            fmt_type,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null
        ) {
            return Err(DataFusionError::Plan(format!(
                "format: first argument must be a text format string, got {fmt_type}"
            )));
        }
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let all_scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let texts = ColumnarValue::values_to_arrays(&args.args)?
            .iter()
            .map(to_text_array)
            .collect::<Result<Vec<_>>>()?;
        let texts: Vec<&StringArray> = texts.iter().map(|t| t.as_string::<i32>()).collect();
        let mut row_args = Vec::with_capacity(texts.len() - 1);
        let result = (0..texts[0].len())
            .map(|i| {
                // A NULL format string yields NULL, as in Postgres.
                if texts[0].is_null(i) {
                    return Ok(None);
                }
                row_args.clear();
                row_args.extend(texts[1..].iter().map(|t| t.is_valid(i).then(|| t.value(i))));
                pg_format(texts[0].value(i), &row_args).map(Some)
            })
            .collect::<Result<StringArray>>()?;
        if all_scalar {
            ScalarValue::try_from_array(&result, 0).map(ColumnarValue::Scalar)
        } else {
            Ok(ColumnarValue::Array(Arc::new(result)))
        }
    }
}

pub fn create_format_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(FormatUDF::default()).with_aliases(["sprintf"])
}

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
        let arr = batches[0].column(0).as_string::<i32>();
        if arr.is_null(0) {
            None
        } else {
            Some(arr.value(0).to_string())
        }
    }

    #[tokio::test]
    async fn format_basic_and_positional() {
        let ctx = SessionContext::new();
        ctx.register_udf(create_format_udf());
        assert_eq!(
            run_str(&ctx, "SELECT format('Hello, %s!', 'world')").await,
            Some("Hello, world!".into())
        );
        assert_eq!(
            run_str(&ctx, "SELECT format('%2$s %1$s', 'a', 'b')").await,
            Some("b a".into())
        );
        assert_eq!(
            run_str(&ctx, "SELECT format('100%%')").await,
            Some("100%".into())
        );
        assert_eq!(
            run_str(&ctx, "SELECT format('table %I', 'my table')").await,
            Some("table \"my table\"".into())
        );
        assert_eq!(
            run_str(&ctx, "SELECT format('val %L', 'it''s')").await,
            Some("val 'it''s'".into())
        );
    }

    /// Width/flag/'*' behavior verified against PostgreSQL 18.4.
    #[tokio::test]
    async fn format_width_flags_star() {
        let ctx = SessionContext::new();
        ctx.register_udf(create_format_udf());
        // Right-aligned width 10; a leading 0 is part of the width, not a flag.
        assert_eq!(
            run_str(&ctx, "SELECT format('[%10s]', 'x')").await,
            Some("[         x]".into())
        );
        assert_eq!(
            run_str(&ctx, "SELECT format('[%010s]', 'x')").await,
            Some("[         x]".into())
        );
        // Left-justify with '-'.
        assert_eq!(
            run_str(&ctx, "SELECT format('[%-10s]', 'x')").await,
            Some("[x         ]".into())
        );
        // Dynamic width with '*'.
        assert_eq!(
            run_str(&ctx, "SELECT format('[%*s]', 5, 'x')").await,
            Some("[    x]".into())
        );
        // Position + width.
        assert_eq!(
            run_str(&ctx, "SELECT format('[%1$10s]', 'x')").await,
            Some("[         x]".into())
        );
        // Width applies to %I after quoting.
        assert_eq!(
            run_str(&ctx, "SELECT format('[%10I]', 'tbl')").await,
            Some("[       tbl]".into())
        );
        // Width applies to %L after quoting.
        assert_eq!(
            run_str(&ctx, "SELECT format('[%5L]', 'ab')").await,
            Some("[ 'ab']".into())
        );
        // Overlong values are not truncated.
        assert_eq!(
            run_str(&ctx, "SELECT format('[%2s]','abc')").await,
            Some("[abc]".into())
        );
    }

    #[tokio::test]
    async fn format_rejects_unknown_specifier() {
        let ctx = SessionContext::new();
        ctx.register_udf(create_format_udf());
        let res = ctx
            .sql("SELECT format('%d', 1)")
            .await
            .unwrap()
            .collect()
            .await;
        assert!(res.is_err(), "%d should be rejected (only %s, %I, %L)");
    }

    #[tokio::test]
    async fn sprintf_alias() {
        let ctx = SessionContext::new();
        ctx.register_udf(create_format_udf());
        assert_eq!(
            run_str(&ctx, "SELECT sprintf('Hello, %s!', 'world')").await,
            Some("Hello, world!".into())
        );
    }
}
