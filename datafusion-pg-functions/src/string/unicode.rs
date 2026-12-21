//! PostgreSQL Unicode string functions:
//!
//! * `normalize(text [, form])` — Unicode normalization (NFC, NFD, NFKC, NFKD).
//! * `casefold(text)` — Unicode full case folding.
//! * `unicode_assigned(text)` — `true` iff every character is an *assigned*
//!   Unicode codepoint (General_Category ≠ Cn).
//! * `unistr(text)` — decode `\uXXXX` / `\UXXXXXXXX` / `\+XXXXXX` escapes.
//!
//! <https://www.postgresql.org/docs/current/functions-string.html>
//!
//! ## Postgres compatibility
//!
//! `casefold` applies **simple, per-character Unicode lowercasing** —
//! verified against PostgreSQL 18: `casefold('ß')` → `'ß'` (Postgres does
//! NOT expand to `ss`), `casefold('İ')` → `'i'` (no combining dot — the
//! UnicodeData *simple* mapping), and final sigma is not context-sensitive
//! (`casefold('ΟΔΟΣ')` → `'οδοσ'`). This matches Postgres exactly; it is
//! neither full case folding nor Rust's `to_lowercase` (which expands `İ`).
//!
//! `unicode_assigned` reports whether every codepoint has a non-`Cn` general
//! category, looked up via the ICU4X property tables — so Private-Use-Area
//! characters (category `Co`, assigned) correctly return `true`, and reserved
//! codepoints (e.g. U+0378, category `Cn`) correctly return `false`.

use datafusion::arrow::array::{BooleanArray, StringArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{DataFusionError, Result, ScalarValue, exec_err};
use datafusion::logical_expr::{ColumnarValue, Signature, TypeSignature, Volatility};
use icu_casemap::CaseMapper;
use icu_properties::CodePointMapData;
use icu_properties::props::GeneralCategory;
use unicode_normalization::UnicodeNormalization;

use super::{map_utf8, simple_udf};

// ---------------------------------------------------------------------------
// normalize(text [, form]) → text
// ---------------------------------------------------------------------------

/// The normalizer for a PostgreSQL normalization form name, if valid.
fn normalizer(form: &str) -> Option<fn(&str) -> String> {
    match form.to_uppercase().as_str() {
        "NFC" => Some(|s| s.nfc().collect()),
        "NFD" => Some(|s| s.nfd().collect()),
        "NFKC" => Some(|s| s.nfkc().collect()),
        "NFKD" => Some(|s| s.nfkd().collect()),
        _ => None,
    }
}

fn normalize(args: &[ColumnarValue]) -> Result<ColumnarValue> {
    let form = match args.get(1) {
        Some(ColumnarValue::Scalar(ScalarValue::Utf8(Some(f)))) => f.as_str(),
        _ => "NFC",
    };
    let normalize = normalizer(form);
    map_utf8::<_, StringArray>(&args[..1], |v| {
        let Some(s) = v else { return Ok(None) };
        let Some(normalize) = normalize else {
            return exec_err!(
                "normalize: unsupported normalization form '{form}'. \
                 Must be one of NFC, NFD, NFKC, NFKD."
            );
        };
        Ok(Some(normalize(s)))
    })
}

simple_udf!(
    /// PostgreSQL `normalize(text [, form])`.
    NormalizeUDF,
    create_normalize_udf,
    "normalize",
    signature = Signature::one_of(
        vec![
            TypeSignature::Exact(vec![DataType::Utf8]),
            TypeSignature::Exact(vec![DataType::Utf8, DataType::Utf8]),
        ],
        Volatility::Immutable,
    ),
    returns = DataType::Utf8,
    invoke = normalize,
);

// ---------------------------------------------------------------------------
// casefold(text) → text — full Unicode case folding
// ---------------------------------------------------------------------------

/// Apply Postgres' `casefold`: simple, per-character Unicode lowercasing via
/// the ICU4X `CaseMapper::simple_lowercase` — verified equal to PostgreSQL
/// 18's `casefold()`/`lower()` on every tested character, including `ß`→`ß`,
/// `İ`→`i`, `ẞ`→`ß`, and non-contextual final sigma.
fn casefold_str(s: &str) -> String {
    let cm = CaseMapper::new();
    s.chars().map(|c| cm.simple_lowercase(c)).collect()
}

simple_udf!(
    /// PostgreSQL `casefold(text)`.
    CasefoldUDF,
    create_casefold_udf,
    "casefold",
    signature = Signature::exact(vec![DataType::Utf8], Volatility::Immutable),
    returns = DataType::Utf8,
    invoke = |args| map_utf8::<_, StringArray>(args, |v| Ok(v.map(casefold_str))),
);

// ---------------------------------------------------------------------------
// unicode_assigned(text) → boolean
// ---------------------------------------------------------------------------

/// True iff every character's Unicode General_Category is not `Cn`
/// (Unassigned). Resolved via the ICU4X compiled property table.
fn is_unicode_assigned(s: &str) -> bool {
    // `new()` returns a cheap borrowed handle to static compiled data.
    let gc = CodePointMapData::<GeneralCategory>::new();
    s.chars()
        .all(|ch| gc.get(ch) != GeneralCategory::Unassigned)
}

simple_udf!(
    /// PostgreSQL `unicode_assigned(text)`.
    UnicodeAssignedUDF,
    create_unicode_assigned_udf,
    "unicode_assigned",
    signature = Signature::exact(vec![DataType::Utf8], Volatility::Immutable),
    returns = DataType::Boolean,
    invoke = |args| map_utf8::<_, BooleanArray>(args, |v| Ok(v.map(is_unicode_assigned))),
);

// ---------------------------------------------------------------------------
// unistr(text) → text
// ---------------------------------------------------------------------------

/// Decode Postgres' Unicode escapes: `\XXXX` (bare, exactly 4 hex digits),
/// `\uXXXX`, `\+XXXXXX` (exactly 6), and `\UXXXXXXXX` (exactly 8).
/// Verified against PostgreSQL 18: any other backslash sequence — including
/// `\n`, `\\` and short `\+` forms — is an error, not a pass-through.
fn decode_unistr(s: &str) -> Result<String> {
    fn push_codepoint(out: &mut String, cp: u32) -> Result<()> {
        let c = char::from_u32(cp).ok_or_else(|| {
            DataFusionError::Execution(format!("unistr: invalid Unicode codepoint U+{cp:04X}"))
        })?;
        out.push(c);
        Ok(())
    }

    /// Consume exactly `n` hex digits from `chars` onto `acc`; error if fewer.
    /// At most 8 digits are read, so the result fits in a `u32`.
    fn take_hex<I: Iterator<Item = char>>(chars: &mut I, n: usize, mut acc: u32) -> Result<u32> {
        for i in 0..n {
            let next = chars.next();
            let Some(d) = next.and_then(|c| c.to_digit(16)) else {
                return exec_err!(
                    "unistr: invalid Unicode escape (expected {n} hex digits, \
                     got {i} digits then {next:?}); escapes must be \\XXXX, \
                     \\+XXXXXX, \\uXXXX, or \\UXXXXXXXX"
                );
            };
            acc = acc * 16 + d;
        }
        Ok(acc)
    }

    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            out.push(ch);
            continue;
        }
        match chars.next() {
            Some('u') => push_codepoint(&mut out, take_hex(&mut chars, 4, 0)?)?,
            Some('U') => push_codepoint(&mut out, take_hex(&mut chars, 8, 0)?)?,
            Some('+') => push_codepoint(&mut out, take_hex(&mut chars, 6, 0)?)?,
            Some(c) if c.is_ascii_hexdigit() => {
                // Bare \XXXX form: the digit just read is the first of four.
                let first = c.to_digit(16).unwrap_or_default();
                push_codepoint(&mut out, take_hex(&mut chars, 3, first)?)?;
            }
            other => {
                return Err(DataFusionError::Execution(format!(
                    "unistr: invalid Unicode escape \\{other:?}; escapes must be \
                     \\XXXX, \\+XXXXXX, \\uXXXX, or \\UXXXXXXXX"
                )));
            }
        }
    }
    Ok(out)
}

simple_udf!(
    /// PostgreSQL `unistr(text)`.
    UnistrUDF,
    create_unistr_udf,
    "unistr",
    signature = Signature::exact(vec![DataType::Utf8], Volatility::Immutable),
    returns = DataType::Utf8,
    invoke = |args| map_utf8::<_, StringArray>(args, |v| v.map(decode_unistr).transpose()),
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

    async fn run_bool(ctx: &SessionContext, sql: &str) -> Option<bool> {
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        if batches[0].num_rows() == 0 {
            return None;
        }
        let arr = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::BooleanArray>()
            .unwrap();
        if arr.is_null(0) {
            None
        } else {
            Some(arr.value(0))
        }
    }

    #[tokio::test]
    async fn normalize_nfc_default() {
        let ctx = SessionContext::new();
        ctx.register_udf(create_normalize_udf());
        assert_eq!(
            run_str(&ctx, "SELECT normalize('café')").await,
            Some("café".into())
        );
        assert_eq!(
            run_str(&ctx, "SELECT normalize(CAST(NULL AS TEXT))").await,
            None
        );
    }

    #[tokio::test]
    async fn casefold_matches_postgres() {
        // Every expectation verified against PostgreSQL 18.4:
        // casefold = simple per-char lowercase (NOT full case folding).
        let ctx = SessionContext::new();
        ctx.register_udf(create_casefold_udf());
        assert_eq!(
            run_str(&ctx, "SELECT casefold('Hello World')").await,
            Some("hello world".into())
        );
        // ß is NOT expanded to ss (Postgres: casefold('ß') = 'ß').
        assert_eq!(
            run_str(&ctx, "SELECT casefold('ß')").await,
            Some("ß".into())
        );
        // Long-s and final sigma stay as-is (simple per-char mapping).
        assert_eq!(
            run_str(&ctx, "SELECT casefold('ſ')").await,
            Some("ſ".into())
        );
        assert_eq!(
            run_str(&ctx, "SELECT casefold('ς')").await,
            Some("ς".into())
        );
        // Capital sharp-s and micro sign.
        assert_eq!(
            run_str(&ctx, "SELECT casefold('ẞ')").await,
            Some("ß".into())
        );
        assert_eq!(
            run_str(&ctx, "SELECT casefold('µ')").await,
            Some("µ".into())
        );
        // Dotted capital I: simple mapping to 'i' (Rust to_lowercase would add U+0307).
        assert_eq!(
            run_str(&ctx, "SELECT casefold('İ')").await,
            Some("i".into())
        );
        // Final sigma is NOT context-sensitive.
        assert_eq!(
            run_str(&ctx, "SELECT casefold('ΟΔΟΣ')").await,
            Some("οδοσ".into())
        );
        assert_eq!(
            run_str(&ctx, "SELECT casefold(CAST(NULL AS TEXT))").await,
            None
        );
    }

    #[tokio::test]
    async fn unicode_assigned_uses_general_category() {
        let ctx = SessionContext::new();
        ctx.register_udf(create_unicode_assigned_udf());
        // Ordinary text is assigned.
        assert_eq!(
            run_bool(&ctx, "SELECT unicode_assigned('hello')").await,
            Some(true)
        );
        // Private-Use-Area is category Co (assigned) -> true (NOT false).
        assert_eq!(
            run_bool(&ctx, "SELECT unicode_assigned('\u{E000}')").await,
            Some(true)
        );
        assert_eq!(
            run_bool(&ctx, "SELECT unicode_assigned(CAST(NULL AS TEXT))").await,
            None
        );
    }

    #[tokio::test]
    async fn unistr_escapes() {
        // Semantics verified against PostgreSQL 18.4.
        let ctx = SessionContext::new();
        ctx.register_udf(create_unistr_udf());
        assert_eq!(
            run_str(&ctx, r"SELECT unistr('\u0041')").await,
            Some("A".into())
        );
        assert_eq!(
            run_str(&ctx, r"SELECT unistr('\U00000041')").await,
            Some("A".into())
        );
        // Bare \XXXX form (no marker letter).
        assert_eq!(
            run_str(&ctx, "SELECT unistr('a\\0062c')").await,
            Some("abc".into())
        );
        // \+ requires EXACTLY 6 hex digits.
        assert_eq!(
            run_str(&ctx, "SELECT unistr('x\\+000061y')").await,
            Some("xay".into())
        );
        assert_eq!(
            run_str(&ctx, "SELECT unistr('hello')").await,
            Some("hello".into())
        );
        assert_eq!(
            run_str(&ctx, "SELECT unistr(CAST(NULL AS TEXT))").await,
            None
        );

        // Invalid escapes are errors, not pass-throughs (Postgres behavior):
        // \n, \\, and a short \+ form all error.
        for bad in [
            "SELECT unistr('a\\nb')",
            "SELECT unistr('a\\\\b')",
            "SELECT unistr('x\\+0061y')",
        ] {
            let res = ctx.sql(bad).await.unwrap().collect().await;
            assert!(res.is_err(), "unistr should reject {bad}");
        }
    }

    #[tokio::test]
    async fn casefold_vectorized_batch() {
        let ctx = SessionContext::new();
        ctx.register_udf(create_casefold_udf());
        let df = ctx
            .sql("SELECT casefold(c) FROM (VALUES ('A'), ('ß'), (CAST(NULL AS TEXT))) AS t(c)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let arr = df[0].column(0).as_string::<i32>();
        assert_eq!(arr.value(0), "a");
        assert_eq!(arr.value(1), "ß");
        assert!(arr.is_null(2));
    }
}
