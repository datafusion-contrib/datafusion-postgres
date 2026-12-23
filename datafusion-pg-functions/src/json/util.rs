//! Shared JSON parsing, formatting, indexing, and path helpers.

use std::sync::Arc;

use arrow_schema::extension::Json;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringBuilder};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::types::NativeType;
use datafusion::common::{DataFusionError, Result, exec_datafusion_err, plan_err};
use datafusion::functions::utils::make_scalar_function;
use datafusion::logical_expr::ColumnarValue;

use crate::util::with_string_array;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OutputMode {
    /// Return a serialized JSON representation (`->`, `#>`, `json_extract_path`).
    Json,
    /// Return an unquoted text representation, mapping JSON `null` to SQL `NULL`
    /// (`->>`, `#>>`, `json_extract_path_text`).
    Text,
}

/// Build a nullable `Utf8` return field annotated with the Arrow `arrow.json`
/// extension type.
pub(super) fn json_return_field(name: &str) -> FieldRef {
    Arc::new(Field::new(name, DataType::Utf8, true).with_extension_type(Json::default()))
}

/// Build a nullable `Utf8` return field, annotated with `arrow.json` when
/// `mode` is [`OutputMode::Json`] and plain text when [`OutputMode::Text`].
pub(super) fn output_mode_return_field(name: &str, mode: OutputMode) -> FieldRef {
    match mode {
        OutputMode::Json => json_return_field(name),
        OutputMode::Text => Arc::new(Field::new(name, DataType::Utf8, true)),
    }
}

pub(super) fn json_syntax_error(e: serde_json::Error) -> DataFusionError {
    exec_datafusion_err!("invalid input syntax for type json: {e}")
}

pub(super) fn parse_json<'a, T: serde::Deserialize<'a>>(s: &'a str) -> Result<T> {
    serde_json::from_str(s).map_err(json_syntax_error)
}

fn write_indent(buf: &mut Vec<u8>, depth: usize) {
    // PostgreSQL's `jsonb_pretty` indents with 4 spaces per nesting level.
    buf.resize(buf.len() + depth * 4, b' ');
}

fn write_pretty_value(val: &serde_json::Value, depth: usize, buf: &mut Vec<u8>) -> Result<()> {
    match val {
        serde_json::Value::Array(items) if !items.is_empty() => {
            buf.extend_from_slice(b"[\n");
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    buf.extend_from_slice(b",\n");
                }
                write_indent(buf, depth + 1);
                write_pretty_value(item, depth + 1, buf)?;
            }
            buf.push(b'\n');
            write_indent(buf, depth);
            buf.push(b']');
            Ok(())
        }
        serde_json::Value::Object(map) if !map.is_empty() => {
            // PostgreSQL's `jsonb` orders object keys by byte length first,
            // then lexicographically (UTF-8 byte order).
            let mut entries: Vec<(&str, &serde_json::Value)> =
                map.iter().map(|(k, v)| (k.as_str(), v)).collect();
            entries.sort_unstable_by(|(a, _), (b, _)| a.len().cmp(&b.len()).then_with(|| a.cmp(b)));
            buf.extend_from_slice(b"{\n");
            for (i, (k, v)) in entries.into_iter().enumerate() {
                if i > 0 {
                    buf.extend_from_slice(b",\n");
                }
                write_indent(buf, depth + 1);
                serde_json::to_writer(&mut *buf, k)
                    .map_err(|e| exec_datafusion_err!("failed to serialize json: {e}"))?;
                buf.extend_from_slice(b": ");
                write_pretty_value(v, depth + 1, buf)?;
            }
            buf.push(b'\n');
            write_indent(buf, depth);
            buf.push(b'}');
            Ok(())
        }
        _ => serde_json::to_writer(&mut *buf, val)
            .map_err(|e| exec_datafusion_err!("failed to serialize json: {e}")),
    }
}

pub(super) fn write_json_to_buf<'a>(
    val: &serde_json::Value,
    pretty: bool,
    buf: &'a mut Vec<u8>,
) -> Result<&'a str> {
    buf.clear();
    if pretty {
        write_pretty_value(val, 0, buf)?;
    } else {
        serde_json::to_writer(&mut *buf, val)
            .map_err(|e| exec_datafusion_err!("failed to serialize json: {e}"))?;
    }
    std::str::from_utf8(buf).map_err(|e| exec_datafusion_err!("invalid utf-8 in json: {e}"))
}

/// Parses JSON documents, reusing the previous result when a row repeats the
/// previous document, as happens when a constant is expanded to an array.
#[derive(Default)]
pub(super) struct CachedJson<'a> {
    text: Option<&'a str>,
    value: serde_json::Value,
}

impl<'a> CachedJson<'a> {
    pub(super) fn parse(&mut self, text: &'a str) -> Result<&serde_json::Value> {
        if self.text != Some(text) {
            self.value = parse_json(text)?;
            self.text = Some(text);
        }
        Ok(&self.value)
    }
}

/// For each row with a non-NULL document and key, append the value `lookup`
/// selects from the parsed document, formatted according to `mode`.
pub(super) fn eval_lookups<'a, K>(
    docs: impl Iterator<Item = Option<&'a str>>,
    keys: impl Iterator<Item = Option<K>>,
    mode: OutputMode,
    lookup: impl Fn(&serde_json::Value, K) -> Option<&serde_json::Value>,
) -> Result<ArrayRef> {
    let rows = docs.zip(keys);
    let len = rows.size_hint().0;
    let mut builder = StringBuilder::with_capacity(len, len * 16);
    let mut buf = Vec::new();
    let mut parsed = CachedJson::default();
    for (doc, key) in rows {
        let (Some(doc), Some(key)) = (doc, key) else {
            builder.append_null();
            continue;
        };
        match (lookup(parsed.parse(doc)?, key), mode) {
            (None, _) | (Some(serde_json::Value::Null), OutputMode::Text) => builder.append_null(),
            (Some(serde_json::Value::String(s)), OutputMode::Text) => builder.append_value(s),
            (Some(v), _) => builder.append_value(write_json_to_buf(v, false, &mut buf)?),
        }
    }
    Ok(Arc::new(builder.finish()))
}

/// Parse, transform, and re-serialize each JSON value in the first string
/// argument using a single reused buffer.
pub(super) fn map_json_to_utf8(
    args: &[ColumnarValue],
    pretty: bool,
    transform: impl Fn(&mut serde_json::Value),
) -> Result<ColumnarValue> {
    make_scalar_function(
        move |arrays: &[ArrayRef]| {
            with_string_array!(arrays[0], |arr| {
                let mut builder = StringBuilder::with_capacity(arr.len(), arr.len() * 16);
                let mut buf = Vec::new();
                for opt in arr.iter() {
                    if let Some(s) = opt {
                        let mut parsed = parse_json(s)?;
                        transform(&mut parsed);
                        builder.append_value(write_json_to_buf(&parsed, pretty, &mut buf)?);
                    } else {
                        builder.append_null();
                    }
                }
                Ok(Arc::new(builder.finish()) as ArrayRef)
            })
        },
        vec![],
    )(args)
}

/// Index into a JSON array using PostgreSQL's 0-based signed indexing
/// (negative indices count from the end).
pub(super) fn json_array_get(arr: &[serde_json::Value], idx: i64) -> Option<&serde_json::Value> {
    let actual = if idx < 0 {
        arr.len()
            .checked_sub(usize::try_from(idx.unsigned_abs()).ok()?)?
    } else {
        usize::try_from(idx).ok()?
    };
    arr.get(actual)
}

pub(super) fn parse_pg_text_array(s: &str) -> Vec<String> {
    let trimmed = s.trim();
    if let Some(inner) = trimmed.strip_prefix('{').and_then(|s| s.strip_suffix('}')) {
        if inner.trim().is_empty() {
            return Vec::new();
        }
        let mut result = Vec::new();
        let mut current = String::new();
        let mut in_quotes = false;
        let mut chars = inner.chars();
        while let Some(c) = chars.next() {
            match c {
                '"' => in_quotes = !in_quotes,
                '\\' if in_quotes => {
                    if let Some(next) = chars.next() {
                        current.push(next);
                    }
                }
                ',' if !in_quotes => {
                    result.push(current.trim().to_string());
                    current.clear();
                }
                _ => current.push(c),
            }
        }
        result.push(current.trim().to_string());
        result
    } else {
        vec![s.to_string()]
    }
}

/// Coerce any logical string type (`Utf8`, `LargeUtf8`, `Utf8View`, or
/// `Dictionary` thereof) without changing its buffer representation, and coerce
/// `Null` to `Utf8`.
pub(super) fn coerce_string_type(dt: &DataType) -> Result<DataType> {
    match NativeType::from(dt) {
        NativeType::String => match dt {
            DataType::Dictionary(_, v) => coerce_string_type(v),
            _ => Ok(dt.clone()),
        },
        NativeType::Null => Ok(DataType::Utf8),
        other => plan_err!("expected String argument, got {other}"),
    }
}
