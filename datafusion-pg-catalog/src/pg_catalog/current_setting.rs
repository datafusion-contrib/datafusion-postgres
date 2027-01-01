//! PostgreSQL `current_setting` for catalog discovery. Read session options at
//! evaluation time so connections cloned from a template don't share settings.

use std::sync::Arc;

use datafusion::arrow::array::{Array, AsArray, StringBuilder};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigExtension;
use datafusion::common::{Result, exec_err, extensions_options};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use datafusion::prelude::SessionContext;

extensions_options! {
    struct PgSettings {
        search_path: String, default = "public".to_owned()
    }
}

impl ConfigExtension for PgSettings {
    const PREFIX: &'static str = "pg_catalog";
}

/// Mirror the connection's `SHOW search_path` value for `current_setting`.
/// This does not change DataFusion's own table resolution.
pub fn set_search_path(ctx: &SessionContext, search_path: String) {
    ctx.state_ref()
        .write()
        .config_mut()
        .options_mut()
        .extensions
        .insert(PgSettings { search_path });
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct CurrentSetting(Signature);

pub(super) fn udf() -> ScalarUDF {
    CurrentSetting(Signature::one_of(
        vec![
            TypeSignature::Exact(vec![DataType::Utf8]),
            TypeSignature::Exact(vec![DataType::Utf8, DataType::Boolean]),
        ],
        Volatility::Stable,
    ))
    .into()
}

/// DataFusion has no PostgreSQL JIT. Disabling it for type discovery is
/// idempotent; do not claim other configuration changes have taken effect.
pub(super) fn set_config() -> ScalarUDF {
    datafusion::prelude::create_udf(
        "set_config",
        vec![DataType::Utf8, DataType::Utf8, DataType::Boolean],
        DataType::Utf8,
        Volatility::Volatile,
        Arc::new(|args| {
            let arrays = ColumnarValue::values_to_arrays(args)?;
            let mut result = StringBuilder::new();
            for (key, value) in arrays[0]
                .as_string::<i32>()
                .iter()
                .zip(arrays[1].as_string::<i32>())
            {
                match key {
                    Some(key) if key.eq_ignore_ascii_case("jit") => {
                        if value.is_some_and(|v| {
                            !matches!(
                                v.to_ascii_lowercase().as_str(),
                                "off" | "false" | "no" | "0"
                            )
                        }) {
                            return exec_err!("PostgreSQL JIT is not available");
                        }
                        result.append_value("off");
                    }
                    Some(key) => return exec_err!("unsupported set_config parameter \"{key}\""),
                    None => return exec_err!("configuration parameter name cannot be null"),
                }
            }
            Ok(ColumnarValue::Array(Arc::new(result.finish())))
        }),
    )
}

impl ScalarUDFImpl for CurrentSetting {
    fn name(&self) -> &str {
        "current_setting"
    }

    fn signature(&self) -> &Signature {
        &self.0
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let config = args.config_options;
        let path = config
            .extensions
            .get::<PgSettings>()
            .map_or("public", |s| s.search_path.as_str());
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let names = arrays[0].as_string::<i32>();
        let missing_ok = arrays.get(1).map(|a| a.as_boolean());
        let mut result = StringBuilder::new();
        for (i, name) in names.iter().enumerate() {
            let Some(name) = name.filter(|_| !missing_ok.is_some_and(|v| v.is_null(i))) else {
                result.append_null();
                continue;
            };
            match name.to_ascii_lowercase().as_str() {
                "search_path" => result.append_value(path),
                "timezone" => result.append_value(
                    config
                        .execution
                        .time_zone
                        .as_ref()
                        .map_or("UTC", |zone| zone.as_str()),
                ),
                "standard_conforming_strings" => result.append_value("on"),
                "jit" => result.append_value("off"),
                _ if missing_ok.is_some_and(|v| v.value(i)) => result.append_null(),
                _ => return exec_err!("unrecognized configuration parameter \"{name}\""),
            }
        }
        Ok(ColumnarValue::Array(Arc::new(result.finish())))
    }
}
