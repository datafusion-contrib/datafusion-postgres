use std::sync::Arc;

use datafusion::arrow::array::{AsArray, StringArray};
use datafusion::arrow::datatypes::{DataType, Int32Type};
use datafusion::common::DataFusionError;
use datafusion::common::types::logical_int32;
use datafusion::common::utils::take_function_args;
use datafusion::logical_expr::{
    Coercion, ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    TypeSignatureClass, Volatility,
};

/// Both arguments are coerced to `Int32` by [`FormatTypeUDF`]'s signature.
pub(crate) fn format_type_impl(args: &[ColumnarValue]) -> Result<ColumnarValue, DataFusionError> {
    let [type_oids, typemods] =
        take_function_args("format_type", ColumnarValue::values_to_arrays(args)?)?;
    let formatted: StringArray = type_oids
        .as_primitive::<Int32Type>()
        .iter()
        .zip(typemods.as_primitive::<Int32Type>())
        .map(|(oid, typemod)| oid.map(|oid| format_postgres_type(oid, typemod.unwrap_or(-1))))
        .collect();
    Ok(ColumnarValue::Array(Arc::new(formatted)))
}

/// Format PostgreSQL type based on OID and type modifier
pub(super) fn format_postgres_type(type_oid: i32, typemod: i32) -> String {
    match type_oid {
        // Core types
        16 => "boolean".to_string(),
        17 => "bytea".to_string(),
        18 => "\"char\"".to_string(), // Note: quoted to distinguish from char(n)
        19 => "name".to_string(),
        20 => "bigint".to_string(),
        21 => "smallint".to_string(),
        23 => "integer".to_string(),
        24 => "regproc".to_string(),
        25 => "text".to_string(),
        26 => "oid".to_string(),
        27 => "tid".to_string(),
        28 => "xid".to_string(),
        29 => "cid".to_string(),

        // JSON types
        114 => "json".to_string(),
        3802 => "jsonb".to_string(),

        // Numeric types
        700 => "real".to_string(),
        701 => "double precision".to_string(),

        // Character types with length
        1042 => {
            // char(n)
            if typemod > 4 {
                format!("character({})", typemod - 4)
            } else {
                "character".to_string()
            }
        }
        1043 => {
            // varchar(n)
            if typemod > 4 {
                format!("character varying({})", typemod - 4)
            } else {
                "character varying".to_string()
            }
        }

        // Numeric with precision/scale
        1700 => {
            // numeric/decimal
            if typemod >= 4 {
                let precision = ((typemod - 4) >> 16) & 0xffff;
                let scale = (typemod - 4) & 0xffff;
                if scale > 0 {
                    format!("numeric({precision},{scale})")
                } else {
                    format!("numeric({precision})")
                }
            } else {
                "numeric".to_string()
            }
        }

        // Date/Time types
        1082 => "date".to_string(),
        1083 => {
            // time without time zone
            if typemod >= 0 {
                format!("time({typemod}) without time zone")
            } else {
                "time without time zone".to_string()
            }
        }
        1114 => {
            // timestamp without time zone
            if typemod >= 0 {
                format!("timestamp({typemod}) without time zone")
            } else {
                "timestamp without time zone".to_string()
            }
        }
        1184 => {
            // timestamp with time zone
            if typemod >= 0 {
                format!("timestamp({typemod}) with time zone")
            } else {
                "timestamp with time zone".to_string()
            }
        }
        1266 => {
            // time with time zone
            if typemod >= 0 {
                format!("time({typemod}) with time zone")
            } else {
                "time with time zone".to_string()
            }
        }
        1186 => "interval".to_string(),

        // Bit types
        1560 => {
            // bit
            if typemod > 0 {
                format!("bit({typemod})",)
            } else {
                "bit".to_string()
            }
        }
        1562 => {
            // bit varying
            if typemod > 0 {
                format!("bit varying({typemod})")
            } else {
                "bit varying".to_string()
            }
        }

        // UUID
        2950 => "uuid".to_string(),

        // Arrays (append [] to base type)
        oid if oid > 0 => {
            // For array types, we need to look up the base type
            // This is a simplified approach - in practice you'd query pg_types
            if let Some(base_oid) = get_array_base_type(oid) {
                format!("{}[]", format_postgres_type(base_oid, -1))
            } else {
                format!("oid({oid})")
            }
        }

        // Unknown or invalid OID
        _ => format!("oid({type_oid})"),
    }
}

/// Get base type OID for array types
/// This is a simplified mapping - in practice you'd query your pg_types table
fn get_array_base_type(array_oid: i32) -> Option<i32> {
    match array_oid {
        1000 => Some(16),   // _bool -> bool
        1001 => Some(17),   // _bytea -> bytea
        1005 => Some(21),   // _int2 -> int2
        1007 => Some(23),   // _int4 -> int4
        1016 => Some(20),   // _int8 -> int8
        1009 => Some(25),   // _text -> text
        1014 => Some(1042), // _bpchar -> bpchar
        1015 => Some(1043), // _varchar -> varchar
        1021 => Some(700),  // _float4 -> float4
        1022 => Some(701),  // _float8 -> float8
        1231 => Some(1700), // _numeric -> numeric
        1182 => Some(1082), // _date -> date
        1183 => Some(1083), // _time -> time
        1115 => Some(1114), // _timestamp -> timestamp
        1185 => Some(1184), // _timestamptz -> timestamptz
        199 => Some(114),   // _json -> json
        3807 => Some(3802), // _jsonb -> jsonb
        2951 => Some(2950), // _uuid -> uuid
        _ => None,
    }
}

fn int32_coercion() -> Coercion {
    Coercion::new_implicit_native(logical_int32(), vec![TypeSignatureClass::Integer])
}

#[derive(Debug, Hash, PartialEq, Eq)]
pub struct FormatTypeUDF {
    signature: Signature,
}

impl FormatTypeUDF {
    pub(crate) fn new() -> Self {
        Self {
            signature: Signature::coercible(
                vec![int32_coercion(), int32_coercion()],
                Volatility::Stable,
            ),
        }
    }

    pub fn into_scalar_udf(self) -> ScalarUDF {
        ScalarUDF::new_from_impl(self)
    }
}

impl ScalarUDFImpl for FormatTypeUDF {
    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType, DataFusionError> {
        Ok(DataType::Utf8)
    }

    fn name(&self) -> &str {
        "format_type"
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue, DataFusionError> {
        format_type_impl(&args.args)
    }
}

pub fn create_format_type_udf() -> ScalarUDF {
    FormatTypeUDF::new().into_scalar_udf()
}
