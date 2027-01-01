use std::sync::Arc;

#[cfg(not(feature = "datafusion"))]
use arrow::{datatypes::*, record_batch::RecordBatch};
use arrow_schema::extension::{ExtensionType, Json, Uuid};
#[cfg(feature = "datafusion")]
use datafusion::arrow::{datatypes::*, record_batch::RecordBatch};

use pgwire::api::Type;
use pgwire::api::portal::Format;
use pgwire::api::results::FieldInfo;
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::data::DataRow;
use pgwire::types::format::FormatOptions;
use postgres_types::Kind;

use crate::row_encoder::RowEncoder;

#[cfg(feature = "datafusion")]
pub mod df;

/// The element field of any Arrow list type.
pub(crate) fn list_element_field(data_type: &DataType) -> Option<&FieldRef> {
    match data_type {
        DataType::List(field)
        | DataType::FixedSizeList(field, _)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field) => Some(field),
        _ => None,
    }
}

/// The type of the values of a dictionary or run-end encoded type, or the type
/// itself if it is not encoded.
pub(crate) fn logical_type(data_type: &DataType) -> &DataType {
    match data_type {
        DataType::Dictionary(_, value_type) => logical_type(value_type),
        DataType::RunEndEncoded(_, value_field) => logical_type(value_field.data_type()),
        _ => data_type,
    }
}

pub fn into_pg_type(arrow_type: &DataType) -> PgWireResult<Type> {
    if let Some(field) = list_element_field(arrow_type) {
        return list_pg_type(field);
    }
    let datatype = match arrow_type {
        DataType::Null => Type::UNKNOWN,
        DataType::Boolean => Type::BOOL,
        DataType::Int8 | DataType::Int16 | DataType::UInt8 => Type::INT2,
        DataType::Int32 | DataType::UInt16 => Type::INT4,
        DataType::Int64 | DataType::UInt32 => Type::INT8,
        DataType::UInt64 => Type::NUMERIC,
        DataType::Timestamp(_, tz) => {
            if tz.is_some() {
                Type::TIMESTAMPTZ
            } else {
                Type::TIMESTAMP
            }
        }
        DataType::Time32(_) | DataType::Time64(_) => Type::TIME,
        DataType::Date32 | DataType::Date64 => Type::DATE,
        DataType::Interval(_) | DataType::Duration(_) => Type::INTERVAL,
        DataType::Binary
        | DataType::FixedSizeBinary(_)
        | DataType::LargeBinary
        | DataType::BinaryView => Type::BYTEA,
        DataType::Float16 | DataType::Float32 => Type::FLOAT4,
        DataType::Float64 => Type::FLOAT8,
        DataType::Decimal32(_, _)
        | DataType::Decimal64(_, _)
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _) => Type::NUMERIC,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Type::TEXT,
        DataType::Dictionary(_, _) | DataType::RunEndEncoded(_, _) => {
            into_pg_type(logical_type(arrow_type))?
        }
        DataType::Struct(fields) => {
            let name = format!(
                "({})",
                fields
                    .iter()
                    .map(|x| x.name().as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            );
            let kind = Kind::Composite(
                fields
                    .iter()
                    .map(|x| {
                        field_into_pg_type(x)
                            .map(|_type| postgres_types::Field::new(x.name().clone(), _type))
                    })
                    .collect::<Result<Vec<_>, PgWireError>>()?,
            );
            Type::new(name, Type::RECORD.oid(), kind, Type::RECORD.schema().into())
        }
        _ => {
            return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                "ERROR".to_owned(),
                "XX000".to_owned(),
                format!("Unsupported Datatype {arrow_type}"),
            ))));
        }
    };

    Ok(datatype)
}

/// Field metadata key marking an `Int32` Arrow field as a Postgres oid /
/// oid-alias column.
///
/// This is the canonical definition: `datafusion-pg-catalog` re-exports it
/// and recognizes alias names through [`pg_type_for_alias_kind`]. The
/// value names the alias kind (`oid`, `regclass`, `regtype`, ...) in
/// lowercase and is matched case-sensitively. Unknown or missing metadata
/// falls back to the ordinary physical Arrow type mapping (`Int32` -> `INT4`),
/// so untagged columns are unaffected.
pub const PG_OID_ALIAS_KEY: &str = "pg.oid_alias";

/// Field metadata key marking an Arrow list/fixed-size-list field as a
/// pgvector column.
///
/// This is a **cross-crate contract**: the lower-level `arrow-pg` crate does
/// not depend on `datafusion-pg-catalog`, which writes the metadata when it
/// plans a pgvector SQL type such as `vector(n)` (see
/// [`PgVectorKind::arrow_field`]). Columns carrying this marker are reported to
/// the client as the pgvector type it names and encoded using the pgvector text
/// format `[1,2,3]` instead of the ordinary Postgres array format `{1,2,3}`.
///
/// The value is a [`PgVectorKind`] name: `"vector"` or `"halfvec"`.
#[cfg(feature = "pgvector")]
pub const PG_VECTOR_KEY: &str = "pg.vector";

/// Fixed OID reported for pgvector `vector` columns.
///
/// Real pgvector assigns OIDs dynamically when the extension is installed, so
/// there is no universally canonical value. We pick the OID a default install
/// commonly lands on (the first user-defined type, right above
/// `FirstNormalObjectId`), which is what most name-based clients / hardcoded
/// drivers expect. Adjust if you run against clients that hardcode another OID.
#[cfg(feature = "pgvector")]
pub const PG_VECTOR_TYPE_OID: u32 = 16385;

/// Fixed OID reported for pgvector `halfvec` columns.
///
/// Like [`PG_VECTOR_TYPE_OID`], there is no canonical value: this is the next
/// user-range OID, so it cannot be mistaken for a built-in type.
#[cfg(feature = "pgvector")]
pub const PG_HALFVEC_TYPE_OID: u32 = 16386;

/// A pgvector type. All of them share the same wire layout (a dimension
/// header followed by the elements) and the same `[1,2,3]` text format, and
/// differ only in the precision of their elements.
#[cfg(feature = "pgvector")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PgVectorKind {
    /// `vector`: IEEE single-precision elements.
    Vector,
    /// `halfvec`: IEEE half-precision elements.
    HalfVec,
}

#[cfg(feature = "pgvector")]
impl PgVectorKind {
    pub const ALL: [Self; 2] = [Self::Vector, Self::HalfVec];

    /// The pgvector type name, also used as the [`PG_VECTOR_KEY`] value.
    pub fn name(self) -> &'static str {
        match self {
            Self::Vector => "vector",
            Self::HalfVec => "halfvec",
        }
    }

    pub fn oid(self) -> u32 {
        match self {
            Self::Vector => PG_VECTOR_TYPE_OID,
            Self::HalfVec => PG_HALFVEC_TYPE_OID,
        }
    }

    pub fn from_oid(oid: u32) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.oid() == oid)
    }

    /// The kind with the type name `name`, which, like an unquoted SQL
    /// identifier, is case-insensitive.
    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|kind| kind.name().eq_ignore_ascii_case(name))
    }

    /// The kind named by the [`PG_VECTOR_KEY`] metadata of `field`, if any.
    pub fn from_field(field: &Field) -> Option<Self> {
        Self::from_name(field.metadata().get(PG_VECTOR_KEY)?)
    }

    /// An unnamed Arrow field for a column of this kind: a
    /// `FixedSizeList(element_type, dim)` for a fixed dimension, else a
    /// `List(element_type)`, marked with the [`PG_VECTOR_KEY`] metadata.
    pub fn arrow_field(self, dim: Option<i32>) -> Field {
        let element = Arc::new(Field::new_list_field(self.element_type(), true));
        let data_type = if let Some(dim) = dim {
            DataType::FixedSizeList(element, dim)
        } else {
            DataType::List(element)
        };
        Field::new("", data_type, true).with_metadata(std::collections::HashMap::from([(
            PG_VECTOR_KEY.to_string(),
            self.name().to_string(),
        )]))
    }

    /// The pgwire [`Type`] reported for columns of this kind.
    pub fn pg_type(self) -> Type {
        Type::new(
            self.name().to_string(),
            self.oid(),
            Kind::Simple,
            "public".to_string(),
        )
    }

    /// The Arrow type of the elements, which has the precision of the
    /// elements in the binary wire format.
    pub fn element_type(self) -> DataType {
        match self {
            Self::Vector => DataType::Float32,
            Self::HalfVec => DataType::Float16,
        }
    }
}

/// Field metadata key marking a UTF-8 Arrow field that models a Postgres
/// internal `"char"` column (e.g. `pg_type.typtype`).
///
/// Postgres' internal `"char"` is a one-byte type whose wire encoding differs
/// from both `text` and `int2`: the binary form is the raw byte of the
/// character while the text form is the single character itself. Clients
/// (e.g. tokio-postgres) introspecting `pg_catalog` decode these columns as
/// `CHAR`. Columns exported from a real database carry the character in a UTF-8
/// string, so this marker lets `arrow-pg` report the wire type as `CHAR` and
/// pick the right encoding per result format.
pub const PG_CHAR_KEY: &str = "pg.char";

/// Map an oid-alias kind name ([`PG_OID_ALIAS_KEY`] value) to its Postgres
/// [`Type`], e.g. `"oid"` -> OID 26, `"regtype"` -> OID 2206.
///
/// Returns `None` for unrecognized kinds.
pub fn pg_type_for_alias_kind(kind: &str) -> Option<Type> {
    Some(match kind {
        "oid" => Type::OID,
        "regproc" => Type::REGPROC,
        "regprocedure" => Type::REGPROCEDURE,
        "regoper" => Type::REGOPER,
        "regoperator" => Type::REGOPERATOR,
        "regclass" => Type::REGCLASS,
        "regtype" => Type::REGTYPE,
        "regnamespace" => Type::REGNAMESPACE,
        "regrole" => Type::REGROLE,
        "regconfig" => Type::REGCONFIG,
        "regdictionary" => Type::REGDICTIONARY,
        "regcollation" => Type::REGCOLLATION,
        _ => return None,
    })
}

/// Map a field's [`PG_OID_ALIAS_KEY`] metadata, when present and recognized, to
/// the matching Postgres alias [`Type`] (e.g. `regtype` -> OID 2206).
///
/// Returns `None` when the metadata is absent or names an unrecognized alias,
/// so the caller can fall back to the physical-type mapping (`Int32` ->
/// `INT4`).
fn pg_alias_type(field: &Field) -> Option<Type> {
    let kind = field.metadata().get(PG_OID_ALIAS_KEY)?;
    // DataFusion can propagate source metadata through casts. In particular,
    // `oid::text` must not advertise a binary 4-byte OID for a string result.
    if kind == "oid" && field.data_type() != &DataType::Int32 {
        return None;
    }
    pg_type_for_alias_kind(kind.as_str())
}

/// True when `field` carries the [`PG_CHAR_KEY`] marker (Postgres `"char"`).
pub fn is_pg_char_field(field: &Field) -> bool {
    field.metadata().get(PG_CHAR_KEY).is_some()
}

/// The Postgres type named by a field's canonical Arrow extension type
/// (`arrow.json` -> `json`, `arrow.uuid` -> `uuid`), if any.
pub fn extension_pg_type(field: &Field) -> Option<Type> {
    match field.extension_type_name()? {
        Json::NAME => Some(Type::JSON),
        Uuid::NAME => Some(Type::UUID),
        _ => None,
    }
}

/// The Postgres array type of a list with the given element field.
fn list_pg_type(element: &Arc<Field>) -> PgWireResult<Type> {
    if let Some(array_type) = array_pg_type(&field_into_pg_type(element)?) {
        return Ok(array_type);
    }
    // Element types without an array type in `array_pg_type` (e.g. oid aliases
    // or `"char"`) are encoded through their physical Arrow type.
    array_pg_type(&into_pg_type(element.data_type())?).ok_or_else(|| {
        PgWireError::UserError(Box::new(ErrorInfo::new(
            "ERROR".to_owned(),
            "XX000".to_owned(),
            format!("Unsupported List Datatype {}", element.data_type()),
        )))
    })
}

/// The Postgres array type whose elements have the given type.
fn array_pg_type(element: &Type) -> Option<Type> {
    Some(match *element {
        // Align with PostgreSQL: an array literal without type information
        // such as `ARRAY[NULL]` has a `Null` element type and is reported as
        // `text[]` by postgres.
        Type::UNKNOWN | Type::TEXT => Type::TEXT_ARRAY,
        Type::BOOL => Type::BOOL_ARRAY,
        Type::INT2 => Type::INT2_ARRAY,
        Type::INT4 => Type::INT4_ARRAY,
        Type::OID => Type::OID_ARRAY,
        Type::INT8 => Type::INT8_ARRAY,
        Type::NUMERIC => Type::NUMERIC_ARRAY,
        Type::FLOAT4 => Type::FLOAT4_ARRAY,
        Type::FLOAT8 => Type::FLOAT8_ARRAY,
        Type::TIMESTAMP => Type::TIMESTAMP_ARRAY,
        Type::TIMESTAMPTZ => Type::TIMESTAMPTZ_ARRAY,
        Type::TIME => Type::TIME_ARRAY,
        Type::DATE => Type::DATE_ARRAY,
        Type::INTERVAL => Type::INTERVAL_ARRAY,
        Type::BYTEA => Type::BYTEA_ARRAY,
        Type::JSON => Type::JSON_ARRAY,
        Type::JSONB => Type::JSONB_ARRAY,
        Type::UUID => Type::UUID_ARRAY,
        _ if matches!(element.kind(), Kind::Composite(_)) => Type::new(
            Type::RECORD_ARRAY.name().into(),
            Type::RECORD_ARRAY.oid(),
            Kind::Array(element.clone()),
            Type::RECORD_ARRAY.schema().into(),
        ),
        _ => return None,
    })
}

pub fn field_into_pg_type(field: &Arc<Field>) -> PgWireResult<Type> {
    // A `pg.oid_alias`-tagged Int32 field is reported as its Postgres alias
    // type (regtype -> OID 2206, regclass -> OID 2205, ...) instead of the
    // physical INT4 (OID 23), so RowDescription matches what a
    // Postgres-compatible client expects. The metadata is the semantic source
    // of truth; unknown/missing metadata falls through to the physical-type
    // mapping below.
    if let Some(alias_type) = pg_alias_type(field) {
        return Ok(alias_type);
    }

    // A pg.char-tagged UTF-8 field is reported as the Postgres internal
    // `"char"` type (OID 18) so clients decode it as a one-byte char.
    if is_pg_char_field(field) {
        return Ok(Type::CHAR);
    }

    // A pg.vector-tagged list column is reported as the pgvector type it names
    // instead of the physical float4[] array, so RowDescription and result
    // schemas match a real pgvector backend.
    #[cfg(feature = "pgvector")]
    if let Some(kind) = PgVectorKind::from_field(field) {
        return Ok(kind.pg_type());
    }

    if let Some(extension_type) = extension_pg_type(field) {
        return Ok(extension_type);
    }

    let arrow_type = field.data_type();

    match field.extension_type_name() {
        // As of arrow 56, there are additional extension logical type that is
        // defined using field metadata, for instance, json or geo.
        //
        // TODO: there is no fixed Geometry/Geography type id, here we use text
        // for placeholder.
        #[cfg(feature = "postgis")]
        Some(
            geoarrow_schema::PointType::NAME
            | geoarrow_schema::LineStringType::NAME
            | geoarrow_schema::PolygonType::NAME
            | geoarrow_schema::MultiPointType::NAME
            | geoarrow_schema::MultiLineStringType::NAME
            | geoarrow_schema::MultiPolygonType::NAME
            | geoarrow_schema::GeometryCollectionType::NAME
            | geoarrow_schema::GeometryType::NAME
            | geoarrow_schema::RectType::NAME
            | geoarrow_schema::WktType::NAME
            | geoarrow_schema::WkbType::NAME,
        ) => Ok(Type::TEXT),
        _ => into_pg_type(arrow_type),
    }
}

pub fn arrow_schema_to_pg_fields(
    schema: &Schema,
    format: &Format,
    data_format_options: Option<Arc<FormatOptions>>,
) -> PgWireResult<Vec<FieldInfo>> {
    schema
        .fields()
        .iter()
        .enumerate()
        .map(|(idx, f)| {
            let pg_type = field_into_pg_type(f)?;
            let col_format = format.format_for(idx);

            let mut field_info = FieldInfo::new(f.name().into(), None, None, pg_type, col_format);
            if let Some(data_format_options) = &data_format_options {
                field_info = field_info.with_format_options(data_format_options.clone());
            }

            Ok(field_info)
        })
        .collect::<PgWireResult<Vec<FieldInfo>>>()
}

pub fn encode_recordbatch(
    fields: Arc<Vec<FieldInfo>>,
    record_batch: RecordBatch,
) -> Box<impl Iterator<Item = PgWireResult<DataRow>>> {
    let mut row_stream = RowEncoder::new(record_batch, fields);
    Box::new(std::iter::from_fn(move || row_stream.next_row()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn oid_alias_field(kind: &str) -> Arc<Field> {
        use std::collections::HashMap;
        Arc::new(
            Field::new("c", DataType::Int32, false).with_metadata(HashMap::from([(
                PG_OID_ALIAS_KEY.to_string(),
                kind.to_string(),
            )])),
        )
    }

    #[test]
    fn null_list_is_text_array() {
        // Align with PostgreSQL: `ARRAY[NULL]` has no element type
        // information and is reported as `text[]`.
        let ty = DataType::List(Arc::new(Field::new_list_field(DataType::Null, true)));
        assert_eq!(into_pg_type(&ty).unwrap(), Type::TEXT_ARRAY);
    }

    #[test]
    fn oid_array_is_distinct_from_int4_array() {
        let ty = DataType::List(oid_alias_field("oid"));
        assert_eq!(into_pg_type(&ty).unwrap(), Type::OID_ARRAY);
        assert_eq!(
            into_pg_type(&DataType::new_list(DataType::Int32, true)).unwrap(),
            Type::INT4_ARRAY
        );
    }

    #[test]
    fn oid_alias_list_elements_keep_physical_array_type() {
        let ty = DataType::List(oid_alias_field("regtype"));
        assert_eq!(into_pg_type(&ty).unwrap(), Type::INT4_ARRAY);
    }

    #[test]
    fn struct_list_is_record_array() {
        let element = Arc::new(Field::new_list_field(
            DataType::Struct(vec![Field::new("a", DataType::Int32, true)].into()),
            true,
        ));
        let ty = into_pg_type(&DataType::List(element.clone())).unwrap();
        assert_eq!(ty.oid(), Type::RECORD_ARRAY.oid());
        assert_eq!(
            ty.kind(),
            &Kind::Array(field_into_pg_type(&element).unwrap())
        );
    }

    #[test]
    fn dictionary_and_nested_list_elements() {
        let dictionary = DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8));
        assert_eq!(
            into_pg_type(&DataType::new_list(dictionary, true)).unwrap(),
            Type::TEXT_ARRAY
        );
        let nested = DataType::new_list(DataType::new_list(DataType::Int32, true), true);
        assert!(into_pg_type(&nested).is_err());
    }

    #[test]
    fn oid_alias_metadata_maps_to_alias_pg_type() {
        // The kinds enumerated in issue #384:
        assert_eq!(
            field_into_pg_type(&oid_alias_field("oid")).unwrap(),
            Type::OID
        );
        assert_eq!(
            field_into_pg_type(&oid_alias_field("regproc")).unwrap(),
            Type::REGPROC
        );
        assert_eq!(
            field_into_pg_type(&oid_alias_field("regprocedure")).unwrap(),
            Type::REGPROCEDURE
        );
        assert_eq!(
            field_into_pg_type(&oid_alias_field("regclass")).unwrap(),
            Type::REGCLASS
        );
        assert_eq!(
            field_into_pg_type(&oid_alias_field("regtype")).unwrap(),
            Type::REGTYPE
        );

        // The remaining recognized oid-alias kinds:
        assert_eq!(
            field_into_pg_type(&oid_alias_field("regoper")).unwrap(),
            Type::REGOPER
        );
        assert_eq!(
            field_into_pg_type(&oid_alias_field("regoperator")).unwrap(),
            Type::REGOPERATOR
        );
        assert_eq!(
            field_into_pg_type(&oid_alias_field("regnamespace")).unwrap(),
            Type::REGNAMESPACE
        );
        assert_eq!(
            field_into_pg_type(&oid_alias_field("regrole")).unwrap(),
            Type::REGROLE
        );
        assert_eq!(
            field_into_pg_type(&oid_alias_field("regconfig")).unwrap(),
            Type::REGCONFIG
        );
        assert_eq!(
            field_into_pg_type(&oid_alias_field("regdictionary")).unwrap(),
            Type::REGDICTIONARY
        );
        assert_eq!(
            field_into_pg_type(&oid_alias_field("regcollation")).unwrap(),
            Type::REGCOLLATION
        );
    }

    #[test]
    fn oid_alias_metadata_reports_correct_oid() {
        // Issue #384: clients key off the RowDescription type OID, not just the
        // Type variant. Pin the OIDs called out explicitly in the issue.
        assert_eq!(
            field_into_pg_type(&oid_alias_field("regtype"))
                .unwrap()
                .oid(),
            2206
        );
        assert_eq!(
            field_into_pg_type(&oid_alias_field("regclass"))
                .unwrap()
                .oid(),
            2205
        );
        assert_eq!(
            field_into_pg_type(&oid_alias_field("regprocedure"))
                .unwrap()
                .oid(),
            2202
        );
        assert_eq!(
            field_into_pg_type(&oid_alias_field("regproc"))
                .unwrap()
                .oid(),
            24
        );
        assert_eq!(
            field_into_pg_type(&oid_alias_field("oid")).unwrap().oid(),
            26
        );
    }

    #[test]
    fn unknown_oid_alias_metadata_falls_back_to_int4() {
        let field = oid_alias_field("not_a_real_alias");
        assert_eq!(field_into_pg_type(&field).unwrap(), Type::INT4);
    }

    #[test]
    fn missing_oid_alias_metadata_is_int4() {
        // An ordinary Int32 column with no pg.oid_alias metadata is unchanged.
        let field = Arc::new(Field::new("c", DataType::Int32, false));
        assert_eq!(field_into_pg_type(&field).unwrap(), Type::INT4);
    }

    #[test]
    fn json_extension_maps_to_json() {
        for data_type in [DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View] {
            let field =
                Arc::new(Field::new("", data_type, true).with_extension_type(Json::default()));
            assert_eq!(field_into_pg_type(&field).unwrap(), Type::JSON);
        }
    }

    #[test]
    fn uuid_extension_maps_to_uuid() {
        let field =
            Arc::new(Field::new("", DataType::FixedSizeBinary(16), true).with_extension_type(Uuid));
        assert_eq!(field_into_pg_type(&field).unwrap(), Type::UUID);
    }

    #[cfg(feature = "pgvector")]
    mod vector {
        use super::*;

        fn vector_field(kind: PgVectorKind) -> Arc<Field> {
            Arc::new(kind.arrow_field(Some(3)))
        }

        #[test]
        fn pg_vector_field_maps_to_custom_vector_type() {
            let ty = field_into_pg_type(&vector_field(PgVectorKind::Vector)).unwrap();
            assert_eq!(ty.name(), "vector");
            assert_eq!(ty.schema(), "public");
            assert_eq!(ty.oid(), PG_VECTOR_TYPE_OID);
        }

        #[test]
        fn pg_halfvec_field_maps_to_custom_halfvec_type() {
            let field = vector_field(PgVectorKind::HalfVec);
            let ty = field_into_pg_type(&field).unwrap();
            assert_eq!(ty.name(), "halfvec");
            assert_eq!(ty.schema(), "public");
            assert_eq!(ty.oid(), PG_HALFVEC_TYPE_OID);
        }

        #[test]
        fn plain_fixed_size_list_stays_float4_array() {
            let field = Arc::new(Field::new(
                "embedding",
                DataType::FixedSizeList(
                    Arc::new(Field::new_list_field(DataType::Float32, true)),
                    3,
                ),
                true,
            ));
            assert_eq!(PgVectorKind::from_field(&field), None);
            assert_eq!(field_into_pg_type(&field).unwrap(), Type::FLOAT4_ARRAY);
        }
    }
}
