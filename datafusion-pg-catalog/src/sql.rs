mod parser;
pub use parser::PostgresCompatibilityParser;
pub mod rules;

#[cfg(feature = "pgvector")]
use arrow_pg::datatypes::PgVectorKind;
#[cfg(feature = "pgvector")]
use datafusion::sql::sqlparser::ast::DataType as SQLDataType;

/// The pgvector type named by `data_type` (optionally schema-qualified, e.g.
/// `public.halfvec`), if it names one.
#[cfg(feature = "pgvector")]
pub fn vector_kind(data_type: &SQLDataType) -> Option<PgVectorKind> {
    let SQLDataType::Custom(name, _) = data_type else {
        return None;
    };
    PgVectorKind::from_name(&name.0.last()?.as_ident()?.value)
}
