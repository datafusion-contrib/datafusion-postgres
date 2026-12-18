//! Catalog introspection queries issued by rust-postgres / tokio-postgres.
//!
//! When a statement's `ParameterDescription` or `RowDescription` carries a
//! type OID the client does not know, tokio-postgres (since 0.7.19, shipped
//! with `postgres` 0.19.15) looks the type up in `pg_catalog.pg_type` from
//! inside `prepare`, with the operator schema pinned via
//! `OPERATOR(pg_catalog.=)` so a `search_path` cannot shadow it. The server
//! must plan those lookups, or every statement touching a non-builtin type
//! fails to prepare. (The live-client path is exercised by `tests/pgvector.rs`,
//! the only in-tree client of a non-builtin OID; it is gated behind the
//! `pgvector` feature, which is why the lookup queries are pinned here too.)

use futures::StreamExt;
use pgwire::api::Type;
use pgwire::api::portal::Format;
use pgwire::api::query::{ExtendedQueryHandler, SimpleQueryHandler};
use pgwire::api::results::Response;
use pgwire::api::stmt::QueryParser;

use datafusion_postgres::testing::*;

/// The lookups from `tokio-postgres-0.7.19/src/prepare.rs`, verbatim, that
/// compare a plain `oid` column with `$1`. The client prepares them without
/// parameter type hints and binds `$1` as an `Oid` (`u32`), which it only
/// knows how to encode as `Type::OID` -- so the server must advertise exactly
/// that, or the binding is rejected client-side.
const OID_KEYED_LOOKUPS: &[&str] = &[
    // TYPEINFO_QUERY
    "SELECT t.typname, t.typtype, t.typelem, r.rngsubtype, t.typbasetype, n.nspname, t.typrelid
FROM pg_catalog.pg_type t
LEFT OUTER JOIN pg_catalog.pg_range r ON r.rngtypid OPERATOR(pg_catalog.=) t.oid
INNER JOIN pg_catalog.pg_namespace n ON t.typnamespace OPERATOR(pg_catalog.=) n.oid
WHERE t.oid OPERATOR(pg_catalog.=) $1
",
    // TYPEINFO_FALLBACK_QUERY (servers without pg_range)
    "SELECT t.typname, t.typtype, t.typelem, NULL::pg_catalog.oid, t.typbasetype, n.nspname, t.typrelid
FROM pg_catalog.pg_type t
INNER JOIN pg_catalog.pg_namespace n ON t.typnamespace OPERATOR(pg_catalog.=) n.oid
WHERE t.oid OPERATOR(pg_catalog.=) $1
",
    // TYPEINFO_ENUM_QUERY
    "SELECT enumlabel
FROM pg_catalog.pg_enum
WHERE enumtypid OPERATOR(pg_catalog.=) $1
ORDER BY enumsortorder
",
    // TYPEINFO_ENUM_FALLBACK_QUERY
    "SELECT enumlabel
FROM pg_catalog.pg_enum
WHERE enumtypid OPERATOR(pg_catalog.=) $1
ORDER BY oid
",
];

/// TYPEINFO_COMPOSITE_QUERY, issued when the looked-up type turns out to be a
/// composite. `pg_attribute.attrelid` is an oid-*alias* (`regclass`) column on
/// this server, so `$1` is advertised as `regclass` rather than `oid` here --
/// a deliberate choice that lets psql bind relation names as strings. Only
/// reachable for a non-builtin OID with a non-zero `typrelid`, which the
/// server does not expose today (Arrow `Struct`s use the builtin `record`
/// OIDs); pinned so the query at least plans.
const COMPOSITE_LOOKUP: &str = "SELECT attname, atttypid
FROM pg_catalog.pg_attribute
WHERE attrelid OPERATOR(pg_catalog.=) $1
AND NOT attisdropped
AND attnum OPERATOR(pg_catalog.>) 0
ORDER BY attnum
";

fn all_lookups() -> Vec<&'static str> {
    OID_KEYED_LOOKUPS
        .iter()
        .copied()
        .chain(std::iter::once(COMPOSITE_LOOKUP))
        .collect()
}

/// The Parse + Describe sequence pgwire runs for the client's `prepare`: every
/// lookup must plan, and the `oid`-keyed ones must advertise `$1` as `oid` so
/// the client's `Oid` binding is accepted.
#[tokio::test]
pub async fn test_tokio_postgres_typeinfo_lookups_prepare() {
    let service = setup_handlers();
    let client = MockClient::new();
    let parser = service.query_parser();

    for sql in all_lookups() {
        let statement = parser
            .parse_sql(&client, sql, &[])
            .await
            .unwrap_or_else(|e| panic!("failed to prepare lookup:\n{sql}\n{e}"))
            .expect("lookup must produce a statement");

        let params = parser
            .get_parameter_types(&statement)
            .unwrap_or_else(|e| panic!("failed to describe parameters of:\n{sql}\n{e}"));
        assert_eq!(params.len(), 1, "exactly one `$1` parameter in:\n{sql}");
        if OID_KEYED_LOOKUPS.contains(&sql) {
            assert_eq!(
                params[0],
                Type::OID,
                "`$1` must be advertised as oid for the client's Oid binding in:\n{sql}"
            );
        }

        parser
            .get_result_schema(&statement, Some(&Format::UnifiedText))
            .unwrap_or_else(|e| panic!("failed to describe result columns of:\n{sql}\n{e}"));
    }
}

/// The lookups must also execute against the catalog and find the type: the
/// `pg_type` row for `int4` (oid 23) is what a statement with an `int4` column
/// would resolve, had the client not known the OID already.
#[tokio::test]
pub async fn test_tokio_postgres_typeinfo_lookups_execute() {
    let service = setup_handlers();
    let mut client = MockClient::new();

    for (sql, expected_rows) in [
        // int4 is a base type: found by the primary and the fallback lookup.
        (OID_KEYED_LOOKUPS[0], 1),
        (OID_KEYED_LOOKUPS[1], 1),
        // int4 is neither an enum nor a relation: the enum and composite
        // lookups run fine but return nothing.
        (OID_KEYED_LOOKUPS[2], 0),
        (OID_KEYED_LOOKUPS[3], 0),
        (COMPOSITE_LOOKUP, 0),
    ] {
        // The simple protocol carries no bound parameters, so inline the oid.
        let sql = sql.replace("$1", "23");
        let mut responses = SimpleQueryHandler::do_query(&service, &mut client, &sql)
            .await
            .unwrap_or_else(|e| panic!("failed to execute lookup:\n{sql}\n{e}"));

        let [Response::Query(query)] = responses.as_mut_slice() else {
            panic!("lookup must return a single query response for:\n{sql}");
        };
        let mut rows = Vec::new();
        while let Some(row) = query.data_rows.next().await {
            rows.push(row.unwrap_or_else(|e| panic!("failed to read a row of:\n{sql}\n{e}")));
        }
        assert_eq!(
            rows.len(),
            expected_rows,
            "unexpected row count for:\n{sql}"
        );
    }
}
