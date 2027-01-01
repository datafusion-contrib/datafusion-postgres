//! Scalar subqueries in projections, end to end through the compat parser
//! and DataFusion (issue #489).

use datafusion_postgres::DfSessionService;
use datafusion_postgres::testing::*;
use pgwire::api::query::SimpleQueryHandler;

/// Run `sql` and return the text of every row.
async fn rows(
    service: &DfSessionService,
    client: &mut MockClient,
    sql: &str,
) -> Vec<Vec<Option<String>>> {
    let mut responses = SimpleQueryHandler::do_query(service, client, sql)
        .await
        .unwrap_or_else(|e| panic!("failed to run sql:\n{sql}\n{e}"));
    assert_eq!(responses.len(), 1, "expected one response for {sql}");
    row_texts(responses.remove(0)).await
}

/// Every query here used to come back as `NULL`: the subquery was mistaken
/// for a correlated one because its column references did not resolve to an
/// explicitly aliased plain table.
#[tokio::test]
async fn uncorrelated_subqueries_return_values() {
    let service = setup_handlers();
    let mut client = MockClient::new();

    // Issue #489: a `VALUES` row source with a column alias.
    let r = rows(
        &service,
        &mut client,
        "SELECT (SELECT max(w.y) FROM (VALUES (1), (5)) AS w(y)) AS top",
    )
    .await;
    assert_eq!(r, vec![vec![Some("5".to_string())]]);

    // A nested subquery's own alias.
    let r = rows(
        &service,
        &mut client,
        "SELECT (SELECT count(*) FROM pg_catalog.pg_type t WHERE t.oid IN \
         (SELECT c.reltype FROM pg_catalog.pg_class c WHERE c.oid = t.typrelid)) AS n",
    )
    .await;
    assert_eq!(r, vec![vec![Some("0".to_string())]]);

    // An unaliased table qualified by its bare name.
    let r = rows(
        &service,
        &mut client,
        "SELECT (SELECT count(*) FROM pg_catalog.pg_namespace WHERE pg_namespace.nspname = 'public') AS n",
    )
    .await;
    assert_eq!(r, vec![vec![Some("1".to_string())]]);
}

/// DataFusion decorrelates an aggregated subquery whose outer references all
/// sit in equality conjuncts; those return real values now. Any other
/// correlated subquery cannot be planned and is `NULL` rather than an error.
#[tokio::test]
async fn correlated_subqueries() {
    let service = setup_handlers();
    let mut client = MockClient::new();

    let r = rows(
        &service,
        &mut client,
        "SELECT relname, (SELECT count(*) FROM pg_catalog.pg_attribute a WHERE a.attrelid = pg_class.oid) AS n \
         FROM pg_catalog.pg_class WHERE relname IN ('pg_class', 'pg_type') ORDER BY 1",
    )
    .await;
    assert_eq!(
        r,
        vec![
            vec![Some("pg_class".to_string()), Some("31".to_string())],
            vec![Some("pg_type".to_string()), Some("32".to_string())],
        ]
    );

    // The same, correlated through a derived table's alias.
    let r = rows(
        &service,
        &mut client,
        "SELECT nspname, (SELECT count(*) FROM (SELECT relnamespace FROM pg_catalog.pg_class) c \
         WHERE c.relnamespace = pg_namespace.oid) AS n \
         FROM pg_catalog.pg_namespace ORDER BY 1 LIMIT 1",
    )
    .await;
    assert_eq!(
        r,
        vec![vec![Some("pg_catalog".to_string()), Some("69".to_string())]]
    );

    // Not aggregated (issue #489 repro 1): DataFusion cannot plan this shape.
    let r = rows(
        &service,
        &mut client,
        "SELECT t.typname, (SELECT n.nspname FROM pg_catalog.pg_namespace n WHERE n.oid = t.typnamespace) AS nsp \
         FROM pg_catalog.pg_type t ORDER BY 1 LIMIT 1",
    )
    .await;
    assert_eq!(
        r,
        vec![vec![Some("__pg_foreign_data_wrappers".to_string()), None]]
    );
}
