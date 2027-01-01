//! Driver metadata discovery on a live catalog.
use datafusion_postgres::testing::{MockClient, row_texts, scalar_text, setup_handlers};
use pgwire::api::Type;
use pgwire::api::query::SimpleQueryHandler;
use pgwire::api::results::Response;

#[tokio::test]
async fn recursive_catalog_lookup_keeps_seeds_separate_and_returns_null_for_missing_keys() {
    let service = setup_handlers();
    let mut client = MockClient::new();
    // Walk array element links, not the domain links used by asyncpg. Selecting
    // the seed instead of the last element would return 1007 and 1009.
    let mut responses = SimpleQueryHandler::do_query(
        &service,
        &mut client,
        "SELECT t.id, (WITH RECURSIVE elements(item, lvl) AS (
            SELECT s.oid AS item, 0 AS lvl FROM pg_type s WHERE s.oid = t.id
            UNION ALL
            SELECT k.typelem, p.lvl + 1 FROM pg_type k, elements p
            WHERE k.oid = p.item AND k.typelem <> 0
         ) SELECT item FROM elements ORDER BY lvl DESC LIMIT 1) AS base
         FROM (VALUES (1007::int4), (1009::int4), (0::int4)) t(id) ORDER BY t.id",
    )
    .await
    .unwrap();
    assert_eq!(
        row_texts(responses.pop().unwrap()).await,
        vec![
            vec![Some("0".into()), None],
            vec![Some("1007".into()), Some("23".into())],
            vec![Some("1009".into()), Some("25".into())],
        ]
    );
}

#[tokio::test]
async fn oid_arrays_and_casts_have_distinct_wire_types() {
    let service = setup_handlers();
    let mut client = MockClient::new();
    let responses = SimpleQueryHandler::do_query(
        &service,
        &mut client,
        "SELECT ARRAY[23,25]::pg_catalog.oid[] AS ids, ARRAY[4,-1]::int4[] AS nums, oid::text AS label
         FROM pg_type WHERE oid = 23;
         SELECT array_agg(oid ORDER BY oid) AS ids, array_agg(typlen::int4 ORDER BY oid) AS nums
         FROM pg_type WHERE oid IN (23,25);
         SELECT '2025-01-02 00:00:00'::timestamp AS naive, '2025-01-02 00:00:00+01'::timestamptz AS aware",
    ).await.unwrap();
    let types = |r: &Response| {
        let Response::Query(query) = r else {
            panic!("expected query")
        };
        query
            .row_schema()
            .iter()
            .map(|f| f.datatype().clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        types(&responses[0]),
        [Type::OID_ARRAY, Type::INT4_ARRAY, Type::TEXT]
    );
    assert_eq!(types(&responses[1]), [Type::OID_ARRAY, Type::INT4_ARRAY]);
    assert_eq!(types(&responses[2]), [Type::TIMESTAMP, Type::TIMESTAMPTZ]);
    let mut iter = responses.into_iter();
    assert_eq!(
        row_texts(iter.next().unwrap()).await,
        vec![vec![
            Some("{23,25}".into()),
            Some("{4,-1}".into()),
            Some("23".into())
        ]]
    );
    assert_eq!(
        row_texts(iter.next().unwrap()).await,
        vec![vec![Some("{23,25}".into()), Some("{4,-1}".into())]]
    );
    assert_eq!(row_texts(iter.next().unwrap()).await.len(), 1);
}

#[tokio::test]
async fn jit_is_consistently_disabled() {
    let service = setup_handlers();
    let mut client = MockClient::new();
    let responses = SimpleQueryHandler::do_query(
        &service,
        &mut client,
        "SHOW jit; SELECT setting FROM pg_settings WHERE name = 'jit';
         SELECT current_setting('JIT'); SELECT set_config('jit','off',false);
         SELECT set_config('JIT', NULL, true)",
    )
    .await
    .unwrap();
    assert_eq!(responses.len(), 5);
    for response in responses {
        assert_eq!(scalar_text(response).await, "off");
    }
}

#[tokio::test]
async fn catalog_arrays_and_regproc_comparisons_return_values_not_just_empty_results() {
    let service = setup_handlers();
    let mut client = MockClient::new();
    let mut responses = SimpleQueryHandler::do_query(
        &service,
        &mut client,
        "SELECT (keys).x, (keys).n FROM
            (SELECT information_schema._pg_expandarray(ARRAY[5,9]) AS keys) k ORDER BY 2;
         SELECT count(*) FROM pg_index WHERE array_upper(indkey, 1) > 0;
         SELECT t.typname, p.proname, t.typinput = 'pg_catalog.array_in'::regproc AS is_array
         FROM pg_type t JOIN pg_proc p ON p.oid = t.typreceive
         WHERE t.oid = to_regtype('pg_catalog._int4') AND pg_type_is_visible(t.oid);
         SELECT rngsubtype FROM pg_range WHERE rngtypid =
            (SELECT rngtypid FROM pg_range r WHERE r.rngmultitypid = pg_range.rngmultitypid)
            AND rngtypid = 3904",
    )
    .await
    .unwrap();
    assert_eq!(scalar_text(responses.pop().unwrap()).await, "23");
    assert_eq!(
        row_texts(responses.pop().unwrap()).await,
        vec![vec![
            Some("_int4".into()),
            Some("array_recv".into()),
            Some("t".into())
        ]]
    );
    assert!(
        scalar_text(responses.pop().unwrap())
            .await
            .parse::<i64>()
            .unwrap()
            > 0
    );
    assert_eq!(
        row_texts(responses.pop().unwrap()).await,
        vec![
            vec![Some("5".into()), Some("1".into())],
            vec![Some("9".into()), Some("2".into())]
        ]
    );
}

#[tokio::test]
async fn type_lookup_distinguishes_unknown_names_and_array_oids() {
    let service = setup_handlers();
    let mut client = MockClient::new();
    let mut responses = SimpleQueryHandler::do_query(
        &service,
        &mut client,
        "SELECT to_regtype('integer'), to_regtype('int4[]'), to_regtype('no_such_type'),
                pg_type_is_visible(23), pg_type_is_visible(-1), pg_type_is_visible(NULL)",
    )
    .await
    .unwrap();
    assert_eq!(
        row_texts(responses.pop().unwrap()).await,
        vec![vec![
            Some("23".into()),
            Some("1007".into()),
            None,
            Some("t".into()),
            None,
            None,
        ]]
    );
}

#[tokio::test]
async fn custom_like_escape_applies_to_wildcards_and_to_itself() {
    let service = setup_handlers();
    let mut client = MockClient::new();
    let mut responses = SimpleQueryHandler::do_query(
        &service,
        &mut client,
        "SELECT 'pg_catalog' LIKE 'pg/_%' ESCAPE '/', 'pgtest' LIKE 'pg/_%' ESCAPE '/',
                'A/b' ILIKE 'a//%' ESCAPE '/', 'a%b' LIKE 'a!%b' ESCAPE '!',
                'ab' LIKE 'a%' ESCAPE '', 'x' LIKE NULL ESCAPE '/'",
    )
    .await
    .unwrap();
    assert_eq!(
        row_texts(responses.pop().unwrap()).await,
        vec![vec![
            Some("t".into()),
            Some("f".into()),
            Some("t".into()),
            Some("t".into()),
            Some("t".into()),
            None,
        ]]
    );
}

#[tokio::test]
async fn information_schema_exposes_live_postgres_types_and_one_based_positions() {
    let service = setup_handlers();
    let mut client = MockClient::new();
    let mut responses = SimpleQueryHandler::do_query(
        &service,
        &mut client,
        "CREATE TABLE sample(id INT, name TEXT);
         SELECT c.ordinal_position, c.udt_schema, c.udt_name FROM information_schema.columns c
         WHERE table_schema = 'public' AND table_name = 'sample' ORDER BY ordinal_position",
    )
    .await
    .unwrap();
    assert_eq!(
        row_texts(responses.pop().unwrap()).await,
        vec![
            vec![
                Some("1".into()),
                Some("pg_catalog".into()),
                Some("int4".into())
            ],
            vec![
                Some("2".into()),
                Some("pg_catalog".into()),
                Some("text".into())
            ],
        ]
    );
}

#[tokio::test]
async fn datetime_templates_follow_postgres_syntax() {
    let service = setup_handlers();
    let mut client = MockClient::new();
    // Expected values recorded from PostgreSQL 18.4. DataFusion's own to_char,
    // to_date and to_timestamp take chrono `%Y` patterns, so before this
    // change the first query returned the literal text `YYYY-MM-DD` and the
    // second failed to parse.
    let mut responses = SimpleQueryHandler::do_query(
        &service,
        &mut client,
        "SELECT to_char(date '2025-01-02', 'YYYY-MM-DD'), \
                to_char(timestamp '2025-01-02 13:04:05', 'DD Mon YYYY HH12:MI AM'), \
                to_char(date '2025-01-02', '%Y/%m/%d'); \
         SELECT to_date('02/01/2025', 'DD/MM/YYYY')::text, \
                to_date('January 2, 2025', 'Month DD, YYYY')::text, \
                to_timestamp('2025-01-02 01:04:05 PM', 'YYYY-MM-DD HH12:MI:SS PM')::text; \
         SELECT to_char(date '2025-01-02', NULL), to_date(NULL, 'YYYY-MM-DD'), \
                to_date('2025-01-02', NULL); \
         SELECT to_char(date '2025-01-02', 'DDth'), to_char(date '2025-01-02', 'RM'), \
                to_char(date '2025-01-02', 'W'), to_char(date '2025-01-08', 'W')",
    )
    .await
    .unwrap();
    assert_eq!(
        row_texts(responses.pop().unwrap()).await,
        vec![vec![
            Some("02nd".into()),
            Some("I   ".into()),
            Some("1".into()),
            Some("2".into()),
        ]]
    );
    assert_eq!(
        row_texts(responses.pop().unwrap()).await,
        vec![vec![None, None, None]]
    );
    assert_eq!(
        row_texts(responses.pop().unwrap()).await,
        vec![vec![
            Some("2025-01-02".into()),
            Some("2025-01-02".into()),
            // to_timestamp returns timestamptz, rendered like every other
            // timestamptz value the server emits.
            Some("2025-01-02T13:04:05Z".into()),
        ]]
    );
    assert_eq!(
        row_texts(responses.pop().unwrap()).await,
        vec![vec![
            Some("2025-01-02".into()),
            Some("02 Jan 2025 01:04 PM".into()),
            // A chrono pattern still goes to DataFusion's own to_char.
            Some("2025/01/02".into()),
        ]]
    );

    // An unknown keyword is an error naming it, as in PostgreSQL. Over the
    // simple query protocol the failure surfaces while streaming rows.
    let mut responses = SimpleQueryHandler::do_query(
        &service,
        &mut client,
        "SELECT to_char(date '2025-01-02', 'YYYY-BOGUS')",
    )
    .await
    .unwrap();
    let pgwire::api::results::Response::Query(mut query) = responses.pop().unwrap() else {
        panic!("expected a query response");
    };
    use futures::StreamExt;
    let err = query
        .data_rows()
        .next()
        .await
        .unwrap()
        .unwrap_err()
        .to_string();
    assert!(err.contains("BOGUS"), "{err}");
}

#[tokio::test]
async fn array_subquery_builds_an_array_from_the_subquery_rows() {
    let service = setup_handlers();
    let mut client = MockClient::new();
    // Expected values recorded from PostgreSQL 18.4. pgAdmin's object tree
    // and DataGrip gather a table's columns and indexes this way (#178, #165).
    let mut responses = SimpleQueryHandler::do_query(
        &service,
        &mut client,
        "CREATE TABLE t (oid INT, name TEXT); \
         INSERT INTO t VALUES (25, 'b'), (23, 'a'), (23, 'a'), (NULL, NULL); \
         SELECT ARRAY(SELECT oid FROM t WHERE oid IS NOT NULL ORDER BY oid) AS a, \
                ARRAY(SELECT DISTINCT oid FROM t WHERE oid IS NOT NULL ORDER BY oid DESC) AS b, \
                ARRAY(SELECT oid FROM t ORDER BY oid LIMIT 2) AS c, \
                ARRAY(SELECT oid FROM t WHERE oid IS NULL ORDER BY oid LIMIT 1) AS d, \
                ARRAY(SELECT oid FROM t WHERE oid > 100) AS e; \
         SELECT ARRAY(SELECT oid FROM pg_type WHERE oid IN (23, 25) ORDER BY oid) AS a, \
                ARRAY(SELECT typname FROM pg_type WHERE oid IN (23, 25) ORDER BY oid) AS b, \
                ARRAY[1, 2], ARRAY(1), ARRAY(oid) FROM t WHERE oid = 23",
    )
    .await
    .unwrap();
    // The catalog query is the batch's last SELECT; it runs once per matching
    // row of `t` (two rows have oid 23), as a bare `ARRAY(...)` in a FROM-less
    // projection would in PostgreSQL.
    assert_eq!(
        row_texts(responses.pop().unwrap()).await,
        vec![
            vec![
                Some("{23,25}".into()),
                Some("{int4,text}".into()),
                Some("{1,2}".into()),
                Some("{1}".into()),
                Some("{23}".into()),
            ],
            vec![
                Some("{23,25}".into()),
                Some("{int4,text}".into()),
                Some("{1,2}".into()),
                Some("{1}".into()),
                Some("{23}".into()),
            ],
        ]
    );
    assert_eq!(
        row_texts(responses.pop().unwrap()).await,
        vec![vec![
            Some("{23,23,25}".into()),
            Some("{25,23}".into()),
            Some("{23,25}".into()),
            // A single NULL row is one NULL element, not an empty array.
            Some("{NULL}".into()),
            // No rows is an empty array, not NULL.
            Some("{}".into()),
        ]]
    );
}
