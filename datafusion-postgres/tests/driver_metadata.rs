//! Driver metadata discovery on a live catalog.
use datafusion_postgres::testing::{MockClient, row_texts, scalar_text, setup_handlers};
use pgwire::api::query::SimpleQueryHandler;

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
