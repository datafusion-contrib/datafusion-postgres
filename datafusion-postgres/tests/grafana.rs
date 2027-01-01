use pgwire::api::query::SimpleQueryHandler;

use datafusion_postgres::testing::*;

const GRAFANA_QUERIES: &[&str] = &[
    r#"SELECT
        CASE WHEN
              quote_ident(table_schema) IN (
              SELECT
                CASE WHEN trim(s[i]) = '"$user"' THEN user ELSE trim(s[i]) END
              FROM
                generate_series(
                  array_lower(string_to_array(current_setting('search_path'),','),1),
                  array_upper(string_to_array(current_setting('search_path'),','),1)
                ) as i,
                string_to_array(current_setting('search_path'),',') s
              )
          THEN quote_ident(table_name)
          ELSE quote_ident(table_schema) || '.' || quote_ident(table_name)
        END AS "table"
        FROM information_schema.tables
        WHERE quote_ident(table_schema) NOT IN ('information_schema',
                                 'pg_catalog',
                                 '_timescaledb_cache',
                                 '_timescaledb_catalog',
                                 '_timescaledb_internal',
                                 '_timescaledb_config',
                                 'timescaledb_information',
                                 'timescaledb_experimental')
        ORDER BY CASE WHEN
              quote_ident(table_schema) IN (
              SELECT
                CASE WHEN trim(s[i]) = '"$user"' THEN user ELSE trim(s[i]) END
              FROM
                generate_series(
                  array_lower(string_to_array(current_setting('search_path'),','),1),
                  array_upper(string_to_array(current_setting('search_path'),','),1)
                ) as i,
                string_to_array(current_setting('search_path'),',') s
              ) THEN 0 ELSE 1 END, 1"#,
    r#"SELECT quote_ident(column_name) AS "column", data_type AS "type"
        FROM information_schema.columns
        WHERE
          CASE WHEN array_length(parse_ident('public.games'),1) = 2
            THEN quote_ident(table_schema) = (parse_ident('public.games'))[1]
              AND quote_ident(table_name) = (parse_ident('public.games'))[2]
            ELSE quote_ident(table_name) = 'public.games'
              AND
              quote_ident(table_schema) IN (
              SELECT
                CASE WHEN trim(s[i]) = '"$user"' THEN user ELSE trim(s[i]) END
              FROM
                generate_series(
                  array_lower(string_to_array(current_setting('search_path'),','),1),
                  array_upper(string_to_array(current_setting('search_path'),','),1)
                ) as i,
                string_to_array(current_setting('search_path'),',') s
              )
          END"#,
];

#[tokio::test]
async fn search_path_controls_table_names_and_order_per_connection() {
    let service = setup_handlers();
    let mut client = MockClient::new();
    let mut other = MockClient::new();
    service
        .do_query(
            &mut client,
            "CREATE TABLE games (id INT);
             CREATE SCHEMA analytics;
             CREATE TABLE analytics.events (id INT)",
        )
        .await
        .unwrap();

    let tables = async |client: &mut MockClient| {
        let response = service
            .do_query(client, GRAFANA_QUERIES[0])
            .await
            .unwrap()
            .remove(0);
        row_texts(response)
            .await
            .into_iter()
            .map(|row| {
                assert_eq!(row.len(), 1, "sort keys must not leak into the result");
                row[0].clone().unwrap()
            })
            .collect::<Vec<_>>()
    };
    // Both CASE expressions in the real query must use the search path.
    let default_order = ["games", "analytics.events"];
    assert_eq!(tables(&mut client).await, default_order);
    service
        .do_query(&mut client, "SET search_path TO missing, analytics")
        .await
        .unwrap();
    assert_eq!(tables(&mut client).await, ["events", "public.games"]);
    assert_eq!(tables(&mut other).await, default_order);
    service
        .do_query(&mut client, "RESET search_path")
        .await
        .unwrap();
    assert_eq!(tables(&mut client).await, default_order);
}

#[tokio::test]
async fn current_setting_reads_session_options_and_honors_missing_ok() {
    let service = setup_handlers();
    let mut client = MockClient::new();
    let mut results = service
        .do_query(
            &mut client,
            "SET search_path = 'analytics';
             SET TIME ZONE 'Asia/Shanghai';
             SELECT current_setting(name, true) FROM
                (VALUES ('SEARCH_PATH'), ('TimeZone'), ('unknown'), (NULL)) AS s(name);
             SELECT current_setting('search_path', NULL)",
        )
        .await
        .unwrap();
    assert_eq!(row_texts(results.pop().unwrap()).await, vec![vec![None]]);
    assert_eq!(
        row_texts(results.pop().unwrap()).await,
        vec![
            vec![Some("analytics".into())],
            vec![Some("Asia/Shanghai".into())],
            vec![None],
            vec![None],
        ]
    );
    // The error can surface during constant folding or when the response
    // stream is first polled.
    use futures::TryStreamExt;
    use pgwire::api::results::Response;
    let error = match service
        .do_query(&mut client, "SELECT current_setting('unknown')")
        .await
    {
        Err(error) => error,
        Ok(mut responses) => {
            let Response::Query(mut query) = responses.remove(0) else {
                panic!("expected a query response");
            };
            query.data_rows().try_next().await.unwrap_err()
        }
    };
    assert!(
        error
            .to_string()
            .contains("unrecognized configuration parameter")
    );
}

#[tokio::test]
pub async fn test_grafana_sql() {
    env_logger::init();
    let service = setup_handlers();
    let mut client = MockClient::new();

    for query in GRAFANA_QUERIES {
        SimpleQueryHandler::do_query(&service, &mut client, query)
            .await
            .unwrap_or_else(|e| panic!("failed to run sql: {query}\n{e}"));
    }
}
