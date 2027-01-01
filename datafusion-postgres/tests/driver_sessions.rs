//! Protocol and SQL prepared statements share the same connection lifecycle.
use datafusion_postgres::testing::{MockClient, scalar_text, setup_handlers};
use pgwire::api::ClientPortalStore;
use pgwire::api::query::{ExtendedQueryHandler, SimpleQueryHandler};
use pgwire::api::store::PortalStore;
use pgwire::messages::extendedquery::Parse;

#[tokio::test]
async fn discard_all_drops_both_kinds_of_prepared_statement_but_reset_does_not() {
    let service = setup_handlers();
    let mut client = MockClient::new();
    service
        .on_parse(
            &mut client,
            Parse::new(Some("wire".into()), "SELECT 42".into(), vec![]),
        )
        .await
        .unwrap();
    let mut responses = SimpleQueryHandler::do_query(
        &service,
        &mut client,
        "PREPARE saved AS SELECT 42; RESET ALL; EXECUTE saved",
    )
    .await
    .unwrap();
    assert_eq!(scalar_text(responses.pop().unwrap()).await, "42");
    assert!(client.portal_store().get_statement("wire").is_some());
    SimpleQueryHandler::do_query(&service, &mut client, "DISCARD ALL")
        .await
        .unwrap();
    assert!(client.portal_store().get_statement("wire").is_none());
    assert!(
        SimpleQueryHandler::do_query(&service, &mut client, "EXECUTE saved")
            .await
            .is_err()
    );
}

#[tokio::test]
async fn deallocate_all_preserves_settings_and_distinguishes_quoted_names() {
    let service = setup_handlers();
    let mut client = MockClient::new();
    let mut responses = SimpleQueryHandler::do_query(
        &service,
        &mut client,
        r#"SET search_path = 'custom';
           PREPARE "all" AS SELECT 1; PREPARE saved AS SELECT 2;
           DEALLOCATE "all"; EXECUTE saved; DEALLOCATE ALL; SHOW search_path"#,
    )
    .await
    .unwrap();
    assert_eq!(scalar_text(responses.pop().unwrap()).await, "custom");
    responses.pop(); // DEALLOCATE ALL
    assert_eq!(scalar_text(responses.pop().unwrap()).await, "2");
    assert!(
        SimpleQueryHandler::do_query(&service, &mut client, "EXECUTE saved")
            .await
            .is_err()
    );
}
