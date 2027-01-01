use datafusion::prelude::{DataFrame, SessionContext};
use datafusion::sql::sqlparser::ast::Statement;
use pgwire::api::ClientInfo;
use pgwire::error::{PgWireError, PgWireResult};

// Metadata keys for session-level settings
const METADATA_STATEMENT_TIMEOUT: &str = "statement_timeout_ms";
const METADATA_TIMEZONE: &str = "timezone";

/// Run `query` against `session_context`, honoring the client's
/// `statement_timeout` (mapping expiry to the `57014` query-canceled error).
///
/// Shared by the default simple-query path and by query hooks that execute a
/// rewritten statement themselves (e.g. the pgvector `INSERT` hook).
pub(crate) async fn execute_statement<C>(
    client: &C,
    session_context: &SessionContext,
    query: &str,
) -> PgWireResult<DataFrame>
where
    C: ClientInfo + ?Sized,
{
    run_with_timeout(client, crate::session::sql(session_context, query)).await
}

/// Execute an already parsed statement, as the extended protocol does, so the
/// simple protocol applies the SQL compatibility rewrites just the same.
///
/// Re-parsing the rewritten statement's text would undo any rewrite that does
/// not survive a round trip: sqlparser folds `ARRAY((SELECT ...))` back into
/// its dedicated subquery-argument form, which DataFusion's planner drops.
pub(crate) async fn execute_parsed<C>(
    client: &C,
    session_context: &SessionContext,
    statement: Statement,
) -> PgWireResult<DataFrame>
where
    C: ClientInfo + ?Sized,
{
    let (state, config) = crate::session::planning_state(session_context);
    let plan = async {
        let plan = state
            .statement_to_plan(datafusion::sql::parser::Statement::Statement(Box::new(
                statement,
            )))
            .await?;
        let plan = crate::session::refresh_plan(plan, &config)?;
        crate::session::execute_plan(session_context, plan).await
    };
    run_with_timeout(client, plan).await
}

async fn run_with_timeout<C, Fut>(client: &C, run: Fut) -> PgWireResult<DataFrame>
where
    C: ClientInfo + ?Sized,
    Fut: std::future::Future<Output = datafusion::error::Result<DataFrame>>,
{
    let result = match get_statement_timeout(client) {
        Some(duration) => {
            tokio::time::timeout(duration, run).await.map_err(|_| {
                PgWireError::UserError(Box::new(pgwire::error::ErrorInfo::new(
                    "ERROR".to_string(),
                    "57014".to_string(), // query_canceled error code
                    "canceling statement due to statement timeout".to_string(),
                )))
            })?
        }
        None => run.await,
    };

    result.map_err(|e| PgWireError::ApiError(Box::new(e)))
}

/// Get statement timeout from client metadata
pub fn get_statement_timeout<C>(client: &C) -> Option<std::time::Duration>
where
    C: ClientInfo + ?Sized,
{
    client
        .metadata()
        .get(METADATA_STATEMENT_TIMEOUT)
        .and_then(|s| s.parse::<u64>().ok())
        .map(std::time::Duration::from_millis)
}

/// Set statement timeout in client metadata
pub fn set_statement_timeout<C>(client: &mut C, timeout: Option<std::time::Duration>)
where
    C: ClientInfo + ?Sized,
{
    let metadata = client.metadata_mut();
    if let Some(duration) = timeout {
        metadata.insert(
            METADATA_STATEMENT_TIMEOUT.to_string(),
            duration.as_millis().to_string(),
        );
    } else {
        metadata.remove(METADATA_STATEMENT_TIMEOUT);
    }
}

/// Get the time zone from client metadata.
pub fn get_timezone<C>(client: &C) -> Option<&str>
where
    C: ClientInfo + ?Sized,
{
    client.metadata().get(METADATA_TIMEZONE).map(|s| s.as_str())
}

/// Set the time zone in client metadata.
pub fn set_timezone<C>(client: &mut C, timezone: Option<&str>)
where
    C: ClientInfo + ?Sized,
{
    let metadata = client.metadata_mut();
    if let Some(timezone) = timezone {
        metadata.insert(METADATA_TIMEZONE.to_string(), timezone.to_string());
    } else {
        metadata.remove(METADATA_TIMEZONE);
    }
}
