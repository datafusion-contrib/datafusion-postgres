use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::ParamValues;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::logical_expr::LogicalPlan;
use datafusion::prelude::*;
use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser;
use log::info;
use pgwire::api::auth::StartupHandler;
use pgwire::api::auth::noop::NoopStartupHandler;
use pgwire::api::cancel::{CancelHandler, DefaultCancelHandler};
use pgwire::api::portal::{Format, Portal};
use pgwire::api::query::{ExtendedQueryHandler, SimpleQueryHandler};
use pgwire::api::results::{FieldInfo, Response, Tag};
use pgwire::api::stmt::{QueryParser, StoredStatement};
use pgwire::api::store::PortalStore;
use pgwire::api::{
    ClientInfo, ClientPortalStore, ConnectionManager, ErrorHandler, PgWireServerHandlers, Type,
};
use pgwire::error::{PgWireError, PgWireResult};
use pgwire::messages::PgWireBackendMessage;
use pgwire::messages::extendedquery::{
    Close, CloseComplete, Parse, ParseComplete, TARGET_TYPE_BYTE_PORTAL, TARGET_TYPE_BYTE_STATEMENT,
};
use pgwire::messages::response::TransactionStatus;
use pgwire::messages::simplequery::Query;
use pgwire::messages::startup::ParameterStatus;
use pgwire::types::format::FormatOptions;

use crate::hooks::QueryHook;
use crate::hooks::cursor::CursorStatementHook;
use crate::hooks::set_show::{SetShowHook, session_time_zone};
use crate::hooks::transactions::TransactionStatementHook;
use crate::session::{execute_plan, refresh_plan, session_for, startup_timezone};
use crate::{client, planner};
use arrow_pg::datatypes::df;
use arrow_pg::datatypes::{arrow_schema_to_pg_fields, into_pg_type};
use datafusion_pg_catalog::sql::PostgresCompatibilityParser;

/// Simple startup handler that does no authentication
pub struct SimpleStartupHandler {
    connection_manager: Arc<ConnectionManager>,
    /// The template's `datafusion.execution.time_zone`: the zone connections
    /// run in unless their startup parameters say otherwise.
    default_time_zone: Option<String>,
}

#[async_trait::async_trait]
impl NoopStartupHandler for SimpleStartupHandler {
    fn connection_manager(&self) -> Option<Arc<ConnectionManager>> {
        Some(self.connection_manager.clone())
    }

    /// Report the time zone the connection will run in.
    ///
    /// pgwire's default startup parameters carry a placeholder `TimeZone`
    /// (`Etc/UTC`) that ignores both the template and a `TimeZone` startup
    /// parameter (JDBC sends one). Postgres reports GUCs set from startup
    /// parameters; this `ParameterStatus`, sent before `ReadyForQuery`, does
    /// the same. An unknown zone is skipped here and ignored when the
    /// connection's session is created, so both always agree.
    async fn post_startup<C>(
        &self,
        client: &mut C,
        message: pgwire::messages::PgWireFrontendMessage,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + futures::Sink<PgWireBackendMessage> + Unpin + Send,
        C::Error: std::fmt::Debug,
        PgWireError: From<<C as futures::Sink<PgWireBackendMessage>>::Error>,
    {
        use futures::SinkExt;

        if !matches!(message, pgwire::messages::PgWireFrontendMessage::Startup(_)) {
            return Ok(());
        }
        let zone = startup_timezone(client)
            .filter(|zone| {
                zone.parse::<datafusion::common::config::ConfigTimeZone>()
                    .is_ok()
            })
            .map(str::to_owned)
            .or_else(|| self.default_time_zone.clone());
        client
            .send(PgWireBackendMessage::ParameterStatus(ParameterStatus::new(
                "TimeZone".to_owned(),
                zone.unwrap_or_else(|| "UTC".to_owned()),
            )))
            .await?;
        Ok(())
    }
}

pub struct HandlerFactory {
    pub session_service: Arc<DfSessionService>,
    cancel_handler: Arc<DefaultCancelHandler>,
    startup_handler: Arc<SimpleStartupHandler>,
}

impl HandlerFactory {
    pub fn new_with_hooks(
        session_context: Arc<SessionContext>,
        query_hooks: Vec<Arc<dyn QueryHook>>,
    ) -> Self {
        let default_time_zone = session_time_zone(&session_context);
        let session_service = Arc::new(DfSessionService::new_with_hooks(
            session_context,
            query_hooks,
        ));
        let connection_manager = Arc::new(ConnectionManager::new());
        HandlerFactory {
            session_service,
            cancel_handler: Arc::new(DefaultCancelHandler::new(connection_manager.clone())),
            startup_handler: Arc::new(SimpleStartupHandler {
                connection_manager: connection_manager.clone(),
                default_time_zone,
            }),
        }
    }
}

impl PgWireServerHandlers for HandlerFactory {
    fn simple_query_handler(&self) -> Arc<impl SimpleQueryHandler> {
        self.session_service.clone()
    }

    fn extended_query_handler(&self) -> Arc<impl ExtendedQueryHandler> {
        self.session_service.clone()
    }

    fn startup_handler(&self) -> Arc<impl StartupHandler> {
        self.startup_handler.clone()
    }

    fn error_handler(&self) -> Arc<impl ErrorHandler> {
        Arc::new(LoggingErrorHandler)
    }

    fn cancel_handler(&self) -> Arc<impl CancelHandler> {
        self.cancel_handler.clone()
    }
}

struct LoggingErrorHandler;

impl ErrorHandler for LoggingErrorHandler {
    fn on_error<C>(&self, _client: &C, error: &mut PgWireError)
    where
        C: ClientInfo,
    {
        info!("Sending error: {error}")
    }
}

/// The pgwire handler backed by a datafusion `SessionContext`
///
/// The `SessionContext` is used as a *template*: every connection gets its own
/// session derived from it on first use. Tables, views and schemas are shared
/// between all connections, while session settings (`SET`) and prepared
/// statements are private to a connection. Anything that must be visible to
/// every connection -- registered tables, functions, the pg_catalog -- has to
/// be set up on the `SessionContext` *before* connections are served.
///
/// `datafusion.runtime.*` settings are the exception on both counts: they are
/// not private, as DataFusion applies them to the runtime the sessions share
/// (see the `session` module).
pub struct DfSessionService {
    session_template: Arc<SessionContext>,
    parser: Arc<Parser>,
    query_hooks: Vec<Arc<dyn QueryHook>>,
}

impl DfSessionService {
    pub fn new(session_context: Arc<SessionContext>) -> DfSessionService {
        Self::new_with_hooks(session_context, default_query_hooks())
    }

    /// `session_context` is the template every connection's session is derived
    /// from; see the type-level documentation.
    pub fn new_with_hooks(
        session_context: Arc<SessionContext>,
        query_hooks: Vec<Arc<dyn QueryHook>>,
    ) -> DfSessionService {
        let parser = Arc::new(Parser {
            session_template: session_context.clone(),
            sql_parser: PostgresCompatibilityParser::new(),
            query_hooks: query_hooks.clone(),
        });
        DfSessionService {
            session_template: session_context,
            parser,
            query_hooks,
        }
    }

    /// The session of the connection behind `client`: private to the
    /// connection, created from the template on first use. Not `async`, so
    /// that the `&dyn ClientInfo` is not held across the `await`.
    fn session_for<'a>(
        &'a self,
        client: &'a dyn ClientInfo,
    ) -> impl std::future::Future<Output = PgWireResult<Arc<SessionContext>>> + Send + 'a {
        session_for(&self.session_template, client)
    }
}

/// The built-in query hooks (cursor, `SET`/`SHOW`, transactions).
///
/// pgvector's `INSERT` hook and expression planner are installed by the
/// `serve*` entry points rather than here, so a `DfSessionService` built by
/// hand is not silently mutated.
pub(crate) fn default_query_hooks() -> Vec<Arc<dyn QueryHook>> {
    vec![
        Arc::new(CursorStatementHook),
        Arc::new(SetShowHook),
        Arc::new(TransactionStatementHook),
    ]
}

// pgwire snapshots transaction status before calling do_query. Its BEGIN
// tag cannot leave a failed transaction, but ROLLBACK TO must. Only resume
// for a parsed rollback-to; invalid names still error and abort as usual.
fn is_rollback_to(stmt: &sqlparser::ast::Statement) -> bool {
    matches!(
        stmt,
        sqlparser::ast::Statement::Rollback {
            savepoint: Some(_),
            ..
        }
    )
}

#[async_trait]
impl SimpleQueryHandler for DfSessionService {
    async fn on_query<C>(&self, client: &mut C, query: Query) -> PgWireResult<()>
    where
        C: ClientInfo
            + ClientPortalStore
            + futures::Sink<PgWireBackendMessage>
            + Unpin
            + Send
            + Sync,
        C::PortalStore: PortalStore,
        C::Error: std::fmt::Debug,
        PgWireError: From<C::Error>,
    {
        if client.transaction_status() == TransactionStatus::Error
            && let Ok(statements) = self.parser.sql_parser.parse(&query.query)
            && statements.first().is_some_and(is_rollback_to)
        {
            client.set_transaction_status(TransactionStatus::Transaction);
        }
        self._on_query(client, query).await
    }

    async fn do_query<C>(&self, client: &mut C, query: &str) -> PgWireResult<Vec<Response>>
    where
        C: ClientInfo
            + ClientPortalStore
            + futures::Sink<PgWireBackendMessage>
            + Unpin
            + Send
            + Sync,
        C::PortalStore: PortalStore,
        C::Error: std::fmt::Debug,
        PgWireError: From<<C as futures::Sink<PgWireBackendMessage>>::Error>,
    {
        log::debug!("Received query: {query}");

        let statements = self
            .parser
            .sql_parser
            .parse(query)
            .map_err(|e| PgWireError::ApiError(Box::new(e)))?;

        // empty query
        if statements.is_empty() {
            return Ok(vec![Response::EmptyQuery]);
        }

        let mut results = vec![];
        'stmt: for statement in statements {
            // The opt-in lasts until `ReadyForQuery`, so it must not leak from
            // an earlier statement of the same query string.
            client.set_cancel_on_disconnect(false);
            // Call query hooks with the parsed statement
            let session_context = self.session_for(client).await?;
            for hook in &self.query_hooks {
                if let Some(result) = hook
                    .handle_simple_query(&statement, &session_context, client)
                    .await
                {
                    let result = result?;
                    // pgwire applies the tags only after the whole batch has
                    // run. Following statements (SAVEPOINT, DISCARD ALL) need
                    // to see BEGIN/COMMIT in the same simple query already.
                    match &result {
                        Response::TransactionStart(_) => client.set_transaction_status(
                            client.transaction_status().to_in_transaction_state(),
                        ),
                        Response::TransactionEnd(_) => client
                            .set_transaction_status(client.transaction_status().to_idle_state()),
                        _ => {}
                    }
                    results.push(result);
                    continue 'stmt;
                }
            }

            let query = statement.to_string();
            let df = client::execute_statement(client, &session_context, &query).await?;
            client.set_cancel_on_disconnect(is_side_effect_free(df.logical_plan()));

            if matches!(statement, sqlparser::ast::Statement::Insert(_)) {
                let resp = map_rows_affected_for_insert(&df).await?;
                results.push(resp);
            } else {
                // For non-INSERT queries, return a regular Query response
                let format_options =
                    Arc::new(FormatOptions::from_client_metadata(client.metadata()));
                let resp =
                    df::encode_dataframe(df, &Format::UnifiedText, Some(format_options)).await?;
                results.push(Response::Query(resp));
            }
        }
        Ok(results)
    }
}

// pgwire's PortalStore exposes clear_portals but only individual statement
// removal. Track live names, not plans, to implement DISCARD ALL on a pooled
// connection. A normal RESET ALL must *not* evict these statements.
#[derive(Default)]
struct WireStatements(Mutex<HashSet<String>>);

pub(crate) fn clear_wire_statements(client: &dyn crate::hooks::HookClient) {
    if let Some(names) = client.session_extensions().get::<WireStatements>() {
        for name in names.0.lock().unwrap().drain() {
            client.portal_store().rm_statement(&name);
        }
    }
}

#[async_trait]
impl ExtendedQueryHandler for DfSessionService {
    type Statement = (String, Option<(sqlparser::ast::Statement, LogicalPlan)>);
    type QueryParser = Parser;

    fn query_parser(&self) -> Arc<Self::QueryParser> {
        self.parser.clone()
    }

    async fn on_parse<C>(&self, client: &mut C, message: Parse) -> PgWireResult<()>
    where
        C: ClientInfo
            + ClientPortalStore
            + futures::Sink<PgWireBackendMessage>
            + Unpin
            + Send
            + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: std::fmt::Debug,
        PgWireError: From<C::Error>,
    {
        use futures::SinkExt;
        let stmt = StoredStatement::parse(client, &message, self.query_parser()).await?;
        let name = message
            .name
            .unwrap_or_else(|| pgwire::api::DEFAULT_NAME.to_owned());
        match stmt {
            Some(stmt) => client.portal_store().put_statement(Arc::new(stmt)),
            None => client.portal_store().put_empty_statement(&name),
        }
        client
            .session_extensions()
            .get_or_insert_with(WireStatements::default)
            .0
            .lock()
            .unwrap()
            .insert(name);
        client
            .send(PgWireBackendMessage::ParseComplete(ParseComplete::new()))
            .await?;
        Ok(())
    }

    async fn on_execute<C>(
        &self,
        client: &mut C,
        message: pgwire::messages::extendedquery::Execute,
    ) -> PgWireResult<()>
    where
        C: ClientInfo
            + ClientPortalStore
            + futures::Sink<PgWireBackendMessage>
            + Unpin
            + Send
            + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: std::fmt::Debug,
        PgWireError: From<C::Error>,
    {
        if client.transaction_status() == TransactionStatus::Error
            && let Some(pgwire::api::store::Entry::Value(portal)) = client
                .portal_store()
                .get_portal(message.name.as_deref().unwrap_or(pgwire::api::DEFAULT_NAME))
            && let Some((stmt, _)) = &portal.statement.statement.1
            && is_rollback_to(stmt)
        {
            client.set_transaction_status(TransactionStatus::Transaction);
        }
        self._on_execute(client, message).await
    }

    async fn on_close<C>(&self, client: &mut C, message: Close) -> PgWireResult<()>
    where
        C: ClientInfo
            + ClientPortalStore
            + futures::Sink<PgWireBackendMessage>
            + Unpin
            + Send
            + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: std::fmt::Debug,
        PgWireError: From<C::Error>,
    {
        use futures::SinkExt;
        let name = message.name.as_deref().unwrap_or(pgwire::api::DEFAULT_NAME);
        match message.target_type {
            TARGET_TYPE_BYTE_STATEMENT => {
                client.portal_store().rm_statement(name);
                if let Some(names) = client.session_extensions().get::<WireStatements>() {
                    names.0.lock().unwrap().remove(name);
                }
            }
            TARGET_TYPE_BYTE_PORTAL => client.portal_store().rm_portal(name),
            _ => return Err(PgWireError::InvalidTargetType(message.target_type)),
        }
        client
            .send(PgWireBackendMessage::CloseComplete(CloseComplete::new()))
            .await?;
        Ok(())
    }

    async fn do_query<C>(
        &self,
        client: &mut C,
        portal: &Portal<Self::Statement>,
        _max_rows: usize,
    ) -> PgWireResult<Response>
    where
        C: ClientInfo
            + ClientPortalStore
            + futures::Sink<PgWireBackendMessage>
            + Unpin
            + Send
            + Sync,
        C::PortalStore: PortalStore,
        C::Error: std::fmt::Debug,
        PgWireError: From<<C as futures::Sink<PgWireBackendMessage>>::Error>,
    {
        let query = &portal.statement.statement.0;
        log::debug!("Received execute extended query: {query}");
        // Set on every `Execute`: the opt-in lasts until `Sync`, across the
        // other portals executed in the same pipeline.
        client.set_cancel_on_disconnect(matches!(
            &portal.statement.statement,
            (_, Some((_, plan))) if is_side_effect_free(plan)
        ));

        let session_context = self.session_for(client).await?;
        if let (_, Some((statement, plan))) = &portal.statement.statement {
            let param_types = planner::get_inferred_parameter_types(plan)
                .map_err(|e| PgWireError::ApiError(Box::new(e)))?;
            let wire_types = parameter_wire_types(plan)?;
            let wire_type_refs: Vec<Option<&Type>> = wire_types.iter().map(Some).collect();
            let inferenced: Vec<Option<DataType>> =
                planner::ordered_parameter_entries(&param_types)
                    .into_iter()
                    .map(|(_, datatype)| datatype)
                    .collect();
            let inferenced_refs: Vec<Option<&DataType>> = inferenced
                .iter()
                .map(|datatype| datatype.as_ref())
                .collect();

            let param_values: ParamValues = df::deserialize_parameters_with_server_types(
                portal,
                &inferenced_refs,
                &wire_type_refs,
            )?;

            let refreshed = refresh_plan(plan.clone(), session_context.state().config_options())
                .map_err(|e| PgWireError::ApiError(Box::new(e)))?;
            check_cached_schema(plan, &refreshed)?;
            for hook in &self.query_hooks {
                if let Some(result) = hook
                    .handle_extended_query(
                        statement,
                        &refreshed,
                        &param_values,
                        &session_context,
                        client,
                    )
                    .await
                {
                    return result;
                }
            }

            let dataframe = if matches!(statement, sqlparser::ast::Statement::Execute { .. }) {
                // Resolve the name again: it may have been deallocated or
                // replaced since the client described this portal.
                let df = client::execute_statement(client, &session_context, query).await?;
                check_cached_schema(plan, df.logical_plan())?;
                df
            } else {
                let plan = refreshed
                    .replace_params_with_values(&param_values)
                    .map_err(|e| PgWireError::ApiError(Box::new(e)))?;
                let timeout = client::get_statement_timeout(client);
                if let Some(timeout_duration) = timeout {
                    tokio::time::timeout(timeout_duration, execute_plan(&session_context, plan))
                        .await
                        .map_err(|_| {
                            PgWireError::UserError(Box::new(pgwire::error::ErrorInfo::new(
                                "ERROR".to_string(),
                                "57014".to_string(), // query_canceled error code
                                "canceling statement due to statement timeout".to_string(),
                            )))
                        })?
                        .map_err(|e| PgWireError::ApiError(Box::new(e)))?
                } else {
                    execute_plan(&session_context, plan)
                        .await
                        .map_err(|e| PgWireError::ApiError(Box::new(e)))?
                }
            };

            if matches!(statement, sqlparser::ast::Statement::Insert(_)) {
                let resp = map_rows_affected_for_insert(&dataframe).await?;

                Ok(resp)
            } else {
                // For non-INSERT queries, return a regular Query response
                let format_options =
                    Arc::new(FormatOptions::from_client_metadata(client.metadata()));
                let resp = df::encode_dataframe(
                    dataframe,
                    &portal.result_column_format,
                    Some(format_options),
                )
                .await?;
                Ok(Response::Query(resp))
            }
        } else {
            Ok(Response::EmptyQuery)
        }
    }
}

/// A driver may already have cached the RowDescription from Parse. A zone
/// change is fine, but timestamp and timestamptz have different wire OIDs.
fn check_cached_schema(cached: &LogicalPlan, current: &LogicalPlan) -> PgWireResult<()> {
    if cached.schema() == current.schema() {
        return Ok(());
    }
    let fields = |p: &LogicalPlan| {
        arrow_schema_to_pg_fields(p.schema().as_arrow(), &Format::UnifiedText, None)
    };
    if fields(cached)?
        .iter()
        .map(FieldInfo::datatype)
        .ne(fields(current)?.iter().map(FieldInfo::datatype))
    {
        return Err(PgWireError::UserError(Box::new(
            pgwire::error::ErrorInfo::new(
                "ERROR".into(),
                "0A000".into(),
                "cached plan must not change result type".into(),
            ),
        )));
    }
    Ok(())
}

/// Whether running `plan` only reads data, so that abandoning it midway
/// leaves no partial writes or half-applied session changes behind.
fn is_side_effect_free(plan: &LogicalPlan) -> bool {
    let walk = plan.apply_with_subqueries(|node| {
        Ok(match node {
            // Unlike `EXPLAIN ANALYZE`, `EXPLAIN` only plans its input.
            LogicalPlan::Explain(_) => TreeNodeRecursion::Jump,
            LogicalPlan::Dml(_)
            | LogicalPlan::Ddl(_)
            | LogicalPlan::Copy(_)
            | LogicalPlan::Statement(_)
            | LogicalPlan::Extension(_) => TreeNodeRecursion::Stop,
            _ => TreeNodeRecursion::Continue,
        })
    });
    // `Stop` is only returned when the walk was cut short by a side effect.
    !matches!(walk, Ok(TreeNodeRecursion::Stop))
}

pub(crate) async fn map_rows_affected_for_insert(df: &DataFrame) -> PgWireResult<Response> {
    // For INSERT queries, we need to execute the query to get the row count
    // and return an Execution response with the proper tag
    let result = df
        .clone()
        .collect()
        .await
        .map_err(|e| PgWireError::ApiError(Box::new(e)))?;

    // Extract count field from the first batch
    let rows_affected = result
        .first()
        .and_then(|batch| batch.column_by_name("count"))
        .and_then(|col| {
            col.as_any()
                .downcast_ref::<datafusion::arrow::array::UInt64Array>()
        })
        .map_or(0, |array| array.value(0) as usize);

    // Create INSERT tag with the affected row count
    let tag = Tag::new("INSERT").with_oid(0).with_rows(rows_affected);
    Ok(Response::Execution(tag))
}

pub struct Parser {
    session_template: Arc<SessionContext>,
    sql_parser: PostgresCompatibilityParser,
    query_hooks: Vec<Arc<dyn QueryHook>>,
}

#[async_trait]
impl QueryParser for Parser {
    type Statement = (String, Option<(sqlparser::ast::Statement, LogicalPlan)>);

    async fn parse_sql<C>(
        &self,
        client: &C,
        sql: &str,
        _types: &[Option<Type>],
    ) -> PgWireResult<Option<Self::Statement>>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        log::debug!("Received parse extended query: {sql}");
        let mut statements = self
            .sql_parser
            .parse(sql)
            .map_err(|e| PgWireError::ApiError(Box::new(e)))?;
        if statements.is_empty() {
            return Ok(None);
        }

        let statement = statements.remove(0);
        let query = statement.to_string();

        let context = session_for(&self.session_template, client).await?;
        let state = context.state();

        for hook in &self.query_hooks {
            if let Some(logical_plan) = hook
                .handle_extended_parse_query(&statement, &context, client)
                .await
            {
                return Ok(Some((query, Some((statement, logical_plan?)))));
            }
        }

        let logical_plan = state
            .statement_to_plan(Statement::Statement(Box::new(statement.clone())))
            .await
            .and_then(|plan| refresh_plan(plan, state.config_options()))
            .map_err(|e| PgWireError::ApiError(Box::new(e)))?;
        // The EXECUTE statement itself has an empty schema. DataFusion's
        // EXECUTE just binds the stored plan into a lazy DataFrame, which
        // supplies the actual result schema for Describe without fetching rows.
        let logical_plan = if matches!(
            logical_plan,
            LogicalPlan::Statement(datafusion::logical_expr::Statement::Execute(_))
        ) {
            execute_plan(&context, logical_plan)
                .await
                .map_err(|e| PgWireError::ApiError(Box::new(e)))?
                .into_unoptimized_plan()
        } else {
            logical_plan
        };
        Ok(Some((query, Some((statement, logical_plan)))))
    }

    fn get_parameter_types(&self, stmt: &Self::Statement) -> PgWireResult<Vec<Type>> {
        if let (_, Some((_, plan))) = stmt {
            parameter_wire_types(plan)
        } else {
            Ok(vec![])
        }
    }

    fn get_result_schema(
        &self,
        stmt: &Self::Statement,
        column_format: Option<&Format>,
    ) -> PgWireResult<Vec<FieldInfo>> {
        if let (_, Some((_, plan))) = stmt {
            if !matches!(plan, LogicalPlan::Ddl(_) | LogicalPlan::Dml(_)) {
                let schema = plan.schema();
                let fields = arrow_schema_to_pg_fields(
                    schema.as_arrow(),
                    column_format.unwrap_or(&Format::UnifiedText),
                    None,
                )?;

                Ok(fields)
            } else {
                Ok(vec![])
            }
        } else {
            Ok(vec![])
        }
    }
}

/// The parameter wire types the server reports in `ParameterDescription` for a
/// prepared statement's plan: the physical Arrow type mapping by default, with
/// overrides for semantically-typed columns (`pg.oid_alias` catalog columns,
/// pgvector `vector`, ...).
///
/// The same list is reused when decoding bound parameters at Execute time,
/// because pgwire does not persist the advertised types onto the portal.
fn parameter_wire_types(plan: &LogicalPlan) -> PgWireResult<Vec<Type>> {
    let params = planner::get_inferred_parameter_types(plan)
        .map_err(|e| PgWireError::ApiError(Box::new(e)))?;
    let overrides = planner::parameter_override_types(plan);

    let mut types = Vec::with_capacity(params.len());
    for (id, datatype) in planner::ordered_parameter_entries(&params) {
        if let Some(ty) = overrides.get(&id) {
            types.push(ty.clone());
        } else {
            match datatype {
                Some(datatype) => types.push(into_pg_type(&datatype)?),
                None => types.push(Type::UNKNOWN),
            }
        }
    }
    Ok(types)
}

#[cfg(test)]
mod tests {
    use datafusion::prelude::SessionContext;
    use pgwire::messages::PgWireFrontendMessage;

    use super::*;
    use crate::testing::{MockClient, row_texts};

    use crate::hooks::HookClient;

    struct TestHook;

    #[async_trait]
    impl QueryHook for TestHook {
        async fn handle_simple_query(
            &self,
            statement: &sqlparser::ast::Statement,
            _ctx: &SessionContext,
            _client: &mut dyn HookClient,
        ) -> Option<PgWireResult<Response>> {
            if statement.to_string().contains("magic") {
                Some(Ok(Response::EmptyQuery))
            } else {
                None
            }
        }

        async fn handle_extended_parse_query(
            &self,
            _statement: &sqlparser::ast::Statement,
            _session_context: &SessionContext,
            _client: &(dyn ClientInfo + Send + Sync),
        ) -> Option<PgWireResult<LogicalPlan>> {
            None
        }

        async fn handle_extended_query(
            &self,
            _statement: &sqlparser::ast::Statement,
            _logical_plan: &LogicalPlan,
            _params: &ParamValues,
            _session_context: &SessionContext,
            _client: &mut dyn HookClient,
        ) -> Option<PgWireResult<Response>> {
            None
        }
    }

    #[tokio::test]
    async fn test_query_hooks() {
        let hook = TestHook;
        let ctx = SessionContext::new();
        let mut client = MockClient::new();

        // Parse a statement that contains "magic"
        let parser = PostgresCompatibilityParser::new();
        let statements = parser.parse("SELECT magic").unwrap();
        let stmt = &statements[0];

        // Hook should intercept
        let result = hook.handle_simple_query(stmt, &ctx, &mut client).await;
        assert!(result.is_some());

        // Parse a normal statement
        let statements = parser.parse("SELECT 1").unwrap();
        let stmt = &statements[0];

        // Hook should not intercept
        let result = hook.handle_simple_query(stmt, &ctx, &mut client).await;
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_multiple_statements_with_hook_continue() {
        // Bug #227: when a hook returned a result, the code used `break 'stmt`
        // which would exit the entire statement loop, preventing subsequent statements
        // from being processed.
        let session_context = Arc::new(SessionContext::new());

        let hooks: Vec<Arc<dyn QueryHook>> = vec![Arc::new(TestHook)];
        let service = DfSessionService::new_with_hooks(session_context, hooks);

        let mut client = MockClient::new();

        // Mix of queries with hooks and those without
        let query = "SELECT magic; SELECT 1; SELECT magic; SELECT 1";

        let results =
            <DfSessionService as SimpleQueryHandler>::do_query(&service, &mut client, query)
                .await
                .unwrap();

        assert_eq!(results.len(), 4, "Expected 4 responses");

        assert!(matches!(results[0], Response::EmptyQuery));
        assert!(matches!(results[1], Response::Query(_)));
        assert!(matches!(results[2], Response::EmptyQuery));
        assert!(matches!(results[3], Response::Query(_)));
    }

    #[tokio::test]
    async fn test_set_sends_parameter_status_via_sink() {
        use pgwire::messages::PgWireBackendMessage;

        let service = crate::testing::setup_handlers();
        let mut client = MockClient::new();

        let test_cases = vec![
            ("SET datestyle = 'ISO, MDY'", "DateStyle", "ISO, MDY"),
            (
                "SET intervalstyle = 'postgres'",
                "IntervalStyle",
                "postgres",
            ),
            ("SET bytea_output = 'hex'", "bytea_output", "hex"),
            (
                "SET application_name = 'myapp'",
                "application_name",
                "myapp",
            ),
            ("SET search_path = 'public'", "search_path", "public"),
            ("SET extra_float_digits = '2'", "extra_float_digits", "2"),
            (
                "SET TIME ZONE 'America/New_York'",
                "TimeZone",
                "America/New_York",
            ),
        ];

        for (sql, expected_key, expected_value) in test_cases {
            client.sent_messages.clear();

            let responses =
                <DfSessionService as SimpleQueryHandler>::do_query(&service, &mut client, sql)
                    .await
                    .unwrap();

            assert!(
                matches!(responses[0], Response::Execution(_)),
                "Expected SET tag for {sql}"
            );

            let ps_msgs: Vec<_> = client
                .sent_messages()
                .iter()
                .filter_map(|m| match m {
                    PgWireBackendMessage::ParameterStatus(ps) => Some(ps),
                    _ => None,
                })
                .collect();

            assert_eq!(ps_msgs.len(), 1, "Expected 1 ParameterStatus for {sql}");
            assert_eq!(ps_msgs[0].name, expected_key, "Wrong key for {sql}");
            assert_eq!(ps_msgs[0].value, expected_value, "Wrong value for {sql}");
        }
    }

    #[tokio::test]
    async fn test_set_statement_timeout_no_parameter_status() {
        use pgwire::messages::PgWireBackendMessage;

        let service = crate::testing::setup_handlers();
        let mut client = MockClient::new();

        <DfSessionService as SimpleQueryHandler>::do_query(
            &service,
            &mut client,
            "SET statement_timeout TO '5000ms'",
        )
        .await
        .unwrap();

        let has_ps = client
            .sent_messages()
            .iter()
            .any(|m| matches!(m, PgWireBackendMessage::ParameterStatus(_)));

        assert!(!has_ps, "statement_timeout should not send ParameterStatus");
    }

    /// Run `sql` on behalf of `client` and return its single response.
    async fn query(
        service: &DfSessionService,
        client: &mut MockClient,
        sql: &str,
    ) -> PgWireResult<Response> {
        let mut responses =
            <DfSessionService as SimpleQueryHandler>::do_query(service, client, sql).await?;
        assert_eq!(responses.len(), 1, "expected one response for {sql}");
        Ok(responses.remove(0))
    }

    fn first_column_type(response: &Response) -> Type {
        let Response::Query(query) = response else {
            panic!("Expected Query response");
        };
        query.row_schema()[0].datatype().clone()
    }

    #[tokio::test]
    async fn test_session_settings_are_per_connection_but_catalog_is_shared() {
        let service = crate::testing::setup_handlers();
        let mut alice = MockClient::new();
        let mut bob = MockClient::new();

        // Session settings are private to the connection that sets them:
        // `SET TIME ZONE` changes the type of `now()` for Alice only.
        query(&service, &mut alice, "SET TIME ZONE 'America/New_York'")
            .await
            .unwrap();
        let now = query(&service, &mut alice, "SELECT now()").await.unwrap();
        assert_eq!(first_column_type(&now), Type::TIMESTAMPTZ);
        let now = query(&service, &mut bob, "SELECT now()").await.unwrap();
        assert_eq!(first_column_type(&now), Type::TIMESTAMP);

        // `SHOW TIME ZONE` follows each connection's session ...
        let show = query(&service, &mut alice, "SHOW time zone").await.unwrap();
        assert_eq!(
            row_texts(show).await,
            vec![vec![Some("America/New_York".to_string())]]
        );
        let show = query(&service, &mut bob, "SHOW time zone").await.unwrap();
        assert_eq!(row_texts(show).await, vec![vec![Some("UTC".to_string())]]);

        // ... an unknown zone is rejected without changing anything ...
        let error = query(&service, &mut alice, "SET TIME ZONE 'Mars/Olympus_Mons'")
            .await
            .expect_err("an unknown time zone must be rejected");
        let PgWireError::UserError(info) = error else {
            panic!("expected a Postgres error");
        };
        assert_eq!(info.code, "22023");
        let show = query(&service, &mut alice, "SHOW time zone").await.unwrap();
        assert_eq!(
            row_texts(show).await,
            vec![vec![Some("America/New_York".to_string())]]
        );

        // ... and a `RESET` reaches the connection that runs it, in whichever
        // protocol it arrives (psycopg and JDBC send it through the extended
        // one).
        query(&service, &mut alice, "RESET timezone").await.unwrap();
        let now = query(&service, &mut alice, "SELECT now()").await.unwrap();
        assert_eq!(first_column_type(&now), Type::TIMESTAMP);
        let show = query(&service, &mut alice, "SHOW time zone").await.unwrap();
        assert_eq!(row_texts(show).await, vec![vec![Some("UTC".to_string())]]);

        // So are SQL-level prepared statements.
        query(&service, &mut alice, "PREPARE visit AS SELECT 1")
            .await
            .unwrap();
        assert!(
            query(&service, &mut bob, "EXECUTE visit").await.is_err(),
            "prepared statements must not leak across connections"
        );
        let rows = query(&service, &mut alice, "EXECUTE visit").await.unwrap();
        assert_eq!(row_texts(rows).await, vec![vec![Some("1".to_string())]]);

        // The catalog is shared: DDL and INSERT through one connection are
        // visible to the other.
        query(&service, &mut alice, "CREATE TABLE visits (id INT)")
            .await
            .unwrap();
        query(&service, &mut alice, "INSERT INTO visits VALUES (1), (2)")
            .await
            .unwrap();
        query(&service, &mut bob, "INSERT INTO visits VALUES (3)")
            .await
            .unwrap();
        let count = query(&service, &mut bob, "SELECT count(*) FROM visits")
            .await
            .unwrap();
        assert_eq!(row_texts(count).await, vec![vec![Some("3".to_string())]]);
    }

    /// A client that sent `TimeZone` in its startup message, as JDBC does
    /// (pgwire stores startup parameters verbatim).
    fn client_with_startup_timezone(zone: &str) -> MockClient {
        let mut client = MockClient::new();
        client
            .metadata_mut()
            .insert("TimeZone".to_owned(), zone.to_owned());
        client
    }

    /// The `TimeZone` reported to `client` at startup, before `ReadyForQuery`.
    async fn startup_time_zone_status(
        template: Arc<SessionContext>,
        client: &mut MockClient,
    ) -> Option<String> {
        use pgwire::messages::startup::Startup;

        let factory = HandlerFactory::new_with_hooks(template, vec![]);
        factory
            .startup_handler
            .post_startup(client, PgWireFrontendMessage::Startup(Startup::default()))
            .await
            .unwrap();
        client
            .sent_messages()
            .iter()
            .filter_map(|message| match message {
                PgWireBackendMessage::ParameterStatus(status) if status.name == "TimeZone" => {
                    Some(status.value.clone())
                }
                _ => None,
            })
            .next_back()
    }

    #[tokio::test]
    async fn startup_time_zone_is_reported_and_applied() {
        let template = Arc::new(SessionContext::new());
        // No startup parameter: the template's zone, not pgwire's `Etc/UTC`.
        let reported = startup_time_zone_status(template.clone(), &mut MockClient::new()).await;
        assert_eq!(reported.as_deref(), Some("UTC"));
        // A template zone is what connections run in.
        let zoned = Arc::new(SessionContext::new_with_config(
            datafusion::prelude::SessionConfig::new()
                .set_str("datafusion.execution.time_zone", "America/Denver"),
        ));
        let reported = startup_time_zone_status(zoned.clone(), &mut MockClient::new()).await;
        assert_eq!(reported.as_deref(), Some("America/Denver"));
        // A valid startup `TimeZone` wins over the template; an unknown one is
        // skipped, and ignored again when the session is created.
        let reported = startup_time_zone_status(
            zoned.clone(),
            &mut client_with_startup_timezone("Asia/Shanghai"),
        )
        .await;
        assert_eq!(reported.as_deref(), Some("Asia/Shanghai"));
        let reported = startup_time_zone_status(
            zoned,
            &mut client_with_startup_timezone("Mars/Olympus_Mons"),
        )
        .await;
        assert_eq!(reported.as_deref(), Some("America/Denver"));

        // What is reported is what the connection runs in, and `RESET` returns
        // to it: it is the connection's initial setting.
        let service = crate::testing::setup_handlers();
        let mut client = client_with_startup_timezone("Asia/Shanghai");
        let show = query(&service, &mut client, "SHOW timezone").await.unwrap();
        assert_eq!(
            row_texts(show).await,
            vec![vec![Some("Asia/Shanghai".to_string())]]
        );
        query(&service, &mut client, "SET TIME ZONE 'UTC'")
            .await
            .unwrap();
        query(&service, &mut client, "RESET timezone")
            .await
            .unwrap();
        let show = query(&service, &mut client, "SHOW timezone").await.unwrap();
        assert_eq!(
            row_texts(show).await,
            vec![vec![Some("Asia/Shanghai".to_string())]]
        );
    }

    fn assert_execution_tag(response: &Response, expected: &str) {
        match response {
            Response::Execution(tag) => {
                let cc = pgwire::messages::response::CommandComplete::from(tag.clone());
                assert_eq!(cc.tag, expected, "Unexpected execution tag");
            }
            other => panic!("Expected Execution response, got: {other:?}"),
        }
    }

    async fn assert_query_response_empty(response: &mut Response) {
        use futures::StreamExt;

        let Response::Query(qr) = response else {
            panic!("Expected Query response, got: {response:?}");
        };

        let mut count = 0;
        while qr.data_rows().next().await.is_some() {
            count += 1;
        }
        assert_eq!(count, 0, "Expected no rows from exhausted cursor");
    }

    #[tokio::test]
    async fn test_declare_fetch_close_cursor() {
        let service = crate::testing::setup_handlers();
        let mut client = MockClient::new();

        let responses = <DfSessionService as SimpleQueryHandler>::do_query(
            &service,
            &mut client,
            "DECLARE test_cursor CURSOR FOR SELECT 1 AS col",
        )
        .await
        .unwrap();

        assert_eq!(responses.len(), 1);
        assert_execution_tag(&responses[0], "DECLARE CURSOR");

        let responses = <DfSessionService as SimpleQueryHandler>::do_query(
            &service,
            &mut client,
            "FETCH NEXT FROM test_cursor",
        )
        .await
        .unwrap();

        assert_eq!(responses.len(), 1);
        assert!(
            matches!(&responses[0], Response::Query(_)),
            "Expected Query response for FETCH"
        );

        let mut responses = <DfSessionService as SimpleQueryHandler>::do_query(
            &service,
            &mut client,
            "FETCH NEXT FROM test_cursor",
        )
        .await
        .unwrap();

        assert_eq!(responses.len(), 1);
        assert_query_response_empty(&mut responses[0]).await;

        let responses = <DfSessionService as SimpleQueryHandler>::do_query(
            &service,
            &mut client,
            "CLOSE test_cursor",
        )
        .await
        .unwrap();

        assert_eq!(responses.len(), 1);
        assert_execution_tag(&responses[0], "CLOSE CURSOR");
    }

    #[tokio::test]
    async fn test_fetch_nonexistent_cursor() {
        let service = crate::testing::setup_handlers();
        let mut client = MockClient::new();

        let result = <DfSessionService as SimpleQueryHandler>::do_query(
            &service,
            &mut client,
            "FETCH NEXT FROM nonexistent",
        )
        .await;

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_close_all_portals() {
        let service = crate::testing::setup_handlers();
        let mut client = MockClient::new();

        <DfSessionService as SimpleQueryHandler>::do_query(
            &service,
            &mut client,
            "DECLARE c1 CURSOR FOR SELECT 1",
        )
        .await
        .unwrap();

        <DfSessionService as SimpleQueryHandler>::do_query(
            &service,
            &mut client,
            "DECLARE c2 CURSOR FOR SELECT 2",
        )
        .await
        .unwrap();

        let responses =
            <DfSessionService as SimpleQueryHandler>::do_query(&service, &mut client, "CLOSE ALL")
                .await
                .unwrap();

        assert!(matches!(&responses[0], Response::Execution(_)),);

        let result = <DfSessionService as SimpleQueryHandler>::do_query(
            &service,
            &mut client,
            "FETCH NEXT FROM c1",
        )
        .await;
        assert!(result.is_err(), "c1 should be closed");
    }

    #[tokio::test]
    async fn test_fetch_forward_n() {
        let service = crate::testing::setup_handlers();
        let mut client = MockClient::new();

        <DfSessionService as SimpleQueryHandler>::do_query(
            &service,
            &mut client,
            "CREATE TABLE nums AS SELECT 1 AS n UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5",
        )
        .await
        .unwrap();

        <DfSessionService as SimpleQueryHandler>::do_query(
            &service,
            &mut client,
            "DECLARE mycur CURSOR FOR SELECT n FROM nums ORDER BY n",
        )
        .await
        .unwrap();

        let responses = <DfSessionService as SimpleQueryHandler>::do_query(
            &service,
            &mut client,
            "FETCH FORWARD 3 FROM mycur",
        )
        .await
        .unwrap();

        assert!(
            matches!(&responses[0], Response::Query(_)),
            "Expected Query response for FORWARD 3"
        );

        let responses = <DfSessionService as SimpleQueryHandler>::do_query(
            &service,
            &mut client,
            "FETCH FORWARD ALL FROM mycur",
        )
        .await
        .unwrap();

        let resp_desc = match &responses[0] {
            Response::Query(_) => "Query".to_string(),
            Response::Execution(tag) => {
                let cc = pgwire::messages::response::CommandComplete::from(tag.clone());
                format!("Execution({})", cc.tag)
            }
            other => format!("{:?}", other),
        };
        assert!(
            matches!(&responses[0], Response::Query(_)),
            "Expected Query response for remaining rows, got: {resp_desc}"
        );

        let mut responses = <DfSessionService as SimpleQueryHandler>::do_query(
            &service,
            &mut client,
            "FETCH NEXT FROM mycur",
        )
        .await
        .unwrap();

        assert_query_response_empty(&mut responses[0]).await;
    }

    #[tokio::test]
    async fn test_scroll_cursor_error() {
        let service = crate::testing::setup_handlers();
        let mut client = MockClient::new();

        <DfSessionService as SimpleQueryHandler>::do_query(
            &service,
            &mut client,
            "DECLARE mycur CURSOR FOR SELECT 1",
        )
        .await
        .unwrap();

        let result = <DfSessionService as SimpleQueryHandler>::do_query(
            &service,
            &mut client,
            "FETCH PRIOR FROM mycur",
        )
        .await;

        assert!(result.is_err(), "PRIOR should fail on forward-only cursor");
    }

    #[tokio::test]
    async fn test_move_cursor() {
        let service = crate::testing::setup_handlers();
        let mut client = MockClient::new();

        <DfSessionService as SimpleQueryHandler>::do_query(
            &service,
            &mut client,
            "DECLARE mycur CURSOR FOR SELECT generate_series(1, 5) AS n",
        )
        .await
        .unwrap();

        let responses = <DfSessionService as SimpleQueryHandler>::do_query(
            &service,
            &mut client,
            "FETCH FORWARD 3 FROM mycur",
        )
        .await
        .unwrap();

        assert!(matches!(&responses[0], Response::Query(_)));
    }

    #[tokio::test]
    async fn test_is_side_effect_free() {
        let ctx = SessionContext::new();
        ctx.sql("CREATE TABLE t (a INT)").await.unwrap();
        let state = ctx.state();
        for (sql, expected) in [
            ("SELECT a FROM t", true),
            ("SELECT 1 WHERE EXISTS (SELECT a FROM t)", true),
            ("EXPLAIN INSERT INTO t VALUES (1)", true),
            ("INSERT INTO t VALUES (1)", false),
            ("EXPLAIN ANALYZE INSERT INTO t VALUES (1)", false),
            ("CREATE TABLE u AS SELECT a FROM t", false),
            ("COPY t TO '/tmp/t.csv'", false),
            ("SET datafusion.execution.batch_size = 1", false),
        ] {
            let plan = state.create_logical_plan(sql).await.unwrap();
            assert_eq!(is_side_effect_free(&plan), expected, "{sql}");
        }
    }
}
