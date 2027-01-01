//! Per-connection DataFusion sessions.
//!
//! The [`SessionContext`] handed to [`crate::serve`] or
//! [`crate::DfSessionService::new`] is a *template* rather than the session
//! queries run on: each pgwire connection gets its own `SessionContext`,
//! created from the template the first time the connection runs a statement.
//!
//! A per-connection session shares the template's catalogs and runtime (memory
//! pool, disk manager, caches), so tables created, inserted into or dropped
//! through one connection are visible to every other -- as tables are in
//! Postgres. What Postgres scopes per session instead -- configuration (`SET`),
//! registered functions and prepared statements (`PREPARE`/`EXECUTE`) -- is
//! private to the connection. Building a session clones the template's state
//! and rebuilds its function registries. Each session gets its own session id
//! and starts without prepared statements, even when the template has some.
//!
//! `datafusion.runtime.*` settings are the exception to "private": DataFusion
//! applies them by swapping the session's runtime environment, so a connection
//! changing e.g. `metadata_cache_limit` changes it for every connection
//! sharing the caches, while `memory_limit` gives that connection a private
//! memory pool that no longer counts against the template's.
//!
//! The session is kept in pgwire's [`SessionExtensions`], which needs no
//! bookkeeping of its own: it is created lazily and dropped with the
//! connection. A `TimeZone` startup parameter (JDBC sends one) is applied to
//! the new session, as Postgres treats startup parameters as session settings.

use std::future::Future;
use std::sync::Arc;

use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::error::Result as DfResult;
use datafusion::execution::session_state::{SessionState, SessionStateBuilder};
use datafusion::logical_expr::{Expr, LogicalPlan, Statement};
use datafusion::prelude::{DataFrame, SessionContext};
use log::warn;
use pgwire::api::ClientInfo;
use pgwire::error::PgWireResult;

use crate::hooks::set_show::set_session_timezone;

/// The entry stored in a connection's session extensions.
struct ConnectionSession(Arc<SessionContext>);

/// A new connection session: the template's catalogs and runtime, a session
/// id of its own and no prepared statements.
pub(crate) fn new_connection_session(template: &SessionContext) -> SessionContext {
    // Start from the stored state rather than `template.state()`, which is
    // marked as "execution started" for the query that requested it. Unlike a
    // plain clone of the state, `new_from_existing` does not carry over the
    // template's session id and prepared statements.
    let ctx = SessionContext::new_with_state(
        SessionStateBuilder::new_from_existing(template.state_ref().read().clone()).build(),
    );
    // PostgreSQL drivers parse the numeric prefix of version(). Match the
    // handshake without replacing a custom version function on the template.
    use datafusion::logical_expr::{ColumnarValue, Volatility, registry::FunctionRegistry};
    if ctx
        .udf("version")
        .is_ok_and(|f| f == datafusion::functions::core::version())
    {
        let version = format!(
            "PostgreSQL {} (Apache DataFusion {})",
            pgwire::api::auth::DefaultServerParameterProvider::default().server_version,
            ctx.state().version()
        );
        ctx.register_udf(datafusion::prelude::create_udf(
            "version",
            vec![],
            datafusion::arrow::datatypes::DataType::Utf8,
            Volatility::Immutable,
            Arc::new(move |_| Ok(ColumnarValue::Scalar(version.as_str().into()))),
        ));
    }
    ctx
}

/// The `SessionContext` of `client`, created from `template` on first use.
///
/// Like Postgres, which treats startup parameters as session settings, a
/// `TimeZone` sent at startup (as JDBC does) becomes the connection's initial
/// time zone. The value goes through DataFusion's own `SET`, so an unknown
/// zone is rejected there and leaves the connection on the template's zone.
///
/// Deliberately not an `async fn`: `client` is only read here, eagerly, and
/// the returned future must not hold a `&dyn ClientInfo` across its `await`
/// (it is not `Send`) for the handler futures that await it to stay `Send`.
pub(crate) fn session_for<'a>(
    template: &'a SessionContext,
    client: &'a dyn ClientInfo,
) -> impl Future<Output = PgWireResult<Arc<SessionContext>>> + Send + 'a {
    let (session, startup_zone) = session_and_startup_timezone(template, client);
    apply_startup_timezone(session, startup_zone)
}

async fn apply_startup_timezone(
    session: Arc<SessionContext>,
    startup_zone: Option<String>,
) -> PgWireResult<Arc<SessionContext>> {
    if let Some(zone) = startup_zone
        && let Err(e) = set_session_timezone(&session, &zone).await
    {
        warn!("Ignoring startup TimeZone {zone:?}: {e}");
    }
    Ok(session)
}

/// The connection's session, created from `template` on first use, and the
/// `TimeZone` its client sent at startup when the session was just created.
fn session_and_startup_timezone(
    template: &SessionContext,
    client: &dyn ClientInfo,
) -> (Arc<SessionContext>, Option<String>) {
    if let Some(existing) = client.session_extensions().get::<ConnectionSession>() {
        return (existing.0.clone(), None);
    }
    let session = client
        .session_extensions()
        .get_or_insert_with(|| ConnectionSession(Arc::new(new_connection_session(template))))
        .0
        .clone();
    if let Some(path) = client.metadata().get("search_path") {
        datafusion_pg_catalog::pg_catalog::current_setting::set_search_path(&session, path.clone());
    }
    (session, startup_timezone(client).map(str::to_owned))
}

/// The `TimeZone` a client sent in its startup message, under any spelling of
/// the key: pgwire stores startup parameters verbatim and JDBC writes
/// `TimeZone`.
pub(crate) fn startup_timezone(client: &dyn ClientInfo) -> Option<&str> {
    client
        .metadata()
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case("timezone"))
        .map(|(_, value)| value.as_str())
}

/// Without a configured zone DataFusion plans even an explicit TIMESTAMPTZ
/// as a naive timestamp. Use PostgreSQL's advertised default on the planner
/// snapshot only; leave the connection and its configured functions alone.
pub(crate) fn planning_state(ctx: &SessionContext) -> (SessionState, Arc<ConfigOptions>) {
    let mut state = ctx.state();
    let config = state.config_options().clone();
    if config.execution.time_zone.is_none() {
        state.config_mut().options_mut().execution.time_zone =
            Some("UTC".parse().expect("valid UTC zone"));
    }
    (state, config)
}

/// DataFusion embeds configured UDF instances in logical plans. A view is
/// inlined from its creator's plan, and a prepared plan can outlive a SET.
/// Refresh those instances without re-parsing SQL or changing table bindings.
/// Work bottom up: a new return type (e.g. now() after SET TIME ZONE) must
/// propagate through aliases and projections before we describe the result.
pub(crate) fn refresh_plan(plan: LogicalPlan, config: &ConfigOptions) -> DfResult<LogicalPlan> {
    let mut changed = false;
    plan.transform_up_with_subqueries(|plan| {
        let result = plan.map_expressions(|expr| {
            expr.transform_up(|mut expr| {
                if let Expr::ScalarFunction(call) = &mut expr
                    && let Some(updated) = call.func.inner().with_updated_config(config)
                    && updated != *call.func
                {
                    call.func = Arc::new(updated);
                    return Ok(Transformed::yes(expr));
                }
                Ok(Transformed::no(expr))
            })
        })?;
        changed |= result.transformed;
        if changed {
            result.map_data(LogicalPlan::recompute_schema)
        } else {
            Ok(result)
        }
    })
    .map(|result| result.data)
}

/// As in SessionContext::sql, but refresh inlined views before execution.
pub(crate) async fn sql(ctx: &SessionContext, query: &str) -> DfResult<DataFrame> {
    let plan = {
        let (state, config) = planning_state(ctx);
        let plan = state.create_logical_plan(query).await?;
        refresh_plan(plan, &config)?
    };
    execute_plan(ctx, plan).await
}

pub(crate) async fn execute_plan(ctx: &SessionContext, plan: LogicalPlan) -> DfResult<DataFrame> {
    if matches!(plan, LogicalPlan::Statement(Statement::Prepare(_))) {
        // DataFusion optimizes PREPARE before storing it. Constant folding can
        // erase even a configured function (e.g. from_unixtime(0)), leaving
        // nothing to refresh. Defer optimization to EXECUTE. Commands on this
        // connection are serialized; restore the option even on cancellation.
        fn replace_passes(ctx: &SessionContext, passes: usize) -> usize {
            let state = ctx.state_ref();
            let mut state = state.write();
            let options = state.config_mut().options_mut();
            std::mem::replace(&mut options.optimizer.max_passes, passes)
        }
        struct RestorePasses<'a>(&'a SessionContext, usize);
        impl Drop for RestorePasses<'_> {
            fn drop(&mut self) {
                replace_passes(self.0, self.1);
            }
        }
        let _restore = RestorePasses(ctx, replace_passes(ctx, 0));
        return ctx.execute_logical_plan(plan).await;
    }
    // SQL EXECUTE only exposes its stored plan after DataFusion binds the
    // parameters. The returned DataFrame is still lazy at this point.
    let is_execute = matches!(plan, LogicalPlan::Statement(Statement::Execute(_)));
    let df = ctx.execute_logical_plan(plan).await?;
    if !is_execute {
        return Ok(df);
    }
    let (state, plan) = df.into_parts();
    let plan = refresh_plan(plan, state.config_options())?;
    Ok(DataFrame::new(state, plan))
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, TimeUnit};
    use datafusion::logical_expr::{LogicalPlan, SetVariable, Statement as PlanStatement};
    use std::sync::Arc;

    use super::*;
    use crate::testing::MockClient;

    fn time_zone(ctx: &SessionContext) -> Option<String> {
        ctx.state()
            .config()
            .options()
            .execution
            .time_zone
            .as_ref()
            .map(|tz| tz.as_str().to_string())
    }

    async fn now_type(ctx: &SessionContext) -> DataType {
        ctx.sql("select now()")
            .await
            .unwrap()
            .schema()
            .field(0)
            .data_type()
            .clone()
    }

    async fn run(
        ctx: &SessionContext,
        sql: &str,
    ) -> Result<(), datafusion::error::DataFusionError> {
        ctx.sql(sql).await?.collect().await.map(|_| ())
    }

    async fn count(ctx: &SessionContext, sql: &str) -> i64 {
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int64Array>()
            .unwrap()
            .value(0)
    }

    fn memory_pool(
        ctx: &SessionContext,
    ) -> Arc<dyn datafusion::execution::memory_pool::MemoryPool> {
        ctx.state_ref().read().runtime_env().memory_pool.clone()
    }

    async fn set_time_zone(ctx: &SessionContext, zone: &str) {
        ctx.execute_logical_plan(LogicalPlan::Statement(PlanStatement::SetVariable(
            SetVariable {
                variable: "datafusion.execution.time_zone".to_string(),
                value: zone.to_string(),
            },
        )))
        .await
        .unwrap();
    }

    /// Two clients of one server, and their sessions.
    async fn two_connections(
        template: &SessionContext,
    ) -> (Arc<SessionContext>, Arc<SessionContext>) {
        let alice = MockClient::new();
        let bob = MockClient::new();
        (
            session_for(template, &alice).await.unwrap(),
            session_for(template, &bob).await.unwrap(),
        )
    }

    #[tokio::test]
    async fn session_is_stable_per_connection_and_distinct_across_connections() {
        let template = SessionContext::new();
        let alice = MockClient::new();
        let bob = MockClient::new();

        let a1 = session_for(&template, &alice).await.unwrap();
        let a2 = session_for(&template, &alice).await.unwrap();
        assert!(Arc::ptr_eq(&a1, &a2), "a connection keeps its session");
        let b = session_for(&template, &bob).await.unwrap();
        assert!(!Arc::ptr_eq(&a1, &b), "connections do not share a session");
    }

    /// A client that sent `TimeZone` at startup, as JDBC does.
    fn client_with_startup_timezone(zone: &str) -> MockClient {
        let mut client = MockClient::new();
        client
            .metadata_mut()
            .insert("TimeZone".to_string(), zone.to_string());
        client
    }

    #[tokio::test]
    async fn startup_time_zone_is_applied_to_the_connection_only() {
        let template = SessionContext::new();
        let jdbc = client_with_startup_timezone("Asia/Shanghai");
        let plain = MockClient::new();

        let session = session_for(&template, &jdbc).await.unwrap();
        assert_eq!(
            now_type(&session).await,
            DataType::Timestamp(TimeUnit::Nanosecond, Some("Asia/Shanghai".into()))
        );
        assert_eq!(time_zone(&session).as_deref(), Some("Asia/Shanghai"));
        assert_eq!(
            now_type(&session_for(&template, &plain).await.unwrap()).await,
            DataType::Timestamp(TimeUnit::Nanosecond, None)
        );
        assert_eq!(time_zone(&template), None, "the template is left alone");
    }

    #[tokio::test]
    async fn unknown_startup_time_zone_is_ignored() {
        let template = SessionContext::new();
        let client = client_with_startup_timezone("Mars/Olympus_Mons");

        let session = session_for(&template, &client).await.unwrap();
        assert_eq!(time_zone(&session), None);
        assert_eq!(
            now_type(&session).await,
            DataType::Timestamp(TimeUnit::Nanosecond, None)
        );
    }

    #[tokio::test]
    async fn session_settings_are_private_while_catalog_and_runtime_are_shared() {
        let template = SessionContext::new();
        let (alice, bob) = two_connections(&template).await;
        assert_eq!(
            now_type(&alice).await,
            DataType::Timestamp(TimeUnit::Nanosecond, None)
        );

        set_time_zone(&alice, "America/New_York").await;

        // configuration follows the connection
        assert_eq!(time_zone(&alice).as_deref(), Some("America/New_York"));
        assert_eq!(time_zone(&bob), None);
        assert_eq!(time_zone(&template), None);
        assert_eq!(
            now_type(&alice).await,
            DataType::Timestamp(TimeUnit::Nanosecond, Some("America/New_York".into()))
        );
        assert_eq!(
            now_type(&bob).await,
            DataType::Timestamp(TimeUnit::Nanosecond, None)
        );

        // DDL and INSERT are visible everywhere
        run(&alice, "create table visits (id bigint)")
            .await
            .unwrap();
        run(&alice, "insert into visits values (1), (2)")
            .await
            .unwrap();
        run(&bob, "insert into visits values (3)").await.unwrap();
        assert_eq!(count(&bob, "select count(*) from visits").await, 3);
        assert_eq!(count(&template, "select count(*) from visits").await, 3);
        run(&bob, "drop table visits").await.unwrap();
        assert!(!alice.table_exist("visits").unwrap());

        // and so is the runtime
        assert!(Arc::ptr_eq(&memory_pool(&alice), &memory_pool(&template)));
        assert!(Arc::ptr_eq(&memory_pool(&bob), &memory_pool(&template)));
    }

    #[tokio::test]
    async fn prepared_functions_and_shared_views_follow_the_executing_session() {
        let template = SessionContext::new();
        let (alice, bob) = two_connections(&template).await;
        set_time_zone(&alice, "Asia/Tokyo").await;
        set_time_zone(&bob, "Asia/Kolkata").await;
        sql(&alice, "create view clock as select now() as t")
            .await
            .unwrap();
        let prepare = "prepare p as select t, from_unixtime(0) from clock";
        let passes = alice.state().config_options().optimizer.max_passes;
        sql(&alice, prepare).await.unwrap();
        assert_eq!(alice.state().config_options().optimizer.max_passes, passes);
        assert!(sql(&alice, prepare).await.is_err());
        assert_eq!(alice.state().config_options().optimizer.max_passes, passes);
        set_time_zone(&alice, "Asia/Dubai").await;

        let df = sql(&alice, "execute p").await.unwrap();
        for field in df.schema().fields() {
            assert!(
                matches!(field.data_type(), DataType::Timestamp(_, Some(zone)) if zone.as_ref() == "Asia/Dubai")
            );
        }
        let df = sql(&bob, "select t from clock").await.unwrap();
        assert_eq!(
            df.schema().field(0).data_type(),
            &DataType::Timestamp(TimeUnit::Nanosecond, Some("Asia/Kolkata".into()))
        );
    }

    #[tokio::test]
    async fn sql_prepared_statements_are_private_to_the_connection() {
        let template = SessionContext::new();
        let (alice, bob) = two_connections(&template).await;

        run(&alice, "prepare p as select 1").await.unwrap();
        assert_eq!(count(&alice, "execute p").await, 1);
        assert!(
            run(&bob, "execute p").await.is_err(),
            "must not see the other connection's statement"
        );
    }

    #[tokio::test]
    async fn connections_get_their_own_session_id_and_no_prepared_statements() {
        // A template that is not empty: it carries a prepared statement.
        let template = SessionContext::new();
        run(&template, "prepare shared as select 42").await.unwrap();
        assert_eq!(count(&template, "execute shared").await, 42);

        let (alice, bob) = two_connections(&template).await;
        assert_ne!(alice.session_id(), template.session_id());
        assert_ne!(bob.session_id(), template.session_id());
        assert_ne!(alice.session_id(), bob.session_id());
        for connection in [&alice, &bob] {
            assert!(
                run(connection, "execute shared").await.is_err(),
                "a statement prepared on the template must not leak into connections"
            );
        }
        // The template itself is left alone.
        assert_eq!(count(&template, "execute shared").await, 42);
    }
}
