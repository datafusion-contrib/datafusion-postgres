//! Extend DataFusion's live information_schema.columns for PostgreSQL
//! introspection. Npgsql joins these UDT fields with pg_type and pg_namespace.
use std::sync::Arc;

use datafusion::arrow::array::{AsArray, StringArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::catalog::{CatalogProviderList, TableProvider};
use datafusion::common::{Result, ScalarValue};
use datafusion::datasource::provider_as_source;
use datafusion::logical_expr::expr_fn::cast;
use datafusion::logical_expr::planner::{
    PlannedRelation, RelationPlanner, RelationPlannerContext, RelationPlanning,
};
use datafusion::logical_expr::{ColumnarValue, LogicalPlanBuilder, ScalarUDF, Volatility};
use datafusion::prelude::{col, create_udf, lit};
use datafusion::sql::sqlparser::ast::TableFactor;

#[derive(Debug)]
pub(super) struct ColumnsPlanner {
    catalog_list: Arc<dyn CatalogProviderList>,
}

impl ColumnsPlanner {
    pub(super) fn new(catalog_list: Arc<dyn CatalogProviderList>) -> Self {
        Self { catalog_list }
    }

    /// DataFusion builds `information_schema` on every lookup and only serves
    /// its fixed set of tables, so these views can only be supplied here, by
    /// the relation planner that runs before name resolution fails.
    fn missing_view(&self, table: &str) -> Option<Arc<dyn TableProvider>> {
        use super::PgCatalogTable;
        use super::constraints::{
            CharacterSets, KeyColumnUsage, ReferentialConstraints, TableConstraints,
        };
        let list = self.catalog_list.clone();
        let view = PgCatalogTable::Dynamic(match table {
            "table_constraints" => Arc::new(TableConstraints::new(list)),
            "key_column_usage" => Arc::new(KeyColumnUsage::new(list)),
            "referential_constraints" => Arc::new(ReferentialConstraints::new()),
            "character_sets" => Arc::new(CharacterSets::new()),
            _ => return None,
        });
        view.try_into_table_provider().ok()
    }
}

impl RelationPlanner for ColumnsPlanner {
    fn plan_relation(
        &self,
        mut relation: TableFactor,
        ctx: &mut dyn RelationPlannerContext,
    ) -> Result<RelationPlanning> {
        if let TableFactor::Table {
            name,
            alias,
            args: None,
            ..
        } = &mut relation
            && name.0.len() >= 2
            && ctx.context_provider().options().catalog.information_schema
            && let Ok(table) = ctx.object_name_to_table_reference(name.clone())
            && table.schema() == Some("information_schema")
            && ctx.get_cte(&table).is_none()
        {
            if let Some(source) = self.missing_view(table.table()) {
                let plan =
                    LogicalPlanBuilder::scan(table.clone(), provider_as_source(source), None)?
                        .build()?;
                return Ok(RelationPlanning::Planned(Box::new(PlannedRelation::new(
                    plan,
                    alias.take(),
                ))));
            }
            if table.table() == "columns" {
                let source = ctx.context_provider().get_table_source(table.clone())?;
                let schema = source.schema();
                if schema.column_with_name("udt_name").is_some() {
                    return Ok(RelationPlanning::Original(Box::new(relation)));
                }
                let mut fields = schema
                    .fields()
                    .iter()
                    .map(|field| match field.name().as_str() {
                        // DataFusion reports a zero-based ordinal; PostgreSQL uses int4 starting at 1.
                        "ordinal_position" => (cast(col("ordinal_position"), DataType::Int32)
                            + lit(1i32))
                        .alias("ordinal_position"),
                        // DataFusion reports the Arrow type name (`Int32`,
                        // `Utf8View`); BI tools read SQL names like `integer`
                        // and `character varying` here (Superset types dataset
                        // columns from this value).
                        "data_type" => pg_data_type()
                            .call(vec![udt_name().call(vec![col("data_type")])])
                            .alias("data_type"),
                        name => col(name),
                    })
                    .collect::<Vec<_>>();
                fields.extend([
                    col("table_catalog").alias("udt_catalog"),
                    lit("pg_catalog").alias("udt_schema"),
                    udt_name().call(vec![col("data_type")]).alias("udt_name"),
                ]);
                for name in [
                    "character_set_catalog",
                    "character_set_schema",
                    "character_set_name",
                    "collation_catalog",
                    "collation_schema",
                    "collation_name",
                ] {
                    fields.push(lit(ScalarValue::Utf8(None)).alias(name));
                }
                let plan = LogicalPlanBuilder::scan(table.clone(), source, None)?
                    .project(fields)?
                    .alias(table)?
                    .build()?;
                return Ok(RelationPlanning::Planned(Box::new(PlannedRelation::new(
                    plan,
                    alias.take(),
                ))));
            }
        }
        Ok(RelationPlanning::Original(Box::new(relation)))
    }
}

/// PostgreSQL's `information_schema.columns.data_type` for a `udt_name`.
/// Recorded from PostgreSQL 18.4; unknown names pass through as `text` would.
fn pg_data_type() -> ScalarUDF {
    create_udf(
        "pg_data_type",
        vec![DataType::Utf8],
        DataType::Utf8,
        Volatility::Immutable,
        Arc::new(|args| {
            let arrays = ColumnarValue::values_to_arrays(args)?;
            let names: StringArray = arrays[0]
                .as_string::<i32>()
                .iter()
                .map(|value| {
                    value.map(|udt| match udt {
                        "int2" => "smallint",
                        "int4" => "integer",
                        "int8" => "bigint",
                        "float4" => "real",
                        "float8" => "double precision",
                        "bool" => "boolean",
                        "varchar" => "character varying",
                        "bpchar" => "character",
                        "char" => "\"char\"",
                        "timestamp" => "timestamp without time zone",
                        "timestamptz" => "timestamp with time zone",
                        "time" => "time without time zone",
                        "timetz" => "time with time zone",
                        "_text" | "_varchar" | "_int4" | "_int8" | "_float8" | "_bool"
                        | "_date" | "_timestamp" => "ARRAY",
                        other => other,
                    })
                })
                .collect();
            Ok(ColumnarValue::Array(Arc::new(names)))
        }),
    )
}

fn udt_name() -> ScalarUDF {
    create_udf(
        "pg_udt_name",
        vec![DataType::Utf8],
        DataType::Utf8,
        Volatility::Immutable,
        Arc::new(|args| {
            let arrays = ColumnarValue::values_to_arrays(args)?;
            let names: StringArray = arrays[0]
                .as_string::<i32>()
                .iter()
                .map(|value| {
                    let text = value?;
                    match text {
                        "json" | "jsonb" | "uuid" => Some(text.to_owned()),
                        _ => arrow_pg::datatypes::into_pg_type(&text.parse::<DataType>().ok()?)
                            .ok()
                            .map(|ty| ty.name().to_owned()),
                    }
                })
                .collect();
            Ok(ColumnarValue::Array(Arc::new(names)))
        }),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::{SessionConfig, SessionContext};

    /// Plan `sql` against `ctx` through the relation planner, the way the
    /// server does, and return the rows as text.
    async fn rows(ctx: &SessionContext, sql: &str) -> Vec<Vec<Option<String>>> {
        let planner = ColumnsPlanner::new(ctx.state().catalog_list().clone());
        ctx.state_ref()
            .write()
            .register_relation_planner(Arc::new(planner))
            .unwrap();
        let b = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        let b = &b[0];
        (0..b.num_rows())
            .map(|r| {
                (0..b.num_columns())
                    .map(|c| {
                        datafusion::common::ScalarValue::try_from_array(b.column(c), r)
                            .unwrap()
                            .to_string()
                            .into()
                    })
                    .collect()
            })
            .collect()
    }

    #[tokio::test]
    async fn missing_views_resolve_and_report_live_constraints() {
        // The CLI enables information_schema; the views live in that schema.
        let config = SessionConfig::new().with_information_schema(true);
        let ctx = SessionContext::new_with_config(config);
        ctx.sql(
            "CREATE TABLE public.users (id BIGINT PRIMARY KEY, email VARCHAR(100), UNIQUE(email))",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

        // Expected values recorded from PostgreSQL 18.4.
        assert_eq!(
            rows(&ctx, "SELECT constraint_catalog, constraint_schema, constraint_name, constraint_type, table_name, enforced, nulls_distinct FROM information_schema.table_constraints WHERE table_schema = 'public' ORDER BY constraint_name").await,
            vec![
                vec![Some("datafusion".into()), Some("public".into()), Some("users_email_key".into()), Some("UNIQUE".into()), Some("users".into()), Some("true".into()), Some("true".into())],
                vec![Some("datafusion".into()), Some("public".into()), Some("users_pkey".into()), Some("PRIMARY KEY".into()), Some("users".into()), Some("true".into()), Some("false".into())],
            ]
        );
        assert_eq!(
            rows(&ctx, "SELECT constraint_name, column_name, ordinal_position::text AS ordinal, position_in_unique_constraint::text AS position FROM information_schema.key_column_usage WHERE table_schema = 'public' ORDER BY constraint_name, ordinal_position").await,
            vec![
                vec![Some("users_email_key".into()), Some("email".into()), Some("1".into()), Some("1".into())],
                vec![Some("users_pkey".into()), Some("id".into()), Some("1".into()), Some("NULL".into())],
            ]
        );
        // DataFusion has no foreign keys, so this view is correctly empty.
        assert_eq!(
            rows(
                &ctx,
                "SELECT count(*)::text FROM information_schema.referential_constraints"
            )
            .await,
            vec![vec![Some("0".into())]]
        );
        assert_eq!(
            rows(&ctx, "SELECT character_set_name, default_collate_name, character_set_catalog FROM information_schema.character_sets").await,
            vec![vec![Some("UTF8".into()), Some("C".into()), Some("NULL".into())]]
        );
    }
}
