//! Extend DataFusion's live information_schema.columns for PostgreSQL
//! introspection. Npgsql joins these UDT fields with pg_type and pg_namespace.
use std::sync::Arc;

use datafusion::arrow::array::{AsArray, StringArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{Result, ScalarValue};
use datafusion::logical_expr::expr_fn::cast;
use datafusion::logical_expr::planner::{
    PlannedRelation, RelationPlanner, RelationPlannerContext, RelationPlanning,
};
use datafusion::logical_expr::{ColumnarValue, LogicalPlanBuilder, ScalarUDF, Volatility};
use datafusion::prelude::{col, create_udf, lit};
use datafusion::sql::sqlparser::ast::TableFactor;

#[derive(Debug)]
pub(super) struct ColumnsPlanner;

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
            && table.table() == "columns"
            && ctx.get_cte(&table).is_none()
        {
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
        Ok(RelationPlanning::Original(Box::new(relation)))
    }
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
