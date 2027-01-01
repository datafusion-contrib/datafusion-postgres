//! Single-column functions in FROM, as used by PostgreSQL clients to
//! iterate over the elements of an array with generate_series.

use datafusion::common::{DFSchema, Result, plan_err};
use datafusion::logical_expr::LogicalPlanBuilder;
use datafusion::logical_expr::planner::{
    PlannedRelation, RelationPlanner, RelationPlannerContext, RelationPlanning,
};
use datafusion::sql::sqlparser::ast::{
    FunctionArg, FunctionArgExpr, TableAliasColumnDef, TableFactor,
};

#[derive(Debug)]
pub(super) struct FunctionRelationPlanner;

impl RelationPlanner for FunctionRelationPlanner {
    fn plan_relation(
        &self,
        mut relation: TableFactor,
        context: &mut dyn RelationPlannerContext,
    ) -> Result<RelationPlanning> {
        if let TableFactor::Table {
            name,
            alias,
            args: Some(args),
            ..
        } = &mut relation
            && name.0.len() == 1
            && let Some(ident) = name.0[0].as_ident()
        {
            let name = context.normalize_ident(ident.clone());
            match name.as_str() {
                // In PostgreSQL `FROM generate_series(...) AS i` exposes a
                // column named i, not DataFusion's default `value`.
                "generate_series" => {
                    if let Some(alias) = alias
                        && alias.columns.is_empty()
                    {
                        alias.columns.push(TableAliasColumnDef {
                            name: alias.name.clone(),
                            data_type: None,
                        });
                    }
                }
                // A scalar function in FROM yields one row, not one per
                // array element. Use the registered scalar implementation.
                "string_to_array" => {
                    let Some(function) = context.context_provider().get_function_meta(&name) else {
                        return Ok(RelationPlanning::Original(Box::new(relation)));
                    };
                    let mut inputs = Vec::new();
                    for arg in std::mem::take(&mut args.args) {
                        let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) = arg else {
                            return plan_err!("Unsupported argument to {name}: {arg}");
                        };
                        inputs.push(context.sql_to_expr(expr, &DFSchema::empty())?);
                    }
                    let column = alias
                        .as_ref()
                        .map(|a| context.normalize_ident(a.name.clone()))
                        .unwrap_or(name);
                    let plan = LogicalPlanBuilder::empty(true)
                        .project([function.call(inputs).alias(column)])?
                        .build()?;
                    return Ok(RelationPlanning::Planned(Box::new(PlannedRelation::new(
                        plan,
                        alias.take(),
                    ))));
                }
                _ => {}
            }
        }
        Ok(RelationPlanning::Original(Box::new(relation)))
    }
}
