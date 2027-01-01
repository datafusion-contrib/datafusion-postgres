use std::collections::{HashMap, HashSet};

use arrow_pg::datatypes::extension_pg_type;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::error::Result;
use datafusion::logical_expr::LogicalPlan;
use datafusion::prelude::Expr;
use pgwire::api::Type;

fn extract_placeholder_cast_types(plan: &LogicalPlan) -> Result<HashMap<String, Option<DataType>>> {
    let mut placeholder_types = HashMap::new();
    let mut casted_placeholders = HashSet::new();

    plan.apply(|node| {
        for expr in node.expressions() {
            let _ = expr.apply(|e| {
                if let Expr::Cast(cast) = e
                    && let Expr::Placeholder(ph) = &*cast.expr
                {
                    placeholder_types.insert(ph.id.clone(), Some(cast.field.data_type().clone()));
                    casted_placeholders.insert(ph.id.clone());
                }

                if let Expr::Placeholder(ph) = e
                    && !casted_placeholders.contains(&ph.id)
                    && !placeholder_types.contains_key(&ph.id)
                {
                    placeholder_types.insert(ph.id.clone(), None);
                }

                Ok(TreeNodeRecursion::Continue)
            });
        }
        Ok(TreeNodeRecursion::Continue)
    })?;

    Ok(placeholder_types)
}

pub fn get_inferred_parameter_types(
    plan: &LogicalPlan,
) -> Result<HashMap<String, Option<DataType>>> {
    let param_types = plan.get_parameter_types()?;

    let has_none = param_types.values().any(|v| v.is_none());

    if !has_none {
        Ok(param_types)
    } else {
        let cast_types = extract_placeholder_cast_types(plan)?;

        let mut merged = param_types;

        for (id, opt_type) in cast_types {
            merged
                .entry(id)
                .and_modify(|existing| {
                    if existing.is_none() {
                        *existing = opt_type.clone();
                    }
                })
                .or_insert(opt_type);
        }

        Ok(merged)
    }
}

/// For each prepared-statement parameter whose type was resolved from a
/// semantically-typed catalog column, return the Postgres wire type the client
/// must use to bind it.
///
/// DataFusion records the compared/assigned column's field -- including its
/// metadata -- on the placeholder. These cases need an override over the
/// physical Arrow type mapping:
///
/// * `pg.oid_alias` columns (`pg_type.oid = $1`): report `OID`, not the `INT4`
///   the Int32 storage would imply, so drivers can bind their `u32` OID;
/// * `pg.vector` columns (`INSERT ... VALUES ($1, $2)` into a `vector(n)` or
///   `halfvec(n)` column): report the pgvector type instead of the physical
///   list type, so drivers can binary-encode the vector;
/// * `arrow.json` / `arrow.uuid` extension fields, on the placeholder or as the
///   target of a cast of it (`$1::jsonb`): report `json` / `uuid`.
///
/// See the `pg.oid_alias` / `pg.vector` cross-crate contracts in arrow-pg.
pub fn parameter_override_types(plan: &LogicalPlan) -> HashMap<String, Type> {
    let mut overrides = HashMap::new();

    let _ = plan.apply(|node| {
        for expr in node.expressions() {
            let _ = expr.apply(|e| {
                if let Some((id, field)) = placeholder_field(e) {
                    // oid-alias kinds. Only `oid` (stored as Int32) gets an
                    // override -- the `reg*` aliases are stored/displayed as
                    // their name strings and keep the plain TEXT mapping so
                    // clients can bind them with ordinary string values.
                    if field.data_type() == &DataType::Int32
                        && let Some(kind) =
                            field.metadata().get(arrow_pg::datatypes::PG_OID_ALIAS_KEY)
                        && let Some(ty) = arrow_pg::datatypes::pg_type_for_alias_kind(kind.as_str())
                    {
                        overrides.insert(id.to_string(), ty);
                    }
                    // pgvector types
                    #[cfg(feature = "pgvector")]
                    if let Some(kind) = arrow_pg::datatypes::PgVectorKind::from_field(field) {
                        overrides.insert(id.to_string(), kind.pg_type());
                    }
                    if let Some(ty) = extension_pg_type(field) {
                        overrides.insert(id.to_string(), ty);
                    }
                }
                if let Expr::Cast(cast) = e
                    && let Expr::Placeholder(ph) = cast.expr.as_ref()
                    && let Some(ty) = extension_pg_type(&cast.field)
                {
                    overrides.insert(ph.id.to_string(), ty);
                }
                Ok(TreeNodeRecursion::Continue)
            });
        }
        Ok(TreeNodeRecursion::Continue)
    });

    overrides
}

/// Unwrap a `$N` placeholder (possibly wrapped in a single cast) and return its
/// id (e.g. `"$1"`) together with the inferred field, if DataFusion resolved
/// one from the compared/assigned column.
fn placeholder_field(expr: &Expr) -> Option<(&str, &datafusion::arrow::datatypes::Field)> {
    let placeholder = match expr {
        Expr::Placeholder(ph) => ph,
        Expr::Cast(cast) => match cast.expr.as_ref() {
            Expr::Placeholder(ph) => ph,
            _ => return None,
        },
        _ => return None,
    };
    Some((placeholder.id.as_str(), placeholder.field.as_deref()?))
}

/// Sort a parameter-type map (`$1`, `$2`, ...) into positional order, returning
/// each entry's placeholder id alongside its inferred type.
pub fn ordered_parameter_entries(
    params: &HashMap<String, Option<DataType>>,
) -> Vec<(String, Option<DataType>)> {
    // A rewrite can drop a projection containing $1..$9 while retaining
    // $10. Bind still sends all ten values: never shift the surviving slots.
    // Bound sparse indices by the wire protocol's parameter count.
    let last = params
        .keys()
        .filter_map(|key| key.strip_prefix('$')?.parse::<u16>().ok())
        .max()
        .unwrap_or(0);
    (1..=last)
        .map(|i| {
            let id = format!("${i}");
            let datatype = params.get(&id).cloned().flatten();
            (id, datatype)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_schema::extension::{Json, Uuid};
    use datafusion::arrow::datatypes::Field;
    use datafusion::common::DFSchema;
    use datafusion::logical_expr::expr::{Cast, Placeholder};
    use datafusion::logical_expr::{EmptyRelation, Projection};

    use super::*;

    /// The override reported for `$1` in a projection of `expr`.
    fn override_for(expr: Expr) -> Option<Type> {
        let empty = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(DFSchema::empty()),
        });
        let plan =
            LogicalPlan::Projection(Projection::try_new(vec![expr], Arc::new(empty)).unwrap());
        parameter_override_types(&plan).remove("$1")
    }

    #[test]
    fn positional_parameters_keep_gaps_after_a_rewrite() {
        let entries = ordered_parameter_entries(&HashMap::from([
            ("$10".to_string(), Some(DataType::Utf8)),
            ("$2".to_string(), Some(DataType::Int32)),
        ]));
        assert_eq!(entries.len(), 10);
        assert_eq!(entries[0], ("$1".into(), None));
        assert_eq!(entries[1], ("$2".into(), Some(DataType::Int32)));
        assert_eq!(entries[9], ("$10".into(), Some(DataType::Utf8)));
    }

    #[test]
    fn parameter_override_types_emits_extension_types() {
        let json = Field::new("c", DataType::Utf8, true).with_extension_type(Json::default());
        let uuid = Field::new("c", DataType::FixedSizeBinary(16), true).with_extension_type(Uuid);
        for (field, pg_type) in [(json, Type::JSON), (uuid, Type::UUID)] {
            let field = Arc::new(field);
            let typed = Placeholder::new_with_field("$1".into(), Some(Arc::clone(&field)));
            assert_eq!(
                override_for(Expr::Placeholder(typed)),
                Some(pg_type.clone())
            );

            let untyped = Placeholder::new_with_field("$1".into(), None);
            let cast = Cast::new_from_field(Box::new(Expr::Placeholder(untyped)), field);
            assert_eq!(override_for(Expr::Cast(cast)), Some(pg_type));
        }
    }
}
