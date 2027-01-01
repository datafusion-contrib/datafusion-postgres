//! Lookups over the same static pg_type and pg_proc snapshots exposed by SQL.
use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{AsArray, BooleanArray, Int32Array};
use datafusion::arrow::datatypes::{DataType, Int32Type, Int64Type};
use datafusion::common::{DFSchema, ExprSchema, Result};
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::{ColumnarValue, Expr, ExprSchemable, ScalarUDF, Volatility};
use datafusion::prelude::create_udf;
use datafusion::sql::sqlparser::ast::BinaryOperator;

use super::{ArrowTable, oid_field};

pub(super) fn type_functions(types: &ArrowTable) -> [ScalarUDF; 2] {
    let mut names = HashMap::new();
    let mut visible = HashMap::new();
    for batch in types.data() {
        let oids = batch
            .column_by_name("oid")
            .unwrap()
            .as_primitive::<Int32Type>();
        let namespaces = batch
            .column_by_name("typnamespace")
            .unwrap()
            .as_primitive::<Int32Type>();
        let typnames = batch.column_by_name("typname").unwrap().as_string::<i32>();
        let array_oids = batch
            .column_by_name("typarray")
            .unwrap()
            .as_primitive::<Int32Type>();
        for i in 0..batch.num_rows() {
            let oid = oids.value(i);
            // pg_catalog is implicitly visible. The other namespace in the
            // exported snapshot belongs to the exporting database, not ours.
            let builtin = namespaces.value(i) == super::PG_CATALOG_NAMESPACE_OID as i32;
            visible.insert(i64::from(oid), builtin);
            if builtin {
                let typname = typnames.value(i);
                let display = super::format_type::format_postgres_type(oid, -1);
                for name in [typname, display.as_str()] {
                    if !name.starts_with("oid(") {
                        names.insert(name.to_owned(), oid);
                        if array_oids.value(i) != 0 {
                            names.insert(format!("{name}[]"), array_oids.value(i));
                        }
                    }
                }
            }
        }
    }
    [
        create_udf(
            "pg_type_is_visible",
            // Accept both catalog Int32 OIDs and ordinary SQL integer literals.
            vec![DataType::Int64],
            DataType::Boolean,
            Volatility::Stable,
            Arc::new(move |args| {
                let arrays = ColumnarValue::values_to_arrays(args)?;
                let result: BooleanArray = arrays[0]
                    .as_primitive::<Int64Type>()
                    .iter()
                    .map(|oid| visible.get(&oid?).copied())
                    .collect();
                Ok(ColumnarValue::Array(Arc::new(result)))
            }),
        ),
        name_lookup("to_regtype", names),
    ]
}

fn name_lookup(name: &str, names: HashMap<String, i32>) -> ScalarUDF {
    create_udf(
        name,
        vec![DataType::Utf8],
        DataType::Int32,
        Volatility::Stable,
        Arc::new(move |args| {
            let arrays = ColumnarValue::values_to_arrays(args)?;
            let result: Int32Array = arrays[0]
                .as_string::<i32>()
                .iter()
                .map(|value| {
                    let value = value?.trim().to_ascii_lowercase();
                    let name = value.strip_prefix("pg_catalog.").unwrap_or(&value);
                    names.get(name).copied()
                })
                .collect();
            Ok(ColumnarValue::Array(Arc::new(result)))
        }),
    )
}

/// A regproc field displays a name (`array_recv`), but compares to pg_proc.oid
/// numerically. Resolve names only in numeric comparisons, not in SELECTs.
#[derive(Debug)]
pub(super) struct RegprocPlanner(ScalarUDF);

impl RegprocPlanner {
    pub(super) fn new(procs: &ArrowTable) -> Self {
        let mut names = HashMap::new();
        for batch in procs.data() {
            let oids = batch
                .column_by_name("oid")
                .unwrap()
                .as_primitive::<Int32Type>();
            let proc_names = batch.column_by_name("proname").unwrap().as_string::<i32>();
            for i in 0..batch.num_rows() {
                // regproc cannot identify an overloaded function by name alone.
                names
                    .entry(proc_names.value(i).to_owned())
                    .and_modify(|oid| *oid = 0)
                    .or_insert(oids.value(i));
            }
        }
        names.retain(|_, oid| *oid != 0);
        names.insert("-".into(), 0);
        Self(name_lookup("to_regproc", names))
    }
}

impl ExprPlanner for RegprocPlanner {
    fn plan_binary_op(
        &self,
        expr: RawBinaryExpr,
        schema: &DFSchema,
    ) -> Result<PlannerResult<RawBinaryExpr>> {
        if matches!(expr.op, BinaryOperator::Eq | BinaryOperator::NotEq) {
            for (value, other) in [(&expr.left, &expr.right), (&expr.right, &expr.left)] {
                if let Expr::Column(c) = value
                    && let Ok(field) = schema.field_from_column(c)
                    && field.data_type() == &DataType::Utf8
                    && field
                        .metadata()
                        .get(oid_field::OID_ALIAS_KEY)
                        .is_some_and(|k| k == oid_field::kind::REGPROC)
                    && other.get_type(schema).is_ok_and(|t| t.is_integer())
                {
                    let oid = self.0.call(vec![value.clone()]);
                    return Ok(PlannerResult::Planned(if expr.op == BinaryOperator::Eq {
                        oid.eq(other.clone())
                    } else {
                        oid.not_eq(other.clone())
                    }));
                }
            }
        }
        Ok(PlannerResult::Original(expr))
    }
}
