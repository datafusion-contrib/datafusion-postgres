//! Decorrelate keyed recursive catalog lookups. DataFusion can pull an outer
//! reference out of an aggregate's filter, but not out of a recursive seed.

use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::{
    BinaryOperator, Expr, FunctionArgumentClause, GroupByExpr, Ident, LimitClause, ObjectNamePart,
    OrderByKind, Query, Select, SelectItem, SetExpr, SetOperator, SetQuantifier, Statement,
    TableAlias, TableAliasColumnDef, TableFactor, TableWithJoins, Value, VisitMut, VisitorMut,
};

use super::{SqlStatementRewriteRule, function_call_with_clauses};

/// Carry the seed key down a pg_type domain or array-element walk, moving
/// `seed.key = outer.key` to the consumer. `ORDER BY ... LIMIT 1` there is
/// equivalent to the ordered `first_value` aggregate, including the empty
/// result (NULL). This leaves both terms of the recursion to DataFusion.
#[derive(Debug)]
pub struct RecursiveLookup;

impl SqlStatementRewriteRule for RecursiveLookup {
    fn rewrite(&self, mut s: Statement) -> Statement {
        let _ = s.visit(&mut RecursiveLookup);
        s
    }
}

impl VisitorMut for RecursiveLookup {
    type Break = ();

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        if let Expr::Subquery(query) = expr
            && decorrelate(query).is_some()
        {
            // This aggregate is scalar by construction. Group it explicitly
            // so the legacy bare-projection fallback cannot null it out or
            // reintroduce a LIMIT above the correlated aggregate.
            let scalar = std::mem::replace(expr, Expr::Value(Value::Null.with_empty_span()));
            *expr = Expr::Nested(Box::new(scalar));
        }
        ControlFlow::Continue(())
    }
}

fn simple_select(body: &mut SetExpr) -> Option<&mut Select> {
    let SetExpr::Select(s) = body else {
        return None;
    };
    if s.distinct.is_some()
        || s.having.is_some()
        || s.qualify.is_some()
        || !matches!(&s.group_by, GroupByExpr::Expressions(e, _) if e.is_empty())
        || s.from.iter().any(|t| !t.joins.is_empty())
        || s.projection.iter().any(|e| {
            !matches!(
                e,
                SelectItem::UnnamedExpr(_) | SelectItem::ExprWithAlias { .. }
            )
        })
    {
        return None;
    }
    Some(s)
}

fn cte_reference<'a>(table: &'a TableWithJoins, cte: &'a Ident) -> Option<&'a Ident> {
    let TableFactor::Table {
        name,
        alias,
        args: None,
        ..
    } = &table.relation
    else {
        return None;
    };
    if !matches!(name.0.as_slice(), [ObjectNamePart::Identifier(id)] if id == cte) {
        return None;
    }
    match alias {
        Some(a) if a.columns.is_empty() => Some(&a.name),
        None => Some(cte),
        _ => None,
    }
}

fn type_table_alias(table: &TableWithJoins) -> Option<&Ident> {
    let TableFactor::Table {
        name,
        alias: Some(alias),
        args: None,
        ..
    } = &table.relation
    else {
        return None;
    };
    let [
        ObjectNamePart::Identifier(schema),
        ObjectNamePart::Identifier(table),
    ] = name.0.as_slice()
    else {
        return None;
    };
    (schema.value == "pg_catalog" && table.value == "pg_type" && alias.columns.is_empty())
        .then_some(&alias.name)
}

fn column<'a>(expr: &'a Expr, table: &Ident) -> Option<&'a Ident> {
    let Expr::CompoundIdentifier(parts) = expr else {
        return None;
    };
    let [qualifier, name] = parts.as_slice() else {
        return None;
    };
    (qualifier == table).then_some(name)
}

// Expanding all seeds is unsafe for a general graph: a cycle unreachable
// from the requested key could make a terminating query loop forever. Only
// follow the finite base-type and array-element chains of pg_type. Require
// the recursive term to join its previous link to the next type's OID and
// return the next link in that same CTE column.
fn follows_type_link(
    predicate: &Expr,
    step: &Select,
    cte: &TableAlias,
    previous: &Ident,
    next: &Ident,
) -> bool {
    let Expr::BinaryOp { left, op, right } = predicate else {
        return false;
    };
    if *op == BinaryOperator::And {
        return follows_type_link(left, step, cte, previous, next)
            || follows_type_link(right, step, cte, previous, next);
    }
    let is_link = |key: &Expr, link: &Expr| {
        if !column(key, next).is_some_and(|c| c.value == "oid") {
            return false;
        }
        let Some(link) = column(link, previous) else {
            return false;
        };
        cte.columns.iter().zip(&step.projection).any(|(c, item)| {
            let (SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. }) = item
            else {
                return false;
            };
            &c.name == link
                && column(expr, next)
                    .is_some_and(|id| matches!(id.value.as_str(), "typbasetype" | "typelem"))
        })
    };
    *op == BinaryOperator::Eq && (is_link(left, right) || is_link(right, left))
}

fn recursive_alias<'a>(step: &'a Select, cte: &'a TableAlias) -> Option<&'a Ident> {
    let [a, b] = step.from.as_slice() else {
        return None;
    };
    let (table, previous) = match cte_reference(a, &cte.name) {
        Some(alias) => (b, alias),
        None => (a, cte_reference(b, &cte.name)?),
    };
    let next = type_table_alias(table)?;
    follows_type_link(step.selection.as_ref()?, step, cte, previous, next).then_some(previous)
}

fn decorrelate(q: &mut Query) -> Option<()> {
    let with = q.with.as_mut()?;
    let [cte] = with.cte_tables.as_mut_slice() else {
        return None;
    };
    let key = "__pg_seed_key";
    if !with.recursive
        || cte.alias.columns.is_empty()
        || cte
            .alias
            .columns
            .iter()
            .any(|c| c.name.value.eq_ignore_ascii_case(key))
        || cte.query.with.is_some()
        || cte.query.limit_clause.is_some()
        || cte.query.order_by.is_some()
        || cte.query.fetch.is_some()
        || q.fetch.is_some()
    {
        return None;
    }
    let LimitClause::LimitOffset {
        limit: Some(Expr::Value(limit)),
        offset: None,
        limit_by,
    } = q.limit_clause.as_ref()?
    else {
        return None;
    };
    if !matches!(&limit.value, Value::Number(n, _) if n == "1") || !limit_by.is_empty() {
        return None;
    }
    let OrderByKind::Expressions(order) = &q.order_by.as_ref()?.kind else {
        return None;
    };
    let result = simple_select(&mut q.body)?;
    let [SelectItem::UnnamedExpr(value @ Expr::Identifier(_))] = result.projection.as_slice()
    else {
        return None;
    };
    let [source] = result.from.as_slice() else {
        return None;
    };
    let result_alias = cte_reference(source, &cte.alias.name)?;
    let is_cte_column = |e: &Expr| matches!(e, Expr::Identifier(id) if cte.alias.columns.iter().any(|c| c.name == *id));
    if result.selection.is_some()
        || !is_cte_column(value)
        || !order.iter().all(|o| is_cte_column(&o.expr))
    {
        return None;
    }

    let SetExpr::SetOperation {
        op: SetOperator::Union,
        set_quantifier: SetQuantifier::All,
        left,
        right,
    } = cte.query.body.as_mut()
    else {
        return None;
    };
    let seed = simple_select(left)?;
    let step = simple_select(right)?;
    if seed.projection.len() != cte.alias.columns.len()
        || step.projection.len() != seed.projection.len()
    {
        return None;
    }
    let step_alias = recursive_alias(step, &cte.alias)?.clone();
    let [table] = seed.from.as_slice() else {
        return None;
    };
    let local = type_table_alias(table)?;
    let Expr::BinaryOp {
        left,
        op: BinaryOperator::Eq,
        right,
    } = seed.selection.as_ref()?
    else {
        return None;
    };
    let Expr::CompoundIdentifier(rhs) = &**right else {
        return None;
    };
    if column(left, local)?.value != "oid"
        || rhs.len() != 2
        || rhs[0] == *local
        || rhs[0] == *result_alias
    {
        return None;
    }

    let qualified_key =
        |alias: &Ident| Expr::CompoundIdentifier(vec![alias.clone(), Ident::new(key)]);
    let first = function_call_with_clauses(
        "first_value",
        vec![value.clone()],
        vec![FunctionArgumentClause::OrderBy(order.clone())],
    );
    result.selection = Some(Expr::BinaryOp {
        left: Box::new(qualified_key(result_alias)),
        op: BinaryOperator::Eq,
        right: right.clone(),
    });
    result.projection = vec![SelectItem::UnnamedExpr(first)];
    let as_key = |expr| SelectItem::ExprWithAlias {
        expr,
        alias: Ident::new(key),
    };
    seed.projection.push(as_key(*left.clone()));
    seed.selection = None;
    step.projection.push(as_key(qualified_key(&step_alias)));
    cte.alias.columns.push(TableAliasColumnDef::from_name(key));
    q.limit_clause = None;
    q.order_by = None;
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::sql::sqlparser::{dialect::PostgreSqlDialect, parser::Parser};

    #[test]
    fn leaves_other_recursive_queries_alone() {
        let sql = "SELECT (WITH RECURSIVE walk(node, n) AS (
                     SELECT s.oid, 0 FROM pg_catalog.pg_type s WHERE s.oid = root.id
                     UNION ALL
                     SELECT t.typelem, w.n+1 FROM walk w, pg_catalog.pg_type t
                     WHERE w.node = t.oid AND t.typelem <> 0
                   ) SELECT node FROM walk ORDER BY n DESC LIMIT 1) FROM roots root";
        for (from, to) in [
            ("LIMIT 1", "LIMIT 2"),
            ("LIMIT 1", "LIMIT 1 OFFSET 1"),
            ("ORDER BY n DESC", "ORDER BY 1"),
            ("pg_catalog.pg_type", "public.graph"),
            ("t.typelem", "t.oid"),
            ("w.node = t.oid", "w.n = t.oid"),
            ("root.id", "s.typelem"),
            ("s.oid = root.id", "s.oid = root.id AND s.oid > 0"),
            ("node, n", "node, __pg_seed_key"),
        ] {
            let input = Parser::parse_sql(&PostgreSqlDialect {}, &sql.replace(from, to))
                .unwrap()
                .remove(0);
            assert_eq!(RecursiveLookup.rewrite(input.clone()), input, "{to}");
        }
    }
}
