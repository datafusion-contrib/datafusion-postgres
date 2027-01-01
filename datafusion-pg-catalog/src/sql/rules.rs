use std::collections::HashMap;
use std::collections::HashSet;
use std::fmt::Debug;
use std::ops::ControlFlow;

use crate::pg_catalog::PG_CATALOG_TABLES;

use datafusion::sql::sqlparser::ast::Array;
use datafusion::sql::sqlparser::ast::ArrayElemTypeDef;
use datafusion::sql::sqlparser::ast::BinaryOperator;
use datafusion::sql::sqlparser::ast::CastKind;
use datafusion::sql::sqlparser::ast::DataType;
use datafusion::sql::sqlparser::ast::Expr;
use datafusion::sql::sqlparser::ast::Function;
use datafusion::sql::sqlparser::ast::FunctionArgumentList;
use datafusion::sql::sqlparser::ast::FunctionArguments;
use datafusion::sql::sqlparser::ast::GroupByExpr;
use datafusion::sql::sqlparser::ast::Ident;
use datafusion::sql::sqlparser::ast::LimitClause;
use datafusion::sql::sqlparser::ast::ObjectName;
use datafusion::sql::sqlparser::ast::ObjectNamePart;
use datafusion::sql::sqlparser::ast::Query;
use datafusion::sql::sqlparser::ast::Select;
use datafusion::sql::sqlparser::ast::SelectItem;
use datafusion::sql::sqlparser::ast::SelectItemQualifiedWildcardKind;
use datafusion::sql::sqlparser::ast::SetExpr;
use datafusion::sql::sqlparser::ast::Statement;
use datafusion::sql::sqlparser::ast::TableFactor;
use datafusion::sql::sqlparser::ast::Value;
use datafusion::sql::sqlparser::ast::ValueWithSpan;
use datafusion::sql::sqlparser::ast::VisitMut;
use datafusion::sql::sqlparser::ast::Visitor;
use datafusion::sql::sqlparser::ast::VisitorMut;
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use datafusion::sql::sqlparser::parser::Parser;

pub trait SqlStatementRewriteRule: Send + Sync + Debug {
    fn rewrite(&self, s: Statement) -> Statement;
}

/// Rewrite rule for adding alias to duplicated projection
///
/// This rule is to deal with sql like `SELECT n.oid, n.* FROM n`, which is a
/// valid statement in postgres. But datafusion treat it as illegal because of
/// duplicated column oid in projection.
///
/// This rule will add alias to column, when there is a wildcard found in
/// projection.
#[derive(Debug)]
pub struct AliasDuplicatedProjectionRewrite;

impl AliasDuplicatedProjectionRewrite {
    // Rewrites a SELECT statement to alias explicit columns from the same table as a qualified wildcard.
    fn rewrite_select_with_alias(select: &mut Box<Select>) {
        // 1. Collect all table aliases from qualified wildcards.
        let mut wildcard_tables = Vec::new();
        let mut has_simple_wildcard = false;
        for p in &select.projection {
            match p {
                SelectItem::QualifiedWildcard(name, _) => match name {
                    SelectItemQualifiedWildcardKind::ObjectName(objname) => {
                        // for n.oid,
                        let idents = objname
                            .0
                            .iter()
                            .map(|v| v.as_ident().unwrap().value.clone())
                            .collect::<Vec<_>>()
                            .join(".");

                        wildcard_tables.push(idents);
                    }
                    SelectItemQualifiedWildcardKind::Expr(_expr) => {
                        // FIXME:
                    }
                },
                SelectItem::Wildcard(_) => {
                    has_simple_wildcard = true;
                }
                _ => {}
            }
        }

        // If there are no qualified wildcards, there's nothing to do.
        if wildcard_tables.is_empty() && !has_simple_wildcard {
            return;
        }

        // 2. Rewrite the projection, adding aliases to matching columns.
        let mut new_projection = vec![];
        for p in select.projection.drain(..) {
            match p {
                SelectItem::UnnamedExpr(expr) => {
                    let alias_partial = match &expr {
                        // Case for `oid` (unqualified identifier)
                        Expr::Identifier(ident) => Some(ident.clone()),
                        // Case for `n.oid` (compound identifier)
                        Expr::CompoundIdentifier(idents) => {
                            // compare every ident but the last
                            if idents.len() > 1 {
                                let table_name = &idents[..idents.len() - 1]
                                    .iter()
                                    .map(|i| i.value.clone())
                                    .collect::<Vec<_>>()
                                    .join(".");
                                if wildcard_tables.iter().any(|name| name == table_name) {
                                    Some(idents[idents.len() - 1].clone())
                                } else {
                                    None
                                }
                            } else {
                                None
                            }
                        }
                        _ => None,
                    };

                    if let Some(name) = alias_partial {
                        let alias = format!("__alias_{name}");
                        new_projection.push(SelectItem::ExprWithAlias {
                            expr,
                            alias: Ident::new(alias),
                        });
                    } else {
                        new_projection.push(SelectItem::UnnamedExpr(expr));
                    }
                }
                // Preserve existing aliases and wildcards.
                _ => new_projection.push(p),
            }
        }
        select.projection = new_projection;
    }
}

impl SqlStatementRewriteRule for AliasDuplicatedProjectionRewrite {
    fn rewrite(&self, mut statement: Statement) -> Statement {
        if let Statement::Query(query) = &mut statement
            && let SetExpr::Select(select) = query.body.as_mut()
        {
            Self::rewrite_select_with_alias(select);
        }

        statement
    }
}

/// Prepend qualifier to table_name
///
/// Postgres has pg_catalog in search_path by default so it allow access to
/// `pg_namespace` without `pg_catalog.` qualifier.
///
/// Only names of known pg_catalog relations are qualified. A simple `pg_`
/// prefix check would also rewrite user tables such as `pg_compat_test`.
#[derive(Debug)]
pub struct PrependUnqualifiedPgTableName;

fn is_pg_catalog_table(name: &str) -> bool {
    PG_CATALOG_TABLES
        .iter()
        .any(|table| table.eq_ignore_ascii_case(name))
}

struct PrependUnqualifiedPgTableNameVisitor;

impl VisitorMut for PrependUnqualifiedPgTableNameVisitor {
    type Break = ();

    fn pre_visit_table_factor(
        &mut self,
        table_factor: &mut TableFactor,
    ) -> ControlFlow<Self::Break> {
        if let TableFactor::Table { name, args, .. } = table_factor {
            // not a table function
            if args.is_none()
                && name.0.len() == 1
                && let ObjectNamePart::Identifier(ident) = &name.0[0]
                && is_pg_catalog_table(&ident.value)
            {
                *name = ObjectName(vec![
                    ObjectNamePart::Identifier(Ident::new("pg_catalog")),
                    name.0[0].clone(),
                ]);
            }
        }

        ControlFlow::Continue(())
    }
}

impl SqlStatementRewriteRule for PrependUnqualifiedPgTableName {
    fn rewrite(&self, mut s: Statement) -> Statement {
        let mut visitor = PrependUnqualifiedPgTableNameVisitor;

        let _ = s.visit(&mut visitor);
        s
    }
}

/// Rewrite Postgres brace-delimited array string literals into `ARRAY[...]`
/// expressions that DataFusion understands.
///
/// Handles two forms:
/// * Explicit array casts: `'{a, abc}'::text[]` -> `ARRAY['a', 'abc']::TEXT[]`
/// * Uncast array operands to `ANY`/`ALL`: `x = ANY('{r, l, e}')` ->
///   `x = ANY(ARRAY['r', 'l', 'e'])` (elements are treated as strings; DataFusion
///   plans `ANY`/`ALL` natively).
///
/// The parsing is **naive**: it splits on commas and does not handle quoted
/// elements containing commas.
#[derive(Debug)]
pub struct FixArrayLiteral;

enum ArrayElemFormat {
    QuotedString,
    Unquoted,
}

struct FixArrayLiteralVisitor;

impl FixArrayLiteralVisitor {
    fn elem_format(dt: &DataType) -> ArrayElemFormat {
        match dt {
            DataType::Text | DataType::Varchar(_) | DataType::Char(_) | DataType::String(_) => {
                ArrayElemFormat::QuotedString
            }
            _ => ArrayElemFormat::Unquoted,
        }
    }

    fn rewrite_array_literal(target: &mut Expr, format: ArrayElemFormat) {
        if let Expr::Value(ValueWithSpan {
            value: Value::SingleQuotedString(array_literal),
            ..
        }) = target
        {
            let array_literal = array_literal.trim();
            if array_literal.starts_with('{') && array_literal.ends_with('}') {
                let items = array_literal.trim_matches(|c| c == '{' || c == '}' || c == ' ');
                let items = items.split(',').map(|s| s.trim()).filter(|s| !s.is_empty());

                let elems = items
                    .map(|s| match format {
                        ArrayElemFormat::QuotedString => {
                            Expr::Value(Value::SingleQuotedString(s.to_string()).with_empty_span())
                        }
                        ArrayElemFormat::Unquoted => {
                            Expr::Value(Value::Number(s.to_string(), false).with_empty_span())
                        }
                    })
                    .collect();
                *target = Expr::Array(Array {
                    elem: elems,
                    named: true,
                });
            }
        }
    }
}

impl VisitorMut for FixArrayLiteralVisitor {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        match expr {
            Expr::Cast {
                kind: CastKind::DoubleColon,
                expr: inner,
                data_type: DataType::Array(arr),
                ..
            } => {
                let format = match arr {
                    ArrayElemTypeDef::AngleBracket(dt)
                    | ArrayElemTypeDef::SquareBracket(dt, _)
                    | ArrayElemTypeDef::Parenthesis(dt) => Self::elem_format(dt.as_ref()),
                    _ => ArrayElemFormat::Unquoted,
                };
                Self::rewrite_array_literal(inner, format);
            }
            Expr::AnyOp { right, .. } | Expr::AllOp { right, .. } => {
                Self::rewrite_array_literal(right, ArrayElemFormat::QuotedString);
            }
            _ => {}
        }

        ControlFlow::Continue(())
    }
}

impl SqlStatementRewriteRule for FixArrayLiteral {
    fn rewrite(&self, mut s: Statement) -> Statement {
        let mut visitor = FixArrayLiteralVisitor;

        let _ = s.visit(&mut visitor);
        s
    }
}

/// Strip the schema qualifier from callable names.
///
/// DataFusion resolves functions (including table functions) by bare name in
/// a flat namespace -- it has no notion of a schema-qualified function path.
/// Postgres clients routinely write the qualifier explicitly, most often
/// `pg_catalog.` (e.g. `pg_catalog.array_to_string(...)`,
/// `pg_catalog.pg_get_keywords()`), so this rule drops the leading
/// identifier(s) from any multi-part function or table-function name and
/// keeps only the last segment.
///
/// Type-cast qualifiers such as `pg_catalog.text` / `pg_catalog.int2[]` used
/// to be handled here too, but are now resolved by the [`PgOidTypePlanner`]
/// type planner (which sees the cast target type at planning time and maps the
/// pg name to its Arrow type).
///
/// [`PgOidTypePlanner`]: crate::pg_catalog::oid_type_planner::PgOidTypePlanner
#[derive(Debug)]
pub struct StripCallableQualifier;

struct StripCallableQualifierVisitor;

impl VisitorMut for StripCallableQualifierVisitor {
    type Break = ();

    fn pre_visit_table_factor(
        &mut self,
        table_factor: &mut TableFactor,
    ) -> ControlFlow<Self::Break> {
        // Strip qualifier from table function names (any schema, not just
        // pg_catalog): DF resolves table functions by bare name.
        if let TableFactor::Table { name, args, .. } = table_factor
            && args.is_some()
        {
            // multiple idents in name means it's a qualified table name
            if name.0.len() > 1
                && let Some(last_ident) = name.0.pop()
            {
                *name = ObjectName(vec![last_ident]);
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        // Strip qualifier from function names (any schema, not just
        // pg_catalog): DF resolves functions by bare name.
        if let Expr::Function(function) = expr {
            let name = &mut function.name;
            if name.0.len() > 1
                && let Some(last_ident) = name.0.pop()
            {
                *name = ObjectName(vec![last_ident]);
            }
        }
        ControlFlow::Continue(())
    }
}

impl SqlStatementRewriteRule for StripCallableQualifier {
    fn rewrite(&self, mut s: Statement) -> Statement {
        let mut visitor = StripCallableQualifierVisitor;

        let _ = s.visit(&mut visitor);
        s
    }
}

/// Rewrite bare `current_schema` (without parentheses) into `current_schema()`.
///
/// Postgres allows several built-in special registers to be referenced without
/// parentheses. sqlparser parses `current_user`, `current_catalog`, and
/// `session_user` natively as zero-argument `Function` nodes (resolved via UDF
/// aliases on `session_user` and `current_database`), but `current_schema` is
/// not in sqlparser's parenthesis-less keyword list and parses as a bare
/// `Expr::Identifier`. This rule wraps it into an explicit `current_schema()`
/// call so DataFusion resolves it as the `current_schema` UDF.
#[derive(Debug)]
pub struct CurrentSchemaToFunctionCall;

fn empty_function_call(name: &str) -> Expr {
    Expr::Function(Function {
        name: ObjectName::from(vec![Ident::new(name)]),
        args: FunctionArguments::List(FunctionArgumentList {
            args: vec![],
            duplicate_treatment: None,
            clauses: vec![],
        }),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        filter: None,
        null_treatment: None,
        over: None,
        within_group: vec![],
    })
}

struct CurrentSchemaToFunctionCallVisitor;

impl VisitorMut for CurrentSchemaToFunctionCallVisitor {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        if let Expr::Identifier(ident) = expr
            && ident.quote_style.is_none()
            && ident.value.eq_ignore_ascii_case("current_schema")
        {
            *expr = empty_function_call("current_schema");
        }

        ControlFlow::Continue(())
    }
}

impl SqlStatementRewriteRule for CurrentSchemaToFunctionCall {
    fn rewrite(&self, mut s: Statement) -> Statement {
        let mut visitor = CurrentSchemaToFunctionCallVisitor;

        let _ = s.visit(&mut visitor);
        s
    }
}

/// Strip Postgres `COLLATE` clauses.
///
/// Postgres allows trailing `COLLATE <schema>.<collation>` on expressions
/// (e.g. `c.relname COLLATE pg_catalog.default`). DataFusion has no notion of
/// collation and rejects this syntax at parse time, so strip the clause and
/// keep the inner expression. The collation is irrelevant to DataFusion's
/// byte-wise string comparison anyway.
#[derive(Debug)]
pub struct StripCollate;

struct StripCollateVisitor;

impl VisitorMut for StripCollateVisitor {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        if let Expr::Collate { expr: inner, .. } = expr {
            *expr = inner.as_ref().clone();
        }
        ControlFlow::Continue(())
    }
}

impl SqlStatementRewriteRule for StripCollate {
    fn rewrite(&self, mut s: Statement) -> Statement {
        let mut visitor = StripCollateVisitor;
        let _ = s.visit(&mut visitor);
        s
    }
}

/// Rewrite Postgres `OPERATOR(schema.name)` syntax to the bare builtin operator.
///
/// Postgres lets clients pin an operator's schema with
/// `lhs OPERATOR(pg_catalog.=) rhs`, which makes the query immune to a
/// `search_path` that shadows the operator with a user-defined one. sqlparser
/// represents this as a [`BinaryOperator::PGCustomBinaryOperator`], which
/// DataFusion cannot plan, so map every `pg_catalog` operator that has an exact
/// builtin equivalent back to that builtin form (see
/// [`pg_catalog_operator_to_builtin`] for the table).
///
/// Clients emit this syntax for catalog introspection: psql's `\d` queries use
/// `OPERATOR(pg_catalog.~)`, and rust-postgres (tokio-postgres >= 0.7.19) looks
/// up every unknown type OID in `pg_catalog.pg_type` with
/// `WHERE t.oid OPERATOR(pg_catalog.=) $1` -- so any `prepare` of a statement
/// whose parameter or result columns use a non-builtin type (e.g. pgvector's
/// `vector`) runs that lookup first.
///
/// The unqualified `OPERATOR(name)` is resolved the same way: Postgres resolves
/// it through `search_path`, where `pg_catalog` is always searched implicitly
/// (and first, unless explicitly placed elsewhere), and this server has no
/// user-defined operators that could shadow it. Any other schema (`OPERATOR(public.=)`)
/// or operator name is left untouched for DataFusion to report.
#[derive(Debug)]
pub struct RewritePgCatalogOperator;

struct RewritePgCatalogOperatorVisitor;

impl VisitorMut for RewritePgCatalogOperatorVisitor {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        if let Expr::BinaryOp { op, .. } = expr
            && let BinaryOperator::PGCustomBinaryOperator(parts) = op
            && let Some(name) = pg_catalog_operator_name(parts)
            && let Some(builtin) = pg_catalog_operator_to_builtin(name)
        {
            *op = builtin;
        }
        ControlFlow::Continue(())
    }
}

/// The operator name of a `PGCustomBinaryOperator` when it denotes a
/// `pg_catalog` operator, i.e. `OPERATOR(<name>)` (unqualified) or
/// `OPERATOR([<catalog>.]pg_catalog.<name>)`. `None` for any other schema.
fn pg_catalog_operator_name(parts: &[String]) -> Option<&str> {
    match parts {
        [name] => Some(name),
        [.., schema, name] if schema == "pg_catalog" => Some(name),
        _ => None,
    }
}

/// The builtin [`BinaryOperator`] DataFusion plans for a `pg_catalog` operator
/// name, when the two are semantically identical. `None` otherwise.
///
/// Only operators with a type-independent, exact builtin counterpart are
/// listed; the array/range/JSON/geometric operators (`&&`, `@>`, `<@`, `->`,
/// `<->`, ...) have no DataFusion equivalent and are left for DataFusion to
/// report. Note sqlparser lexes `!=` as `Token::Neq`, whose text is `<>`, so
/// `!=` can only ever arrive here as `<>`.
fn pg_catalog_operator_to_builtin(name: &str) -> Option<BinaryOperator> {
    Some(match name {
        // Comparison
        "=" => BinaryOperator::Eq,
        "<>" => BinaryOperator::NotEq,
        "<" => BinaryOperator::Lt,
        "<=" => BinaryOperator::LtEq,
        ">" => BinaryOperator::Gt,
        ">=" => BinaryOperator::GtEq,
        // Arithmetic (pg_catalog `^` is exponentiation, not XOR)
        "+" => BinaryOperator::Plus,
        "-" => BinaryOperator::Minus,
        "*" => BinaryOperator::Multiply,
        "/" => BinaryOperator::Divide,
        "%" => BinaryOperator::Modulo,
        "^" => BinaryOperator::PGExp,
        // Bitwise (`#` is XOR; the shifts are `<<` / `>>`)
        "&" => BinaryOperator::BitwiseAnd,
        "|" => BinaryOperator::BitwiseOr,
        "#" => BinaryOperator::PGBitwiseXor,
        "<<" => BinaryOperator::PGBitwiseShiftLeft,
        ">>" => BinaryOperator::PGBitwiseShiftRight,
        // Concatenation
        "||" => BinaryOperator::StringConcat,
        // Pattern matching (`~~` and friends are pg_catalog's internal names
        // for LIKE, just as `~` is its name for regex match)
        "~" => BinaryOperator::PGRegexMatch,
        "~*" => BinaryOperator::PGRegexIMatch,
        "!~" => BinaryOperator::PGRegexNotMatch,
        "!~*" => BinaryOperator::PGRegexNotIMatch,
        "~~" => BinaryOperator::PGLikeMatch,
        "~~*" => BinaryOperator::PGILikeMatch,
        "!~~" => BinaryOperator::PGNotLikeMatch,
        "!~~*" => BinaryOperator::PGNotILikeMatch,
        _ => return None,
    })
}

impl SqlStatementRewriteRule for RewritePgCatalogOperator {
    fn rewrite(&self, mut s: Statement) -> Statement {
        let mut visitor = RewritePgCatalogOperatorVisitor;
        let _ = s.visit(&mut visitor);
        s
    }
}

/// Rewrite forward oid-alias casts (`'x'::regclass`, `'public'::regnamespace`,
/// ...) to oid values the way Postgres does.
///
/// Postgres oid-alias types cast a *name* to the matching catalog oid;
/// DataFusion has no such types. This rule rewrites the **forward** (name->oid)
/// direction at the AST layer, before DataFusion plans the query:
///
/// * a **numeric** string operand (`'16417'`) becomes a literal oid --
///   Postgres treats a numeric string as the oid itself, and emitting a literal
///   avoids embedding a `(SELECT ...)` in contexts DataFusion can't decorrelate
///   (e.g. `VALUES ('16417'::regclass)` inside `IN (...)`);
/// * a **name** string operand (`'public'`) becomes a scalar subquery against
///   the backing catalog table. The subquery is plain SQL, so DataFusion
///   resolves `pg_catalog.pg_namespace` / `pg_class` / `pg_type` / `pg_proc`
///   through the catalog at plan time -- **no `TableProvider` or catalog handle
///   is needed in the rule**, which is why this lives at the SQL layer rather
///   than as an analyzer rule.
///
/// Only the forward direction is rewritten (operand is a string literal or a
/// prepared-statement `$N` placeholder). Reverse / column-operand casts such
/// as `prorettype::regtype::text` (oid -> name for display) are left untouched;
/// the `PgOidTypePlanner` maps those cast types to `Int32` so they still parse.
///
/// # Limitation vs an analyzer rule
///
/// Because the SQL layer has no schema, this rule can only resolve casts that
/// *explicitly* name an oid-alias type. The **implicit** form
/// `oid_col = 'public'` (bare string vs an oid column) is not recognized here
/// -- there's no cast in the AST to key off. Resolving that would require
/// schema awareness (an analyzer rule + a catalog provider). In practice the
/// only client query affected is blacklisted.
#[derive(Debug)]
pub struct RewriteRegCastToSubquery {
    /// Pre-parsed `(kind -> query template)` map. Each template contains a
    /// single `$1` placeholder into which the cast operand is substituted.
    templates: HashMap<String, Box<Query>>,
}

/// One oid-alias type plus the name->oid lookup query that resolves it. The
/// query must contain exactly one `$1` placeholder, into which the cast
/// operand is substituted verbatim.
struct RegCastSpec {
    /// Bare lowercased type name, e.g. `"regclass"`. Both `regclass` and
    /// `pg_catalog.regclass` (and `REGCLASS`, which sqlparser uppercases) are
    /// matched against this after normalization.
    type_name: &'static str,
    query: &'static str,
}

const REG_CAST_SPECS: &[RegCastSpec] = &[
    // regclass: relation name -> pg_class.oid
    RegCastSpec {
        type_name: "regclass",
        query: "SELECT c.oid FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON c.relnamespace = n.oid CROSS JOIN (SELECT parse_ident($1::TEXT) AS parts) WHERE array_length(parts, 1) IN (1, 2) AND ((array_length(parts, 1) = 1 AND n.nspname = current_schema() AND c.relname = parts[1]) OR (array_length(parts, 1) = 2 AND n.nspname = parts[1] AND c.relname = parts[2]))",
    },
    // regnamespace: schema name -> pg_namespace.oid
    RegCastSpec {
        type_name: "regnamespace",
        query: "SELECT oid FROM pg_catalog.pg_namespace WHERE nspname = $1",
    },
    // regtype: type name -> pg_type.oid
    RegCastSpec {
        type_name: "regtype",
        query: "SELECT oid FROM pg_catalog.pg_type WHERE typname = $1",
    },
    // regproc: function name -> pg_proc.oid
    RegCastSpec {
        type_name: "regproc",
        query: "SELECT oid FROM pg_catalog.pg_proc WHERE proname = $1",
    },
];

impl Default for RewriteRegCastToSubquery {
    fn default() -> Self {
        Self::new()
    }
}

impl RewriteRegCastToSubquery {
    pub fn new() -> Self {
        let dialect = PostgreSqlDialect {};
        let mut templates = HashMap::new();
        for spec in REG_CAST_SPECS {
            let query = Parser::parse_sql(&dialect, spec.query)
                .map(|mut stmts| match stmts.remove(0) {
                    Statement::Query(query) => query,
                    _ => unreachable!("REG_CAST_SPECS entries are all queries"),
                })
                .expect("REG_CAST_SPECS entries must parse");
            templates.insert(spec.type_name.to_owned(), query);
        }
        Self { templates }
    }
}

struct RewriteRegCastToSubqueryVisitor<'a> {
    templates: &'a HashMap<String, Box<Query>>,
}

impl RewriteRegCastToSubqueryVisitor<'_> {
    /// Normalize a cast's `DataType` to the bare lowercased type name used as a
    /// key in [`REG_CAST_SPECS`]. sqlparser uppercases the dedicated
    /// `REGCLASS` keyword (`DataType::Regclass` -> `"REGCLASS"`) and renders
    /// schema-qualified types as `pg_catalog.regclass`, so lowercase and strip
    /// the optional `pg_catalog.` prefix uniformly.
    fn normalize_type_name(data_type: &DataType) -> String {
        let lower = data_type.to_string().to_lowercase();
        lower
            .strip_prefix("pg_catalog.")
            .unwrap_or(&lower)
            .to_owned()
    }

    /// True when `expr` is the forward (name->oid) cast operand we rewrite: a
    /// string literal or a prepared-statement placeholder. Column operands
    /// (the reverse oid->name direction) are deliberately excluded so a cast
    /// like `prorettype::regtype` is left for `PgOidTypePlanner`.
    fn is_name_operand(expr: &Expr) -> bool {
        matches!(
            expr,
            Expr::Value(ValueWithSpan {
                value: Value::SingleQuotedString(_),
                ..
            }) | Expr::Value(ValueWithSpan {
                value: Value::Placeholder(_),
                ..
            })
        )
    }

    /// If `expr` is a single-quoted string whose contents are a base-10
    /// integer, return it as a SQL number literal. See the rule-level doc for
    /// why numeric strings resolve to a literal rather than a subquery.
    fn numeric_string_to_literal(expr: &Expr) -> Option<Expr> {
        if let Expr::Value(ValueWithSpan {
            value: Value::SingleQuotedString(s),
            ..
        }) = expr
            && !s.is_empty()
            && s.bytes().all(|b| b.is_ascii_digit())
        {
            return Some(Expr::Value(
                Value::Number(s.clone(), false).with_empty_span(),
            ));
        }
        None
    }

    /// Build `(SELECT oid FROM pg_catalog.<table> WHERE <name_col> = <operand>)`
    /// by cloning the type's query template and substituting its `$1` with the
    /// cast operand.
    fn create_subquery(template: &Query, operand: &Expr) -> Expr {
        struct PlaceholderReplacer(Expr);
        impl VisitorMut for PlaceholderReplacer {
            type Break = ();
            fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<Self::Break> {
                if let Expr::Value(ValueWithSpan {
                    value: Value::Placeholder(_),
                    ..
                }) = e
                {
                    *e = self.0.clone();
                }
                ControlFlow::Continue(())
            }
        }

        let mut query = template.clone();
        let _ = query.visit(&mut PlaceholderReplacer(operand.clone()));
        Expr::Subquery(Box::new(query))
    }
}

impl VisitorMut for RewriteRegCastToSubqueryVisitor<'_> {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        if let Expr::Cast {
            expr: operand,
            data_type,
            ..
        } = expr
            && Self::is_name_operand(operand)
            && let Some(template) = self.templates.get(&Self::normalize_type_name(data_type))
        {
            *expr = if let Some(lit) = Self::numeric_string_to_literal(operand) {
                lit
            } else {
                Self::create_subquery(template, operand)
            };
        }
        ControlFlow::Continue(())
    }
}

impl SqlStatementRewriteRule for RewriteRegCastToSubquery {
    fn rewrite(&self, mut s: Statement) -> Statement {
        let mut visitor = RewriteRegCastToSubqueryVisitor {
            templates: &self.templates,
        };
        let _ = s.visit(&mut visitor);
        s
    }
}

/// A processor to replace unsupported subquery from projection with NULL.
///
/// DataFusion plans a scalar subquery in a projection in two cases:
///
/// * it references no column of the outer query; it then gets a `LIMIT 1` so
///   that it returns a scalar value, and
/// * it is correlated, but a plain aggregated `SELECT` whose outer references
///   all sit in top-level `WHERE` conjuncts of the form
///   `inner_col = outer_col`, which DataFusion decorrelates into a left join.
///   It is kept untouched: a `LIMIT` would defeat the decorrelation.
///
/// Any other correlated subquery cannot be planned. Rather than fail the whole
/// statement -- psql, pgAdmin and friends issue such projections while
/// introspecting the catalog -- it is replaced with `NULL`.
#[derive(Debug)]
pub struct RemoveSubqueryFromProjection;

struct RemoveSubqueryFromProjectionVisitor;

impl RemoveSubqueryFromProjectionVisitor {
    fn action(&self, subquery: &Query) -> SubqueryAction {
        match classify_subquery(subquery) {
            SubqueryKind::Uncorrelated => {
                if subquery.limit_clause.is_some() || subquery.fetch.is_some() {
                    SubqueryAction::Keep
                } else {
                    SubqueryAction::AddLimit
                }
            }
            SubqueryKind::PlannableCorrelated => SubqueryAction::Keep,
            SubqueryKind::Unsupported => SubqueryAction::ReplaceWithNull,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum SubqueryAction {
    /// Keep untouched.
    Keep,
    /// Keep, appending `LIMIT 1` so that it returns a scalar value.
    AddLimit,
    /// Replace with `NULL`.
    ReplaceWithNull,
}

#[derive(Debug, PartialEq, Eq)]
enum SubqueryKind {
    /// No column reference resolves outside the subquery.
    Uncorrelated,
    /// Correlated, but of the shape DataFusion decorrelates.
    PlannableCorrelated,
    /// Correlated in a way DataFusion cannot plan.
    Unsupported,
}

fn classify_subquery(query: &Query) -> SubqueryKind {
    let outer_refs = count_outer_refs(query);
    if outer_refs == 0 {
        return SubqueryKind::Uncorrelated;
    }

    let Some(select) = plain_select(query) else {
        return SubqueryKind::Unsupported;
    };
    // Every outer reference has to be the outer side of a top-level
    // `inner_col = outer_col` conjunct, and each such conjunct holds exactly
    // one. The conjuncts sit at the subquery's own level, so only the
    // subquery's own row sources are in scope there.
    let scope = select_qualifiers(select);
    let eq_join_conjuncts = and_conjuncts(select.selection.as_ref())
        .into_iter()
        .filter(|conjunct| is_eq_join_conjunct(conjunct, std::slice::from_ref(&scope)))
        .count();
    if eq_join_conjuncts != outer_refs || !has_aggregate(select) {
        return SubqueryKind::Unsupported;
    }
    SubqueryKind::PlannableCorrelated
}

/// The subquery is a single plain `SELECT`: no CTE, set operation, ordering,
/// limit, grouping, `HAVING`, `DISTINCT`, ... -- the only shape DataFusion
/// decorrelates.
fn plain_select(query: &Query) -> Option<&Select> {
    let Query {
        with: None,
        body,
        order_by: None,
        limit_clause: None,
        fetch: None,
        locks,
        for_clause: None,
        settings: None,
        format_clause: None,
        pipe_operators,
        ..
    } = query
    else {
        return None;
    };
    if !locks.is_empty() || !pipe_operators.is_empty() {
        return None;
    }
    let SetExpr::Select(select) = body.as_ref() else {
        return None;
    };
    let select = &**select;
    let Select {
        distinct: None,
        select_modifiers: None,
        top: None,
        into: None,
        lateral_views,
        prewhere: None,
        connect_by,
        cluster_by,
        distribute_by,
        sort_by,
        having: None,
        qualify: None,
        value_table_mode: None,
        exclude: None,
        group_by,
        ..
    } = select
    else {
        return None;
    };
    if !lateral_views.is_empty()
        || !connect_by.is_empty()
        || !cluster_by.is_empty()
        || !distribute_by.is_empty()
        || !sort_by.is_empty()
    {
        return None;
    }
    match group_by {
        GroupByExpr::Expressions(exprs, _) if exprs.is_empty() => Some(select),
        _ => None,
    }
}

/// The `SELECT` list contains a call to an aggregate function -- not a window
/// function, and not one inside a nested subquery, which aggregates that
/// subquery instead.
fn has_aggregate(select: &Select) -> bool {
    let mut finder = AggregateFinder::default();
    let _ = datafusion::sql::sqlparser::ast::Visit::visit(select, &mut finder);
    finder.found
}

#[derive(Default)]
struct AggregateFinder {
    /// The number of queries we are inside, below `select` itself.
    nested_queries: usize,
    found: bool,
}

impl Visitor for AggregateFinder {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &Query) -> ControlFlow<Self::Break> {
        self.nested_queries += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<Self::Break> {
        self.nested_queries -= 1;
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<Self::Break> {
        if self.nested_queries == 0
            && let Expr::Function(func) = expr
            && func.over.is_none()
            && is_aggregate_name(&func.name)
        {
            self.found = true;
        }
        ControlFlow::Continue(())
    }
}

/// The aggregate functions DataFusion ships with.
const AGGREGATE_FUNCTIONS: &[&str] = &[
    "any_value",
    "approx_distinct",
    "approx_median",
    "approx_percentile_cont",
    "approx_percentile_cont_with_weight",
    "array_agg",
    "avg",
    "bit_and",
    "bit_or",
    "bit_xor",
    "bool_and",
    "bool_or",
    "corr",
    "count",
    "covar_pop",
    "covar_samp",
    "first_value",
    "grouping",
    "last_value",
    "max",
    "median",
    "min",
    "nth_value",
    "percentile_cont",
    "regr_avgx",
    "regr_avgy",
    "regr_count",
    "regr_intercept",
    "regr_r2",
    "regr_slope",
    "regr_sxx",
    "regr_sxy",
    "regr_syy",
    "stddev",
    "stddev_pop",
    "stddev_samp",
    "string_agg",
    "sum",
    "var",
    "var_pop",
    "var_samp",
];

fn is_aggregate_name(name: &ObjectName) -> bool {
    match name.0.last() {
        Some(ObjectNamePart::Identifier(ident)) => {
            AGGREGATE_FUNCTIONS.contains(&normalize_ident(ident).as_str())
        }
        _ => false,
    }
}

/// Counts the column references in `query` whose qualifier does not resolve
/// to a row source of any query enclosing the reference *within* `query` --
/// that is, references to the outer query. Parameters (`$1`) are not column
/// references.
fn count_outer_refs(query: &Query) -> usize {
    let mut visitor = CorrelationVisitor::default();
    let _ = datafusion::sql::sqlparser::ast::Visit::visit(query, &mut visitor);
    visitor.outer_refs
}

#[derive(Default)]
struct CorrelationVisitor {
    /// The qualifiers visible at the current position, outermost scope first.
    scopes: Vec<HashSet<String>>,
    outer_refs: usize,
}

impl Visitor for CorrelationVisitor {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<Self::Break> {
        // CTE names qualify throughout the query they are declared in.
        let mut scope = HashSet::new();
        if let Some(with) = &query.with {
            for cte in &with.cte_tables {
                scope.insert(normalize_ident(&cte.alias.name));
            }
        }
        self.scopes.push(scope);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<Self::Break> {
        self.scopes.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<Self::Break> {
        self.scopes.push(select_qualifiers(select));
        ControlFlow::Continue(())
    }

    fn post_visit_select(&mut self, _select: &Select) -> ControlFlow<Self::Break> {
        self.scopes.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<Self::Break> {
        if let Expr::CompoundIdentifier(idents) = expr
            && !idents.is_empty()
            && is_outer_ref(idents, &self.scopes)
        {
            self.outer_refs += 1;
        }
        ControlFlow::Continue(())
    }
}

/// Whether `idents` (`qualifier.column`, or `schema.table.column` for an
/// unaliased table) is qualified by a name visible in no active scope.
fn is_outer_ref(idents: &[Ident], scopes: &[HashSet<String>]) -> bool {
    let visible = |ident: &Ident| {
        let name = normalize_ident(ident);
        scopes.iter().any(|scope| scope.contains(&name))
    };
    !visible(&idents[0]) && !(idents.len() >= 3 && visible(&idents[1]))
}

/// Postgres folds unquoted identifiers to lower case; quoted ones are exact.
fn normalize_ident(ident: &Ident) -> String {
    if ident.quote_style.is_none() {
        ident.value.to_lowercase()
    } else {
        ident.value.clone()
    }
}

/// Every name a column of `select`'s row sources can be qualified by.
fn select_qualifiers(select: &Select) -> HashSet<String> {
    let mut names = HashSet::new();
    for source in &select.from {
        collect_qualifiers(&source.relation, &mut names);
        for join in &source.joins {
            collect_qualifiers(&join.relation, &mut names);
        }
    }
    names
}

/// The name a row source is qualified by in a column reference: its alias, or
/// for a bare table or table function the bare name (`FROM pg_class` is
/// qualified as `pg_class.oid`).
fn collect_qualifiers(factor: &TableFactor, names: &mut HashSet<String>) {
    match factor {
        TableFactor::Table {
            alias: Some(alias), ..
        } => {
            names.insert(normalize_ident(&alias.name));
        }
        TableFactor::Table {
            name, alias: None, ..
        } => {
            if let Some(ObjectNamePart::Identifier(ident)) = name.0.last() {
                names.insert(normalize_ident(ident));
            }
        }
        TableFactor::Derived {
            alias: Some(alias), ..
        }
        | TableFactor::TableFunction {
            alias: Some(alias), ..
        }
        | TableFactor::Function {
            alias: Some(alias), ..
        }
        | TableFactor::UNNEST {
            alias: Some(alias), ..
        }
        | TableFactor::NestedJoin {
            alias: Some(alias), ..
        } => {
            names.insert(normalize_ident(&alias.name));
        }
        // A parenthesised join without an alias: its members qualify directly.
        TableFactor::NestedJoin {
            table_with_joins,
            alias: None,
        } => {
            collect_qualifiers(&table_with_joins.relation, names);
            for join in &table_with_joins.joins {
                collect_qualifiers(&join.relation, names);
            }
        }
        _ => {}
    }
}

/// The top-level `AND` conjuncts of a `WHERE` clause.
fn and_conjuncts(selection: Option<&Expr>) -> Vec<&Expr> {
    let Some(expr) = selection else {
        return Vec::new();
    };
    match unwrap_nested(expr) {
        Expr::BinaryOp {
            op: BinaryOperator::And,
            left,
            right,
        } => {
            let mut conjuncts = and_conjuncts(Some(left));
            conjuncts.extend(and_conjuncts(Some(right)));
            conjuncts
        }
        expr => vec![expr],
    }
}

fn unwrap_nested(mut expr: &Expr) -> &Expr {
    while let Expr::Nested(inner) = expr {
        expr = inner;
    }
    expr
}

/// `inner_col = outer_col`, in either order: the one correlated predicate
/// shape DataFusion's decorrelation accepts.
fn is_eq_join_conjunct(expr: &Expr, scopes: &[HashSet<String>]) -> bool {
    let Expr::BinaryOp {
        op: BinaryOperator::Eq,
        left,
        right,
    } = unwrap_nested(expr)
    else {
        return false;
    };
    let is_column = |expr: &Expr| matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_));
    if !(is_column(unwrap_nested(left)) && is_column(unwrap_nested(right))) {
        return false;
    }
    let is_outer = |expr: &Expr| {
        matches!(unwrap_nested(expr), Expr::CompoundIdentifier(idents)
            if !idents.is_empty() && is_outer_ref(idents, scopes))
    };
    is_outer(left) ^ is_outer(right)
}

impl VisitorMut for RemoveSubqueryFromProjectionVisitor {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        if let SetExpr::Select(select) = query.body.as_mut() {
            for projection in &mut select.projection {
                let expr = match projection {
                    SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => expr,
                    _ => continue,
                };
                let Expr::Subquery(subquery) = expr else {
                    continue;
                };
                match self.action(subquery) {
                    SubqueryAction::Keep => {}
                    SubqueryAction::AddLimit => {
                        subquery.limit_clause = Some(LimitClause::LimitOffset {
                            limit: Some(Expr::Value(
                                Value::Number("1".to_string(), false).with_empty_span(),
                            )),
                            offset: None,
                            limit_by: vec![],
                        });
                    }
                    SubqueryAction::ReplaceWithNull => {
                        *expr = Expr::Value(Value::Null.with_empty_span());
                    }
                }
            }
        }

        ControlFlow::Continue(())
    }
}

impl SqlStatementRewriteRule for RemoveSubqueryFromProjection {
    fn rewrite(&self, mut s: Statement) -> Statement {
        let mut visitor = RemoveSubqueryFromProjectionVisitor;
        let _ = s.visit(&mut visitor);

        s
    }
}

/// `select version()` should return column named `version` not `version()`
#[derive(Debug)]
pub struct FixVersionColumnName;

struct FixVersionColumnNameVisitor;

impl VisitorMut for FixVersionColumnNameVisitor {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        if let SetExpr::Select(select) = query.body.as_mut() {
            for projection in &mut select.projection {
                if let SelectItem::UnnamedExpr(Expr::Function(f)) = projection
                    && f.name.0.len() == 1
                    && let ObjectNamePart::Identifier(part) = &f.name.0[0]
                    && part.value == "version"
                    && let FunctionArguments::List(args) = &f.args
                    && args.args.is_empty()
                {
                    *projection = SelectItem::ExprWithAlias {
                        expr: Expr::Function(f.clone()),
                        alias: Ident::new("version"),
                    }
                }
            }
        }

        ControlFlow::Continue(())
    }
}

impl SqlStatementRewriteRule for FixVersionColumnName {
    fn rewrite(&self, mut s: Statement) -> Statement {
        let mut visitor = FixVersionColumnNameVisitor;
        let _ = s.visit(&mut visitor);

        s
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
    use datafusion::sql::sqlparser::parser::{Parser, ParserError};
    use std::sync::Arc;

    fn parse(sql: &str) -> Result<Vec<Statement>, ParserError> {
        let dialect = PostgreSqlDialect {};

        Parser::parse_sql(&dialect, sql)
    }

    fn rewrite(mut s: Statement, rules: &[Arc<dyn SqlStatementRewriteRule>]) -> Statement {
        for rule in rules {
            s = rule.rewrite(s);
        }

        s
    }

    macro_rules! assert_rewrite {
        ($rules:expr, $orig:expr, $rewt:expr) => {
            let sql = $orig;
            let statement = parse(sql).expect("Failed to parse").remove(0);

            let statement = rewrite(statement, $rules);
            assert_eq!(statement.to_string(), $rewt);
        };
    }

    #[test]
    fn test_alias_rewrite() {
        let rules: Vec<Arc<dyn SqlStatementRewriteRule>> =
            vec![Arc::new(AliasDuplicatedProjectionRewrite)];

        assert_rewrite!(
            &rules,
            "SELECT n.oid, n.* FROM pg_catalog.pg_namespace n",
            "SELECT n.oid AS __alias_oid, n.* FROM pg_catalog.pg_namespace n"
        );

        assert_rewrite!(
            &rules,
            "SELECT oid, * FROM pg_catalog.pg_namespace",
            "SELECT oid AS __alias_oid, * FROM pg_catalog.pg_namespace"
        );

        assert_rewrite!(
            &rules,
            "SELECT t1.oid, t2.* FROM tbl1 AS t1 JOIN tbl2 AS t2 ON t1.id = t2.id",
            "SELECT t1.oid, t2.* FROM tbl1 AS t1 JOIN tbl2 AS t2 ON t1.id = t2.id"
        );

        let sql = "SELECT n.oid,n.*,d.description FROM pg_catalog.pg_namespace n LEFT OUTER JOIN pg_catalog.pg_description d ON d.objoid=n.oid AND d.objsubid=0 AND d.classoid='pg_namespace' ORDER BY nspsname";
        let statement = parse(sql).expect("Failed to parse").remove(0);

        let statement = rewrite(statement, &rules);
        assert_eq!(
            statement.to_string(),
            "SELECT n.oid AS __alias_oid, n.*, d.description FROM pg_catalog.pg_namespace n LEFT OUTER JOIN pg_catalog.pg_description d ON d.objoid = n.oid AND d.objsubid = 0 AND d.classoid = 'pg_namespace' ORDER BY nspsname"
        );
    }

    #[test]
    fn test_prepend_unqualified_table_name() {
        let rules: Vec<Arc<dyn SqlStatementRewriteRule>> =
            vec![Arc::new(PrependUnqualifiedPgTableName)];

        assert_rewrite!(
            &rules,
            "SELECT * FROM pg_catalog.pg_namespace",
            "SELECT * FROM pg_catalog.pg_namespace"
        );

        assert_rewrite!(
            &rules,
            "SELECT * FROM pg_namespace",
            "SELECT * FROM pg_catalog.pg_namespace"
        );

        assert_rewrite!(
            &rules,
            "SELECT * FROM pg_type",
            "SELECT * FROM pg_catalog.pg_type"
        );

        assert_rewrite!(
            &rules,
            "SELECT typtype, typname, pg_type.oid FROM pg_catalog.pg_type LEFT JOIN pg_namespace as ns ON ns.oid = oid",
            "SELECT typtype, typname, pg_type.oid FROM pg_catalog.pg_type LEFT JOIN pg_catalog.pg_namespace AS ns ON ns.oid = oid"
        );

        assert_rewrite!(
            &rules,
            "SELECT * FROM pg_compat_test",
            "SELECT * FROM pg_compat_test"
        );

        assert_rewrite!(
            &rules,
            "SELECT * FROM pg_custom_table",
            "SELECT * FROM pg_custom_table"
        );
    }

    #[test]
    fn test_array_literal_fix() {
        let rules: Vec<Arc<dyn SqlStatementRewriteRule>> = vec![Arc::new(FixArrayLiteral)];

        assert_rewrite!(
            &rules,
            "SELECT '{a, abc}'::text[]",
            "SELECT ARRAY['a', 'abc']::TEXT[]"
        );

        assert_rewrite!(
            &rules,
            "SELECT '{1, 2}'::int[]",
            "SELECT ARRAY[1, 2]::INT[]"
        );

        assert_rewrite!(
            &rules,
            "SELECT '{t, f}'::bool[]",
            "SELECT ARRAY[t, f]::BOOL[]"
        );

        assert_rewrite!(
            &rules,
            "SELECT a = ANY('{r, l, e}')",
            "SELECT a = ANY(ARRAY['r', 'l', 'e'])"
        );

        assert_rewrite!(
            &rules,
            "SELECT a <> ALL('{r, l, e}')",
            "SELECT a <> ALL(ARRAY['r', 'l', 'e'])"
        );

        assert_rewrite!(
            &rules,
            "SELECT a = ANY('{1, 2}'::int[])",
            "SELECT a = ANY(ARRAY[1, 2]::INT[])"
        );

        // Non-literal ANY/ALL operands (arrays, functions, subqueries) are left
        // intact for DataFusion's native planner.
        assert_rewrite!(
            &rules,
            "SELECT a = ANY(current_schemas(true))",
            "SELECT a = ANY(current_schemas(true))"
        );

        assert_rewrite!(
            &rules,
            "SELECT a <> ALL(current_schemas(true))",
            "SELECT a <> ALL(current_schemas(true))"
        );

        assert_rewrite!(
            &rules,
            "SELECT a = ANY(SELECT b FROM tbl)",
            "SELECT a = ANY(SELECT b FROM tbl)"
        );
    }

    #[test]
    fn test_strip_callable_qualifier_from_table_function() {
        let rules: Vec<Arc<dyn SqlStatementRewriteRule>> = vec![Arc::new(StripCallableQualifier)];

        assert_rewrite!(
            &rules,
            "SELECT * FROM pg_catalog.pg_get_keywords()",
            "SELECT * FROM pg_get_keywords()"
        );
    }

    #[test]
    fn test_current_schema() {
        let rules: Vec<Arc<dyn SqlStatementRewriteRule>> =
            vec![Arc::new(CurrentSchemaToFunctionCall)];

        // Bare unquoted current_schema -> current_schema()
        assert_rewrite!(&rules, "SELECT current_schema", "SELECT current_schema()");
        assert_rewrite!(&rules, "SELECT CURRENT_SCHEMA", "SELECT current_schema()");
        // Quoted identifier stays untouched
        assert_rewrite!(
            &rules,
            "SELECT \"current_schema\" FROM t",
            "SELECT \"current_schema\" FROM t"
        );
        // current_user / current_catalog are resolved via UDF aliases and pass
        // through unchanged.
        assert_rewrite!(&rules, "SELECT current_user", "SELECT current_user");
        assert_rewrite!(&rules, "SELECT current_catalog", "SELECT current_catalog");
    }

    #[test]
    fn test_strip_collate() {
        let rules: Vec<Arc<dyn SqlStatementRewriteRule>> = vec![Arc::new(StripCollate)];

        assert_rewrite!(
            &rules,
            "SELECT c.oid, c.relname FROM pg_catalog.pg_class c WHERE c.relname COLLATE pg_catalog.default = 'foo'",
            "SELECT c.oid, c.relname FROM pg_catalog.pg_class c WHERE c.relname = 'foo'"
        );

        // Combined with OPERATOR(...) syntax: only COLLATE is stripped here;
        // the operator is left for RewritePgCatalogOperator (next test).
        assert_rewrite!(
            &rules,
            "SELECT c.oid, c.relname FROM pg_catalog.pg_class c WHERE c.relname OPERATOR(pg_catalog.~) '^(tablename)$' COLLATE pg_catalog.default ORDER BY 2, 3;",
            "SELECT c.oid, c.relname FROM pg_catalog.pg_class c WHERE c.relname OPERATOR(pg_catalog.~) '^(tablename)$' ORDER BY 2, 3"
        );
    }

    #[test]
    fn test_rewrite_pg_catalog_operator() {
        let rules: Vec<Arc<dyn SqlStatementRewriteRule>> = vec![Arc::new(RewritePgCatalogOperator)];

        // Every pg_catalog operator with an exact builtin equivalent is mapped
        // to the bare spelling of that builtin.
        for (name, builtin) in [
            ("=", "="),
            ("<>", "<>"),
            ("<", "<"),
            ("<=", "<="),
            (">", ">"),
            (">=", ">="),
            ("+", "+"),
            ("-", "-"),
            ("*", "*"),
            ("/", "/"),
            ("%", "%"),
            ("^", "^"),
            ("&", "&"),
            ("|", "|"),
            ("#", "#"),
            ("<<", "<<"),
            (">>", ">>"),
            ("||", "||"),
            ("~", "~"),
            ("~*", "~*"),
            ("!~", "!~"),
            ("!~*", "!~*"),
            ("~~", "~~"),
            ("~~*", "~~*"),
            ("!~~", "!~~"),
            ("!~~*", "!~~*"),
        ] {
            assert_rewrite!(
                &rules,
                &format!("SELECT a OPERATOR(pg_catalog.{name}) b"),
                format!("SELECT a {builtin} b")
            );
        }

        // The unqualified `OPERATOR(name)` (resolved through search_path, where
        // pg_catalog is implicitly searched) and the catalog-qualified
        // `OPERATOR(db.pg_catalog.name)` spellings denote the same operators.
        assert_rewrite!(&rules, "SELECT 1 OPERATOR(=) 1", "SELECT 1 = 1");
        assert_rewrite!(
            &rules,
            "SELECT 1 OPERATOR(datafusion.pg_catalog.=) 1",
            "SELECT 1 = 1"
        );

        // Operators outside pg_catalog, and pg_catalog operators without a
        // builtin DataFusion equivalent, are left untouched for DataFusion to
        // report.
        assert_rewrite!(
            &rules,
            "SELECT 1 OPERATOR(public.=) 1",
            "SELECT 1 OPERATOR(public.=) 1"
        );
        assert_rewrite!(
            &rules,
            "SELECT 1 OPERATOR(pg_catalog.<->) 1",
            "SELECT 1 OPERATOR(pg_catalog.<->) 1"
        );
        assert_rewrite!(
            &rules,
            "SELECT 1 OPERATOR(pg_catalog.&&) 1",
            "SELECT 1 OPERATOR(pg_catalog.&&) 1"
        );
        assert_rewrite!(
            &rules,
            "SELECT 1 OPERATOR(pg_catalog.^@) 1",
            "SELECT 1 OPERATOR(pg_catalog.^@) 1"
        );

        // The catalog lookups tokio-postgres (>= 0.7.19) issues from `prepare`
        // for every unknown type OID: `=` must rewrite in JOIN conditions and
        // WHERE alike, and `>` in a predicate.
        assert_rewrite!(
            &rules,
            "SELECT t.typname, t.typtype, t.typelem, r.rngsubtype, t.typbasetype, n.nspname, t.typrelid FROM pg_catalog.pg_type t LEFT OUTER JOIN pg_catalog.pg_range r ON r.rngtypid OPERATOR(pg_catalog.=) t.oid INNER JOIN pg_catalog.pg_namespace n ON t.typnamespace OPERATOR(pg_catalog.=) n.oid WHERE t.oid OPERATOR(pg_catalog.=) $1",
            "SELECT t.typname, t.typtype, t.typelem, r.rngsubtype, t.typbasetype, n.nspname, t.typrelid FROM pg_catalog.pg_type t LEFT OUTER JOIN pg_catalog.pg_range r ON r.rngtypid = t.oid INNER JOIN pg_catalog.pg_namespace n ON t.typnamespace = n.oid WHERE t.oid = $1"
        );
        assert_rewrite!(
            &rules,
            "SELECT attname, atttypid FROM pg_catalog.pg_attribute WHERE attrelid OPERATOR(pg_catalog.=) $1 AND NOT attisdropped AND attnum OPERATOR(pg_catalog.>) 0 ORDER BY attnum",
            "SELECT attname, atttypid FROM pg_catalog.pg_attribute WHERE attrelid = $1 AND NOT attisdropped AND attnum > 0 ORDER BY attnum"
        );

        // The original psql \d shape: OPERATOR + COLLATE together. The operator
        // arm fires; COLLATE is left for StripCollate.
        assert_rewrite!(
            &rules,
            "SELECT c.oid, c.relname FROM pg_catalog.pg_class c WHERE c.relname OPERATOR(pg_catalog.~) '^(tablename)$' COLLATE pg_catalog.default ORDER BY 2, 3;",
            "SELECT c.oid, c.relname FROM pg_catalog.pg_class c WHERE c.relname ~ '^(tablename)$' COLLATE pg_catalog.default ORDER BY 2, 3"
        );
    }

    #[test]
    fn test_remove_subquery() {
        let rules: Vec<Arc<dyn SqlStatementRewriteRule>> =
            vec![Arc::new(RemoveSubqueryFromProjection)];

        assert_rewrite!(
            &rules,
            "SELECT a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod), (SELECT pg_catalog.pg_get_expr(d.adbin, d.adrelid, true) FROM pg_catalog.pg_attrdef d WHERE d.adrelid = a.attrelid AND d.adnum = a.attnum AND a.atthasdef), a.attnotnull, (SELECT c.collname FROM pg_catalog.pg_collation c, pg_catalog.pg_type t WHERE c.oid = a.attcollation AND t.oid = a.atttypid AND a.attcollation <> t.typcollation LIMIT 1) AS attcollation, a.attidentity, a.attgenerated FROM pg_catalog.pg_attribute a WHERE a.attrelid = '16384' AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum;",
            "SELECT a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod), NULL, a.attnotnull, NULL AS attcollation, a.attidentity, a.attgenerated FROM pg_catalog.pg_attribute a WHERE a.attrelid = '16384' AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum"
        );
    }

    #[test]
    fn test_keep_simple_aggregated_subquery() {
        let rules: Vec<Arc<dyn SqlStatementRewriteRule>> =
            vec![Arc::new(RemoveSubqueryFromProjection)];

        assert_rewrite!(
            &rules,
            "SELECT id, (SELECT COUNT(*) FROM pg_catalog.pg_attribute) AS attr_count FROM pg_catalog.pg_class",
            "SELECT id, (SELECT COUNT(*) FROM pg_catalog.pg_attribute LIMIT 1) AS attr_count FROM pg_catalog.pg_class"
        );
    }

    // A correlated aggregate over equality conjuncts is the shape DataFusion
    // decorrelates into a left join, so it is kept -- and must NOT get a
    // `LIMIT 1`, which defeats the decorrelation.
    #[test]
    fn test_keep_plannable_correlated_subquery() {
        let rules: Vec<Arc<dyn SqlStatementRewriteRule>> =
            vec![Arc::new(RemoveSubqueryFromProjection)];

        // Several equality conjuncts, an inner join on a second table, and
        // an unaliased outer table qualified by its bare name.
        for sql in [
            "SELECT a.attname, (SELECT COUNT(*) FROM pg_catalog.pg_attribute WHERE attrelid = a.oid) AS count FROM pg_catalog.pg_attribute a",
            "SELECT c.relname, (SELECT max(i.indkey) FROM pg_catalog.pg_index i, pg_catalog.pg_class t WHERE t.oid = i.indrelid AND i.indrelid = c.oid AND i.indnatts = 1) AS x FROM pg_catalog.pg_class c",
            "SELECT relname, (SELECT count(*) FROM pg_catalog.pg_attribute WHERE attrelid = pg_class.oid) AS n FROM pg_catalog.pg_class",
            // correlation through a derived table's alias
            "SELECT c.relname, (SELECT count(*) FROM (SELECT attrelid FROM pg_catalog.pg_attribute) x WHERE x.attrelid = c.oid) AS n FROM pg_catalog.pg_class c",
            // unaliased inner table qualified by bare and schema-qualified names
            "SELECT c.relname, (SELECT count(*) FROM pg_catalog.pg_attribute WHERE pg_attribute.attrelid = c.oid) AS n FROM pg_catalog.pg_class c",
            "SELECT c.relname, (SELECT count(*) FROM pg_catalog.pg_attribute WHERE pg_catalog.pg_attribute.attrelid = c.oid) AS n FROM pg_catalog.pg_class c",
            // a schema-qualified aggregate name, and a bound parameter that
            // is not a correlation
            "SELECT c.relname, (SELECT pg_catalog.count(*) FROM pg_catalog.pg_attribute WHERE attrelid = c.oid AND attnum > $1) AS n FROM pg_catalog.pg_class c",
            // an unqualified inner column on the other side of the equality
            "SELECT c.relname, (SELECT count(*) FROM pg_catalog.pg_attribute WHERE attrelid = c.oid AND attnotnull) AS n FROM pg_catalog.pg_class c",
        ] {
            assert_rewrite!(&rules, sql, sql);
        }
    }

    // Correlated in a way DataFusion cannot plan: replaced with NULL rather
    // than failing the statement.
    #[test]
    fn test_remove_unplannable_correlated_subquery() {
        let rules: Vec<Arc<dyn SqlStatementRewriteRule>> =
            vec![Arc::new(RemoveSubqueryFromProjection)];

        // Not aggregated (the psql `\d` and issue #489 shapes).
        assert_rewrite!(
            &rules,
            "SELECT t.typname, (SELECT n.nspname FROM pg_catalog.pg_namespace n WHERE n.oid = t.typnamespace) AS nsp FROM pg_catalog.pg_type t",
            "SELECT t.typname, NULL AS nsp FROM pg_catalog.pg_type t"
        );
        assert_rewrite!(
            &rules,
            "SELECT a.attname, (SELECT attname FROM pg_catalog.pg_attribute WHERE attrelid = a.attrelid) AS first FROM pg_catalog.pg_attribute a",
            "SELECT a.attname, NULL AS first FROM pg_catalog.pg_attribute a"
        );

        // Aggregated, but the correlation is not a top-level equality conjunct.
        let alias = "SELECT c.relname, ";
        for (projection, nsp) in [
            // a second, non-equality correlated conjunct
            (
                "(SELECT count(*) FROM pg_catalog.pg_attrdef d WHERE d.adrelid = c.oid AND c.atthasdef) AS n",
                "NULL AS n",
            ),
            // correlated through OR
            (
                "(SELECT count(*) FROM pg_catalog.pg_attribute WHERE attrelid = c.oid OR attrelid = 0) AS n",
                "NULL AS n",
            ),
            // a non-equality operator
            (
                "(SELECT count(*) FROM pg_catalog.pg_attribute WHERE attrelid <> c.oid) AS n",
                "NULL AS n",
            ),
            // outer references on both sides
            (
                "(SELECT count(*) FROM pg_catalog.pg_attribute WHERE c.oid = c.oid) AS n",
                "NULL AS n",
            ),
            // the outer reference inside an expression
            (
                "(SELECT count(*) FROM pg_catalog.pg_attribute WHERE attrelid = c.oid + 1) AS n",
                "NULL AS n",
            ),
            // correlated in FILTER rather than WHERE
            (
                "(SELECT count(*) FILTER (WHERE attrelid = c.oid) FROM pg_catalog.pg_attribute) AS n",
                "NULL AS n",
            ),
            // correlated in the select list
            (
                "(SELECT c.relname || count(*) FROM pg_catalog.pg_attribute) AS n",
                "NULL AS n",
            ),
            // the aggregate is in a nested subquery, not this one
            (
                "(SELECT (SELECT count(*) FROM pg_catalog.pg_attribute x WHERE x.attrelid = c.oid) FROM pg_catalog.pg_type) AS n",
                "NULL AS n",
            ),
            // a window function is not an aggregate
            (
                "(SELECT count(*) OVER () FROM pg_catalog.pg_attribute WHERE attrelid = c.oid) AS n",
                "NULL AS n",
            ),
            // an unknown function is not assumed to be an aggregate
            (
                "(SELECT some_udf(attname) FROM pg_catalog.pg_attribute WHERE attrelid = c.oid) AS n",
                "NULL AS n",
            ),
        ] {
            let sql = format!("{alias}{projection} FROM pg_catalog.pg_class c");
            let expected = format!("{alias}{nsp} FROM pg_catalog.pg_class c");
            assert_rewrite!(&rules, sql.as_str(), expected.as_str());
        }

        // Aggregated over equality conjuncts, but with a clause DataFusion's
        // decorrelation does not accept.
        for sql in [
            "SELECT c.relname, (SELECT count(*) FROM pg_catalog.pg_attribute WHERE attrelid = c.oid GROUP BY attnotnull) AS n FROM pg_catalog.pg_class c",
            "SELECT c.relname, (SELECT count(*) FROM pg_catalog.pg_attribute WHERE attrelid = c.oid ORDER BY 1) AS n FROM pg_catalog.pg_class c",
            "SELECT c.relname, (SELECT count(*) FROM pg_catalog.pg_attribute WHERE attrelid = c.oid LIMIT 1) AS n FROM pg_catalog.pg_class c",
            "SELECT c.relname, (SELECT DISTINCT count(*) FROM pg_catalog.pg_attribute WHERE attrelid = c.oid) AS n FROM pg_catalog.pg_class c",
            "SELECT c.relname, (SELECT count(*) FROM pg_catalog.pg_attribute WHERE attrelid = c.oid UNION ALL SELECT 0) AS n FROM pg_catalog.pg_class c",
        ] {
            let expected = format!("{alias}NULL AS n FROM pg_catalog.pg_class c");
            assert_rewrite!(&rules, sql, expected.as_str());
        }
    }

    #[test]
    fn test_remove_non_aggregated_subquery() {
        let rules: Vec<Arc<dyn SqlStatementRewriteRule>> =
            vec![Arc::new(RemoveSubqueryFromProjection)];

        assert_rewrite!(
            &rules,
            "SELECT id, (SELECT attname FROM pg_catalog.pg_attribute LIMIT 1) AS first_attr FROM pg_catalog.pg_class",
            "SELECT id, (SELECT attname FROM pg_catalog.pg_attribute LIMIT 1) AS first_attr FROM pg_catalog.pg_class"
        );
    }

    #[test]
    fn test_keep_simple_scalar_subquery() {
        let rules: Vec<Arc<dyn SqlStatementRewriteRule>> =
            vec![Arc::new(RemoveSubqueryFromProjection)];

        assert_rewrite!(
            &rules,
            "SELECT (SELECT 1) AS constant",
            "SELECT (SELECT 1 LIMIT 1) AS constant"
        );

        assert_rewrite!(
            &rules,
            "SELECT (SELECT 'value') AS str_val",
            "SELECT (SELECT 'value' LIMIT 1) AS str_val"
        );
    }

    // References that resolve inside the subquery are not correlations. The
    // old check only knew about explicitly aliased plain tables, so every one
    // of these was replaced with NULL (issue #489).
    #[test]
    fn test_uncorrelated_subquery_scope_resolution() {
        let rules: Vec<Arc<dyn SqlStatementRewriteRule>> =
            vec![Arc::new(RemoveSubqueryFromProjection)];

        for (sql, expected) in [
            // Issue #489: a VALUES row source with a column alias
            (
                "SELECT (SELECT max(w.y) FROM (VALUES (1), (5)) AS w(y)) AS top",
                "SELECT (SELECT max(w.y) FROM (VALUES (1), (5)) AS w (y) LIMIT 1) AS top",
            ),
            // Issue #489: a bound parameter is not an outer reference
            (
                "SELECT (SELECT c.relname FROM pg_catalog.pg_class c WHERE c.oid = $1) AS rel",
                "SELECT (SELECT c.relname FROM pg_catalog.pg_class c WHERE c.oid = $1 LIMIT 1) AS rel",
            ),
            // a derived table's alias
            (
                "SELECT (SELECT max(w.y) FROM (SELECT 1 AS y UNION ALL SELECT 5) AS w) AS top",
                "SELECT (SELECT max(w.y) FROM (SELECT 1 AS y UNION ALL SELECT 5) AS w LIMIT 1) AS top",
            ),
            // a reference inside a derived table to that query's own alias
            (
                "SELECT (SELECT count(*) FROM (SELECT c.oid FROM pg_catalog.pg_class c WHERE c.relkind = 'r') AS d) AS n",
                "SELECT (SELECT count(*) FROM (SELECT c.oid FROM pg_catalog.pg_class c WHERE c.relkind = 'r') AS d LIMIT 1) AS n",
            ),
            // a nested subquery's own FROM alias
            (
                "SELECT (SELECT count(*) FROM pg_catalog.pg_type t WHERE t.oid IN (SELECT c.reltype FROM pg_catalog.pg_class c WHERE c.oid = t.typrelid)) AS n",
                "SELECT (SELECT count(*) FROM pg_catalog.pg_type t WHERE t.oid IN (SELECT c.reltype FROM pg_catalog.pg_class c WHERE c.oid = t.typrelid) LIMIT 1) AS n",
            ),
            // UNION operands have their own scopes
            (
                "SELECT (SELECT count(*) FROM (SELECT a.oid FROM pg_catalog.pg_class a UNION ALL SELECT b.oid FROM pg_catalog.pg_attribute b) AS u) AS n",
                "SELECT (SELECT count(*) FROM (SELECT a.oid FROM pg_catalog.pg_class a UNION ALL SELECT b.oid FROM pg_catalog.pg_attribute b) AS u LIMIT 1) AS n",
            ),
            // an unaliased table is qualified by its bare name, and a
            // schema-qualified column by the table name in the middle
            (
                "SELECT (SELECT count(*) FROM pg_catalog.pg_attribute WHERE pg_attribute.attrelid = 1) AS n",
                "SELECT (SELECT count(*) FROM pg_catalog.pg_attribute WHERE pg_attribute.attrelid = 1 LIMIT 1) AS n",
            ),
            (
                "SELECT (SELECT count(*) FROM pg_catalog.pg_attribute WHERE pg_catalog.pg_attribute.attrelid = 1) AS n",
                "SELECT (SELECT count(*) FROM pg_catalog.pg_attribute WHERE pg_catalog.pg_attribute.attrelid = 1 LIMIT 1) AS n",
            ),
            // a table function's alias, and an unaliased one by its name
            (
                "SELECT (SELECT count(*) FROM generate_series(1, 3) g WHERE g > 1) AS n",
                "SELECT (SELECT count(*) FROM generate_series(1, 3) g WHERE g > 1 LIMIT 1) AS n",
            ),
            (
                "SELECT (SELECT count(*) FROM generate_series(1, 3) WHERE generate_series > 1) AS n",
                "SELECT (SELECT count(*) FROM generate_series(1, 3) WHERE generate_series > 1 LIMIT 1) AS n",
            ),
            // a CTE name qualifies throughout its query
            (
                "SELECT (WITH x AS (SELECT oid FROM pg_catalog.pg_class) SELECT count(*) FROM x WHERE x.oid = 1) AS n",
                "SELECT (WITH x AS (SELECT oid FROM pg_catalog.pg_class) SELECT count(*) FROM x WHERE x.oid = 1 LIMIT 1) AS n",
            ),
            // an inner alias shadows an outer one of the same name
            (
                "SELECT c.oid, (SELECT count(*) FROM pg_catalog.pg_namespace c WHERE c.oid = 1) AS n FROM pg_catalog.pg_class c",
                "SELECT c.oid, (SELECT count(*) FROM pg_catalog.pg_namespace c WHERE c.oid = 1 LIMIT 1) AS n FROM pg_catalog.pg_class c",
            ),
        ] {
            assert_rewrite!(&rules, sql, expected);
        }

        // ... while a reference that resolves nowhere inside the subquery
        // still does make it correlated, however deeply it is buried.
        assert_rewrite!(
            &rules,
            "SELECT a.attname, (SELECT attname FROM pg_catalog.pg_type t WHERE t.oid IN (SELECT c.reltype FROM pg_catalog.pg_class c WHERE c.oid = a.attrelid)) AS n FROM pg_catalog.pg_attribute a",
            "SELECT a.attname, NULL AS n FROM pg_catalog.pg_attribute a"
        );
        // Unquoted identifiers fold to lower case, as in Postgres.
        assert_rewrite!(
            &rules,
            "SELECT C.relname, (SELECT attname FROM pg_catalog.pg_attribute WHERE attrelid = c.oid) AS n FROM pg_catalog.pg_class C",
            "SELECT C.relname, NULL AS n FROM pg_catalog.pg_class C"
        );
    }

    #[test]
    fn test_version_rewrite() {
        let rules: Vec<Arc<dyn SqlStatementRewriteRule>> = vec![Arc::new(FixVersionColumnName)];

        assert_rewrite!(&rules, "SELECT version()", "SELECT version() AS version");

        // Make sure we don't rewrite things we should leave alone
        assert_rewrite!(&rules, "SELECT version() as foo", "SELECT version() AS foo");
        assert_rewrite!(&rules, "SELECT version(foo)", "SELECT version(foo)");
        assert_rewrite!(&rules, "SELECT foo.version()", "SELECT foo.version()");
    }

    #[test]
    fn test_rewrite_regcast_numeric_string_to_literal() {
        // A numeric string resolves directly to the literal oid (Postgres
        // semantics), avoiding a subquery.
        let rules: Vec<Arc<dyn SqlStatementRewriteRule>> =
            vec![Arc::new(RewriteRegCastToSubquery::new())];

        assert_rewrite!(&rules, "SELECT '16417'::regclass", "SELECT 16417");
        // pg_catalog.-qualified and uppercase spellings normalize to the same kind.
        assert_rewrite!(
            &rules,
            "SELECT '16417'::pg_catalog.regclass",
            "SELECT 16417"
        );
    }

    #[test]
    fn test_rewrite_regcast_name_string_to_subquery() {
        let rules: Vec<Arc<dyn SqlStatementRewriteRule>> =
            vec![Arc::new(RewriteRegCastToSubquery::new())];

        // Name string -> scalar subquery against the backing catalog table.
        // The exact spelling of the subquery is part of the contract, so pin it.
        assert_rewrite!(
            &rules,
            "SELECT 'public'::regnamespace",
            "SELECT (SELECT oid FROM pg_catalog.pg_namespace WHERE nspname = 'public')"
        );
        assert_rewrite!(
            &rules,
            "SELECT 'pg_class'::regclass",
            "SELECT (SELECT c.oid FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON c.relnamespace = n.oid CROSS JOIN (SELECT parse_ident('pg_class'::TEXT) AS parts) WHERE array_length(parts, 1) IN (1, 2) AND ((array_length(parts, 1) = 1 AND n.nspname = current_schema() AND c.relname = parts[1]) OR (array_length(parts, 1) = 2 AND n.nspname = parts[1] AND c.relname = parts[2])))"
        );
        assert_rewrite!(
            &rules,
            "SELECT 'array_in'::regproc",
            "SELECT (SELECT oid FROM pg_catalog.pg_proc WHERE proname = 'array_in')"
        );
        assert_rewrite!(
            &rules,
            "SELECT 'integer'::regtype",
            "SELECT (SELECT oid FROM pg_catalog.pg_type WHERE typname = 'integer')"
        );

        // Works inside a comparison, where clients actually use it.
        assert_rewrite!(
            &rules,
            "SELECT 1 WHERE classoid = 'pg_class'::regclass",
            "SELECT 1 WHERE classoid = (SELECT c.oid FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON c.relnamespace = n.oid CROSS JOIN (SELECT parse_ident('pg_class'::TEXT) AS parts) WHERE array_length(parts, 1) IN (1, 2) AND ((array_length(parts, 1) = 1 AND n.nspname = current_schema() AND c.relname = parts[1]) OR (array_length(parts, 1) = 2 AND n.nspname = parts[1] AND c.relname = parts[2])))"
        );
    }

    #[test]
    fn test_rewrite_regclass_uses_parse_ident_schema_aware_lookup() {
        let rules: Vec<Arc<dyn SqlStatementRewriteRule>> =
            vec![Arc::new(RewriteRegCastToSubquery::new())];

        let lookup = "SELECT c.oid FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON c.relnamespace = n.oid CROSS JOIN (SELECT parse_ident($1::TEXT) AS parts) WHERE array_length(parts, 1) IN (1, 2) AND ((array_length(parts, 1) = 1 AND n.nspname = current_schema() AND c.relname = parts[1]) OR (array_length(parts, 1) = 2 AND n.nspname = parts[1] AND c.relname = parts[2]))";

        // A bound portal parameter remains a parameter through the parse_ident
        // lookup and outer oid cast.
        assert_rewrite!(
            &rules,
            "SELECT $1::regclass::oid",
            format!("SELECT ({lookup})::oid")
        );
        // The pg_catalog-qualified spelling normalizes to the same template.
        assert_rewrite!(
            &rules,
            "SELECT $1::pg_catalog.regclass",
            format!("SELECT ({lookup})")
        );
        // parse_ident preserves quoted, case-sensitive unqualified names.
        assert_rewrite!(
            &rules,
            "SELECT '\"Mixed Case\"'::regclass",
            format!("SELECT ({})", lookup.replace("$1", "'\"Mixed Case\"'"))
        );
        // Two explicit quoted components select the supplied schema and relation.
        assert_rewrite!(
            &rules,
            "SELECT '\"Mixed Schema\".\"Mixed Table\"'::regclass",
            format!(
                "SELECT ({})",
                lookup.replace("$1", "'\"Mixed Schema\".\"Mixed Table\"'")
            )
        );
        // Invalid and over-qualified names are guarded by the component count.
        assert_rewrite!(
            &rules,
            "SELECT 'too.many.parts'::regclass",
            format!("SELECT ({})", lookup.replace("$1", "'too.many.parts'"))
        );
        assert_rewrite!(
            &rules,
            "SELECT 'too..many'::regclass",
            format!("SELECT ({})", lookup.replace("$1", "'too..many'"))
        );
    }

    #[test]
    fn test_rewrite_regclass_leaves_direct_relname_predicate_unchanged() {
        let rules: Vec<Arc<dyn SqlStatementRewriteRule>> =
            vec![Arc::new(RewriteRegCastToSubquery::new())];

        assert_rewrite!(
            &rules,
            "SELECT oid FROM pg_catalog.pg_class WHERE relname = $1",
            "SELECT oid FROM pg_catalog.pg_class WHERE relname = $1"
        );
    }

    #[test]
    fn test_rewrite_regcast_leaves_reverse_and_unknown_alone() {
        let rules: Vec<Arc<dyn SqlStatementRewriteRule>> =
            vec![Arc::new(RewriteRegCastToSubquery::new())];

        // Reverse direction (column operand) is NOT rewritten -- left for
        // PgOidTypePlanner so the cast still parses.
        assert_rewrite!(
            &rules,
            "SELECT prorettype::regtype",
            "SELECT prorettype::regtype"
        );
        // A cast whose type is not one of the four resolvable oid-alias kinds
        // is left alone (not crashed on, not rewritten).
        assert_rewrite!(&rules, "SELECT 'x'::regrole", "SELECT 'x'::regrole");
        // A numeric operand cast to a non-oid type is left alone.
        assert_rewrite!(&rules, "SELECT '1'::int4", "SELECT '1'::INT4");
    }
}
