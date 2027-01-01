use std::sync::Arc;

use datafusion::sql::sqlparser::ast::Statement;
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use datafusion::sql::sqlparser::parser::Parser;
use datafusion::sql::sqlparser::parser::ParserError;
use datafusion::sql::sqlparser::tokenizer::Token;
use datafusion::sql::sqlparser::tokenizer::TokenWithSpan;

use super::rules::AliasDuplicatedProjectionRewrite;
use super::rules::CurrentSchemaToFunctionCall;
use super::rules::FixArrayLiteral;
use super::rules::FixVersionColumnName;
use super::rules::PostgresExpressions;
use super::rules::PrependUnqualifiedPgTableName;
use super::rules::RecursiveLookup;
use super::rules::RemoveSubqueryFromProjection;
use super::rules::RewritePgCatalogOperator;
use super::rules::RewriteRegCastToSubquery;
use super::rules::SerialToInteger;
use super::rules::SqlStatementRewriteRule;
use super::rules::StripCallableQualifier;
use super::rules::StripCollate;
use super::rules::SubqueryFunctionArgument;

/// Last-resort replacements for whole client queries that DataFusion cannot
/// execute and cannot be fixed by a SQL rewrite rule.
///
/// Each entry is a `(client_sql, replacement_sql)` pair. The parser tokenizes
/// both at construction time (see [`PostgresCompatibilityParser::new`]) and the
/// input is checked one statement at a time, before any rewrite rule runs.
///
/// # How matching works
///
/// * **Token-level, whitespace-insensitive:** only non-whitespace, non-`;`
///   tokens are compared, so formatting differences (indentation, newlines,
///   spacing) do not matter.
/// * **Whole statements only:** never replace a subquery, a prefix of a
///   larger query, or tokens spanning a statement boundary.
/// * **`$N` placeholders** match psql's literal or parameterized OIDs.
///
/// # When to add or remove an entry
///
/// These entries exist solely because of a specific DataFusion limitation.
/// Each entry's comment names the limitation and a removal condition. Before
/// adding a new entry, check whether a general SQL rewrite rule (or better, an
/// analyzer rule / type planner, as was done for oid resolution) can handle it
/// instead -- those are preferred because they are metadata-aware and
/// order-independent.
const BLACKLIST_SQL_MAPPING: &[(&str, &str)] = &[
    // pgcli -- foreign-key column lookup
    //
    // Blocked by: `unnest(<scalar subquery>)` -- DataFusion cannot unnest the
    //   result of a subquery (here, `array_agg(...)` over a correlated join).
    // Remove when: DF supports unnesting arbitrary subquery results.
    (
"SELECT s_p.nspname AS parentschema,
                               t_p.relname AS parenttable,
                               unnest((
                                select
                                    array_agg(attname ORDER BY i)
                                from
                                    (select unnest(confkey) as attnum, generate_subscripts(confkey, 1) as i) x
                                    JOIN pg_catalog.pg_attribute c USING(attnum)
                                    WHERE c.attrelid = fk.confrelid
                                )) AS parentcolumn,
                               s_c.nspname AS childschema,
                               t_c.relname AS childtable,
                               unnest((
                                select
                                    array_agg(attname ORDER BY i)
                                from
                                    (select unnest(conkey) as attnum, generate_subscripts(conkey, 1) as i) x
                                    JOIN pg_catalog.pg_attribute c USING(attnum)
                                    WHERE c.attrelid = fk.conrelid
                                )) AS childcolumn
                        FROM pg_catalog.pg_constraint fk
                        JOIN pg_catalog.pg_class      t_p ON t_p.oid = fk.confrelid
                        JOIN pg_catalog.pg_namespace  s_p ON s_p.oid = t_p.relnamespace
                        JOIN pg_catalog.pg_class      t_c ON t_c.oid = fk.conrelid
                        JOIN pg_catalog.pg_namespace  s_c ON s_c.oid = t_c.relnamespace
                        WHERE fk.contype = 'f'",
"SELECT
   NULL::TEXT AS parentschema,
   NULL::TEXT AS parenttable,
   NULL::TEXT AS parentcolumn,
   NULL::TEXT AS childschema,
   NULL::TEXT AS childtable,
   NULL::TEXT AS childcolumn
 WHERE false"),

    // psql \d <table> -- row policies (polrelid bound via the $1 wildcard)
    //
    // `array(SELECT ...)` is now planned natively, so the constructor is no
    // longer the blocker. What still fails is `oid = any(pol.polroles)`:
    // `pg_policy.polroles` is an `oid[]` exported as a text array, so
    // `array_has` sees (Utf8, Int32) and rejects the comparison.
    // Remove when: `pg_policy.polroles` is typed as `oid[]`, as `pg_index.indkey`
    //   and `pg_constraint.conkey` already are.
    (
"SELECT pol.polname, pol.polpermissive,
          CASE WHEN pol.polroles = '{0}' THEN NULL ELSE pg_catalog.array_to_string(array(select rolname from pg_catalog.pg_roles where oid = any (pol.polroles) order by 1),',') END,
          pg_catalog.pg_get_expr(pol.polqual, pol.polrelid),
          pg_catalog.pg_get_expr(pol.polwithcheck, pol.polrelid),
          CASE pol.polcmd
            WHEN 'r' THEN 'SELECT'
            WHEN 'a' THEN 'INSERT'
            WHEN 'w' THEN 'UPDATE'
            WHEN 'd' THEN 'DELETE'
            END AS cmd
        FROM pg_catalog.pg_policy pol
        WHERE pol.polrelid = $1 ORDER BY 1;",
"SELECT
   NULL::TEXT AS polname,
   NULL::TEXT AS polpermissive,
   NULL::TEXT AS array_to_string,
   NULL::TEXT AS pg_get_expr_1,
   NULL::TEXT AS pg_get_expr_2,
   NULL::TEXT AS cmd
 WHERE false"
    ),

    // psql \d <table> -- publications (prrelid / oid bound via $1)
    //
    // Blocked by: the three UNION branches each project two unnamed `NULL`
    //   columns, yielding duplicate/empty projection names that DataFusion
    //   rejects. (The `generate_series(0, array_upper(...))` over a correlated
    //   `int2[]` would also fail, but the duplicate-name error fires first.)
    // Remove when: DF tolerates duplicate/unnamed NULL projection columns,
    //   or an aliasing rule can assign synthetic names.
    (
"SELECT pubname
             , NULL
             , NULL
        FROM pg_catalog.pg_publication p
             JOIN pg_catalog.pg_publication_namespace pn ON p.oid = pn.pnpubid
             JOIN pg_catalog.pg_class pc ON pc.relnamespace = pn.pnnspid
        WHERE pc.oid = $1 and pg_catalog.pg_relation_is_publishable($1)
        UNION
        SELECT pubname
             , pg_get_expr(pr.prqual, c.oid)
             , (CASE WHEN pr.prattrs IS NOT NULL THEN
                 (SELECT string_agg(attname, ', ')
                   FROM pg_catalog.generate_series(0, pg_catalog.array_upper(pr.prattrs::pg_catalog.int2[], 1)) s,
                        pg_catalog.pg_attribute
                  WHERE attrelid = pr.prrelid AND attnum = prattrs[s])
                ELSE NULL END) FROM pg_catalog.pg_publication p
             JOIN pg_catalog.pg_publication_rel pr ON p.oid = pr.prpubid
             JOIN pg_catalog.pg_class c ON c.oid = pr.prrelid
        WHERE pr.prrelid = $1
        UNION
        SELECT pubname
             , NULL
             , NULL
        FROM pg_catalog.pg_publication p
        WHERE p.puballtables AND pg_catalog.pg_relation_is_publishable($1)
        ORDER BY 1;",
"SELECT
   NULL::TEXT AS pubname,
   NULL::TEXT AS _1,
   NULL::TEXT AS _2
 WHERE false"
    ),
];

/// Adapts PostgreSQL syntax for DataFusion. A small number of unsupported
/// client metadata statements have whole-statement fallbacks.
#[derive(Debug)]
pub struct PostgresCompatibilityParser {
    blacklist: Vec<(Vec<Token>, Vec<Token>)>,
    rewrite_rules: Vec<Arc<dyn SqlStatementRewriteRule>>,
}

impl Default for PostgresCompatibilityParser {
    fn default() -> Self {
        Self::new()
    }
}

impl PostgresCompatibilityParser {
    pub fn new() -> Self {
        Self::new_with_rewrite_rules(Self::default_rewrite_rules())
    }

    /// The rewrite rules [`Self::new`] applies, in application order.
    ///
    /// Exposed so callers can start from the standard set and add, remove
    /// or reorder rules before handing the result to
    /// [`Self::new_with_rewrite_rules`]. Every rule here is public in
    /// [`super::rules`], so an opt-in list can also be built from scratch.
    ///
    /// Note that some rules depend on their position in this list; keep the
    /// relative order of the ones you retain (see the inline comments).
    pub fn default_rewrite_rules() -> Vec<Arc<dyn SqlStatementRewriteRule>> {
        vec![
            // The blacklist substitution in `parse()` runs before any of
            // these rules, so by the time they see the statement any
            // blacklisted statement has already been replaced.
            Arc::new(AliasDuplicatedProjectionRewrite),
            Arc::new(PrependUnqualifiedPgTableName),
            Arc::new(StripCallableQualifier),
            Arc::new(SerialToInteger),
            Arc::new(SubqueryFunctionArgument),
            Arc::new(FixArrayLiteral),
            Arc::new(CurrentSchemaToFunctionCall),
            Arc::new(StripCollate),
            Arc::new(RewritePgCatalogOperator),
            Arc::new(PostgresExpressions),
            Arc::new(RecursiveLookup),
            // Resolve forward oid-alias casts (`'x'::regclass`, ...) to oid
            // values BEFORE RemoveSubqueryFromProjection runs, so the
            // emitted scalar subqueries it produces get its LIMIT 1 stamp.
            Arc::new(RewriteRegCastToSubquery::new()),
            Arc::new(RemoveSubqueryFromProjection),
            Arc::new(FixVersionColumnName),
        ]
    }

    /// Build a parser that applies exactly `rewrite_rules`, in the given
    /// order, instead of the standard set from [`Self::default_rewrite_rules`].
    ///
    /// Use this to opt in to a custom rule list -- for example to drop a
    /// rule that is too aggressive for your workload, or to insert your own
    /// [`SqlStatementRewriteRule`] at a specific position. The blacklist
    /// behaviour is the same as for [`Self::new`].
    ///
    /// # Example
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use datafusion_pg_catalog::sql::PostgresCompatibilityParser;
    /// use datafusion_pg_catalog::sql::rules::{FixVersionColumnName, SqlStatementRewriteRule};
    ///
    /// // Only the rules we ask for, nothing else.
    /// let rules: Vec<Arc<dyn SqlStatementRewriteRule>> = vec![Arc::new(FixVersionColumnName)];
    /// let parser = PostgresCompatibilityParser::new_with_rewrite_rules(rules);
    ///
    /// let sql = parser.parse("SELECT version()").unwrap()[0].to_string();
    /// assert_eq!(sql, "SELECT version() AS version");
    /// ```
    pub fn new_with_rewrite_rules(rewrite_rules: Vec<Arc<dyn SqlStatementRewriteRule>>) -> Self {
        let tokens = |sql: &str| {
            Parser::new(&PostgreSqlDialect {})
                .try_with_sql(sql)
                .expect("built-in catalog fallback must tokenize")
                .into_tokens()
                .into_iter()
                .map(|t| t.token)
                .filter(|t| !matches!(t, Token::Whitespace(_) | Token::SemiColon))
                .collect()
        };
        let blacklist = BLACKLIST_SQL_MAPPING
            .iter()
            .map(|(from, to)| (tokens(from), tokens(to)))
            .collect();
        Self {
            blacklist,
            rewrite_rules,
        }
    }

    /// return tokens with replacements applied
    fn maybe_replace_tokens(&self, input: &str) -> Result<Vec<Token>, ParserError> {
        let parser = Parser::new(&PostgreSqlDialect {});
        let tokens = parser.try_with_sql(input)?.into_tokens();

        // Drop whitespace tokens; keep semicolons as they separate statements.
        let filtered_tokens: Vec<Token> = tokens
            .into_iter()
            .map(|t| t.token)
            .filter(|t| !matches!(t, Token::Whitespace(_)))
            .collect();

        // Handle empty input
        if filtered_tokens.is_empty() {
            return Ok(Vec::new());
        }

        let mut result = Vec::with_capacity(filtered_tokens.len());
        for (i, statement) in filtered_tokens
            .split(|t| *t == Token::SemiColon)
            .enumerate()
        {
            if i > 0 {
                result.push(Token::SemiColon);
            }
            let matched = self.blacklist.iter().find(|(pattern, _)| {
                pattern.len() == statement.len()
                    && pattern.iter().zip(statement).all(|(p, t)| match p {
                        Token::Placeholder(_) => matches!(
                            t,
                            Token::Placeholder(_)
                                | Token::Number(..)
                                | Token::SingleQuotedString(_)
                        ),
                        _ => p == t,
                    })
            });
            result.extend_from_slice(matched.map_or(statement, |(_, replacement)| replacement));
        }
        Ok(result)
    }

    fn parse_tokens(&self, tokens: Vec<Token>) -> Result<Vec<Statement>, ParserError> {
        let parser = Parser::new(&PostgreSqlDialect {});
        // Convert tokens to TokenWithSpan with dummy spans
        let tokens_with_spans: Vec<TokenWithSpan> = tokens
            .into_iter()
            .map(|token| TokenWithSpan {
                token,
                span: datafusion::sql::sqlparser::tokenizer::Span::empty(),
            })
            .collect();
        parser
            .with_tokens_with_locations(tokens_with_spans)
            .parse_statements()
    }

    pub fn parse(&self, input: &str) -> Result<Vec<Statement>, ParserError> {
        let tokens = self.maybe_replace_tokens(input)?;
        let statements = self.parse_tokens(tokens)?;

        let statements: Vec<_> = statements.into_iter().map(|s| self.rewrite(s)).collect();
        Ok(statements)
    }

    pub fn rewrite(&self, mut s: Statement) -> Statement {
        for rule in &self.rewrite_rules {
            s = rule.rewrite(s);
        }

        s
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_full_match() {
        let parser = PostgresCompatibilityParser::new();
        for (query, replacement) in BLACKLIST_SQL_MAPPING {
            let expected = parser.parse(replacement).unwrap();
            for oid in ["'16384'", "16417", "$2"] {
                let sql = query.replace("$1", oid).replace('\n', " ");
                assert_eq!(parser.parse(&sql).unwrap(), expected, "{sql}");
            }
        }
    }

    #[test]
    fn test_empty_query() {
        let parser = PostgresCompatibilityParser::new();
        let result = parser.parse(" ").expect("failed to parse sql");
        assert!(result.is_empty());

        let result = parser.parse("").expect("failed to parse sql");
        assert!(result.is_empty());

        let result = parser.parse(";").expect("failed to parse sql");
        assert!(result.is_empty());
    }

    #[test]
    fn fallbacks_only_match_complete_statements() {
        let parser = PostgresCompatibilityParser::new();
        let (query, replacement) = BLACKLIST_SQL_MAPPING[0];
        let batch = parser
            .parse(&format!("SELECT 1; {query}; SELECT 2"))
            .unwrap();
        assert_eq!(batch.len(), 3);
        assert_eq!(batch[1], parser.parse(replacement).unwrap()[0]);
        for sql in [
            format!("SELECT * FROM ({query}) AS f"),
            format!("{query} LIMIT 1"),
            query.replacen("FROM", "; FROM", 1),
        ] {
            let tokens = parser.maybe_replace_tokens(&sql).unwrap();
            assert_eq!(
                tokens,
                Parser::new(&PostgreSqlDialect {})
                    .try_with_sql(&sql)
                    .unwrap()
                    .into_tokens()
                    .into_iter()
                    .map(|t| t.token)
                    .filter(|t| !matches!(t, Token::Whitespace(_)))
                    .collect::<Vec<_>>()
            );
        }
    }

    #[test]
    fn test_abort_parsed_as_rollback() {
        // ABORT is a Postgres synonym for ROLLBACK; sqlparser parses it
        // natively as `Statement::Rollback`.
        let parser = PostgresCompatibilityParser::new();
        let stmts = parser.parse("ABORT").expect("failed to parse");
        assert_eq!(stmts.len(), 1);
        assert_eq!(stmts[0].to_string(), "ROLLBACK");

        // `ABORT AND CHAIN` -> `ROLLBACK AND CHAIN`.
        let stmts = parser.parse("ABORT AND CHAIN").expect("failed to parse");
        assert_eq!(stmts[0].to_string(), "ROLLBACK AND CHAIN");

        // Columns named `abort` (quoted or unquoted) must stay untouched.
        let stmts = parser
            .parse("SELECT \"abort\", abort FROM t")
            .expect("failed to parse");
        assert_eq!(stmts[0].to_string(), "SELECT \"abort\", abort FROM t");
    }

    #[test]
    fn test_new_with_rewrite_rules_opt_in() {
        // Two inputs that each exercise a distinct default rule:
        //  * RemoveSubqueryFromProjection stamps `LIMIT 1` on a scalar subquery
        //  * FixVersionColumnName aliases `version()` to `version`
        let subquery = "SELECT (SELECT 1) AS x";
        let version = "SELECT version()";

        // An empty rule list applies nothing: statements come back verbatim.
        let parser = PostgresCompatibilityParser::new_with_rewrite_rules(vec![]);
        assert_eq!(parser.parse(subquery).unwrap()[0].to_string(), subquery);
        assert_eq!(parser.parse(version).unwrap()[0].to_string(), version);

        // Only the rules we name run -- FixVersionColumnName applies, but
        // without RemoveSubqueryFromProjection the subquery is left alone.
        let rules: Vec<Arc<dyn SqlStatementRewriteRule>> = vec![Arc::new(FixVersionColumnName)];
        let parser = PostgresCompatibilityParser::new_with_rewrite_rules(rules);
        assert_eq!(parser.parse(subquery).unwrap()[0].to_string(), subquery);
        assert_eq!(
            parser.parse(version).unwrap()[0].to_string(),
            "SELECT version() AS version"
        );

        // Handing the exposed default list back in reproduces `new()` exactly.
        let parser = PostgresCompatibilityParser::new_with_rewrite_rules(
            PostgresCompatibilityParser::default_rewrite_rules(),
        );
        let default = PostgresCompatibilityParser::new();
        assert_eq!(
            parser.parse(subquery).unwrap()[0].to_string(),
            default.parse(subquery).unwrap()[0].to_string()
        );
        assert_eq!(
            parser.parse(version).unwrap()[0].to_string(),
            default.parse(version).unwrap()[0].to_string()
        );
        assert_eq!(
            parser.parse(subquery).unwrap()[0].to_string(),
            "SELECT (SELECT 1 LIMIT 1) AS x"
        );
    }
}
