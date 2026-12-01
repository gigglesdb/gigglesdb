//! Closed, opt-in catalog grammar. Catalog reads never enter user policy resolution.
use crate::{
    error::{NyCode, Refusal},
    ir::{Label, OutputColumn, ResolvedStatement, Span, StatementKind},
    value::ColumnType,
};
use sqlparser::{
    ast as a,
    ast::{Visit, Visitor},
    dialect::{BigQueryDialect, Dialect, PostgreSqlDialect},
    parser::Parser,
};
use std::ops::ControlFlow;
type Result<T> = std::result::Result<T, Refusal>;
fn refuse() -> Refusal {
    Refusal::new(NyCode::NotAnalysable, "unsupported schema discovery query")
}
fn hidden() -> Refusal {
    Refusal::new(NyCode::MaskedExpression, "metadata column is not exposed")
}

// Structural metadata only. No expressions, ACLs, roles, statistics or value-bearing fields.
const PG: &[(&str, &str)] = &[
    ("information_schema.schemata", "catalog_name schema_name"),
    (
        "information_schema.tables",
        "table_catalog table_schema table_name table_type",
    ),
    (
        "information_schema.columns",
        "table_catalog table_schema table_name column_name ordinal_position is_nullable data_type character_maximum_length character_octet_length numeric_precision numeric_precision_radix numeric_scale datetime_precision udt_catalog udt_schema udt_name is_identity identity_generation is_generated",
    ),
    (
        "information_schema.table_constraints",
        "constraint_catalog constraint_schema constraint_name table_catalog table_schema table_name constraint_type is_deferrable initially_deferred enforced",
    ),
    (
        "information_schema.key_column_usage",
        "constraint_catalog constraint_schema constraint_name table_catalog table_schema table_name column_name ordinal_position position_in_unique_constraint",
    ),
    (
        "information_schema.referential_constraints",
        "constraint_catalog constraint_schema constraint_name unique_constraint_catalog unique_constraint_schema unique_constraint_name match_option update_rule delete_rule",
    ),
    (
        "information_schema.constraint_column_usage",
        "table_catalog table_schema table_name column_name constraint_catalog constraint_schema constraint_name",
    ),
    (
        "information_schema.constraint_table_usage",
        "table_catalog table_schema table_name constraint_catalog constraint_schema constraint_name",
    ),
    ("pg_catalog.pg_namespace", "oid nspname"),
    (
        "pg_catalog.pg_class",
        "oid relname relnamespace relkind reltype relnatts relhasindex relispartition",
    ),
    (
        "pg_catalog.pg_attribute",
        "attrelid attname atttypid attnum attndims atttypmod attnotnull atthasdef attidentity attgenerated attisdropped attislocal attinhcount",
    ),
    (
        "pg_catalog.pg_type",
        "oid typname typnamespace typlen typbyval typtype typcategory typispreferred typisdefined typrelid typelem typarray typbasetype typtypmod typndims typnotnull",
    ),
    (
        "pg_catalog.pg_constraint",
        "oid conname connamespace contype condeferrable condeferred convalidated conrelid contypid conindid confrelid confupdtype confdeltype confmatchtype conislocal coninhcount connoinherit",
    ),
    (
        "pg_catalog.pg_index",
        "indexrelid indrelid indnatts indnkeyatts indisunique indisprimary indisexclusion indimmediate indisclustered indisvalid indcheckxmin indisready indislive indisreplident",
    ),
];
fn parts(name: &a::ObjectName) -> Vec<String> {
    let names: Vec<_> = name.0.iter().map(|i| i.value.clone()).collect();
    if names.len() == 1
        && let Some((s, t)) = names[0].split_once('.')
    {
        return vec![s.into(), t.into()];
    }
    names
}
fn system(name: &a::ObjectName) -> bool {
    let n = parts(name);
    n.first().is_some_and(|s| {
        matches!(
            s.to_ascii_lowercase().as_str(),
            "information_schema" | "pg_catalog" | "spanner_sys"
        )
    }) || (n.len() == 1 && n[0].to_ascii_lowercase().starts_with("pg_"))
}
struct Find(bool);
impl Visitor for Find {
    type Break = ();
    fn pre_visit_relation(&mut self, n: &a::ObjectName) -> ControlFlow<()> {
        self.0 |= system(n);
        ControlFlow::Continue(())
    }
}
fn parse(sql: &str, dialect: &dyn Dialect) -> Option<Vec<a::Statement>> {
    Parser::parse_sql(dialect, sql).ok()
}
fn columns(name: &a::ObjectName, gsql: bool, spanner: bool) -> Result<Vec<(String, ColumnType)>> {
    let n = if gsql {
        parts(name)
    } else {
        name.0
            .iter()
            .map(|i| {
                if i.quote_style.is_none() {
                    i.value.to_ascii_lowercase()
                } else {
                    i.value.clone()
                }
            })
            .collect()
    };
    if n.len() != 2 {
        return Err(refuse());
    }
    if gsql {
        if !n[0].eq_ignore_ascii_case("information_schema") {
            return Err(refuse());
        }
        let (_, cols) = super::googlesql::catalog::VIEWS
            .iter()
            .find(|(t, _)| t.eq_ignore_ascii_case(&n[1]))
            .ok_or_else(refuse)?;
        return Ok(cols
            .split_ascii_whitespace()
            .map(|c| {
                (
                    c.into(),
                    match c {
                        "ORDINAL_POSITION" | "POSITION_IN_UNIQUE_CONSTRAINT" => ColumnType::Int8,
                        "IS_UNIQUE" | "IS_NULL_FILTERED" | "SPANNER_IS_MANAGED" => ColumnType::Bool,
                        _ => ColumnType::Text,
                    },
                )
            })
            .collect());
    }
    // PostgreSQL catalog names must use their exact spelling; quoted case does not alias them.
    if spanner && n[0] != "information_schema" {
        return Err(refuse());
    }
    let full = n.join(".");
    let (_, cols) = PG.iter().find(|(t, _)| *t == full).ok_or_else(refuse)?;
    Ok(cols
        .split_ascii_whitespace()
        .map(|c| {
            (
                c.into(),
                match c {
                    "ordinal_position"
                    | "position_in_unique_constraint"
                    | "character_maximum_length"
                    | "character_octet_length"
                    | "numeric_precision"
                    | "numeric_precision_radix"
                    | "numeric_scale"
                    | "datetime_precision"
                    | "atttypmod"
                    | "attinhcount"
                    | "typtypmod"
                    | "typndims"
                    | "coninhcount" => ColumnType::Int4,
                    "relnatts" | "attnum" | "attndims" | "typlen" | "indnatts" | "indnkeyatts" => {
                        ColumnType::Int2
                    }
                    "relhasindex" | "relispartition" | "attnotnull" | "atthasdef"
                    | "attisdropped" | "attislocal" | "typbyval" | "typispreferred"
                    | "typisdefined" | "typnotnull" | "condeferrable" | "condeferred"
                    | "convalidated" | "conislocal" | "connoinherit" | "indisunique"
                    | "indisprimary" | "indisexclusion" | "indimmediate" | "indisclustered"
                    | "indisvalid" | "indcheckxmin" | "indisready" | "indislive"
                    | "indisreplident" => ColumnType::Bool,
                    "oid" | "relnamespace" | "reltype" | "attrelid" | "atttypid"
                    | "typnamespace" | "typrelid" | "typelem" | "typarray" | "typbasetype"
                    | "connamespace" | "conrelid" | "contypid" | "conindid" | "confrelid"
                    | "indexrelid" | "indrelid" => ColumnType::Other("oid".into()),
                    _ => ColumnType::Text,
                },
            )
        })
        .collect())
}
struct Scope {
    cols: Vec<(String, ColumnType)>,
    qualifiers: Vec<String>,
    gsql: bool,
}
impl Scope {
    fn same(&self, a: &str, b: &str) -> bool {
        if self.gsql {
            a.eq_ignore_ascii_case(b)
        } else {
            a == b
        }
    }
    fn column(&self, e: &a::Expr) -> Result<(String, ColumnType)> {
        let ids = match e {
            a::Expr::Identifier(i) => vec![i],
            a::Expr::CompoundIdentifier(i) if i.len() == 2 => {
                if !self.qualifiers.iter().any(|q| self.same(q, &i[0].value)) {
                    return Err(hidden());
                }
                i.iter().collect()
            }
            _ => return Err(hidden()),
        };
        self.cols
            .iter()
            .find(|(n, _)| self.same(n, &ids.last().unwrap().value))
            .cloned()
            .ok_or_else(hidden)
    }
    fn predicate(&self, e: &a::Expr) -> Result<()> {
        match e {
            a::Expr::Identifier(_) | a::Expr::CompoundIdentifier(_) => {
                self.column(e)?;
            }
            a::Expr::Value(
                a::Value::SingleQuotedString(_)
                | a::Value::Number(_, _)
                | a::Value::Boolean(_)
                | a::Value::Null
                | a::Value::Placeholder(_),
            ) => (),
            a::Expr::Nested(e) | a::Expr::IsNull(e) | a::Expr::IsNotNull(e) => self.predicate(e)?,
            a::Expr::BinaryOp {
                left,
                op:
                    a::BinaryOperator::Eq
                    | a::BinaryOperator::NotEq
                    | a::BinaryOperator::Lt
                    | a::BinaryOperator::LtEq
                    | a::BinaryOperator::Gt
                    | a::BinaryOperator::GtEq
                    | a::BinaryOperator::And
                    | a::BinaryOperator::Or,
                right,
            } => {
                self.predicate(left)?;
                self.predicate(right)?;
            }
            _ => return Err(refuse()),
        }
        Ok(())
    }
}
fn validate(
    sql: &str,
    dialect: &dyn Dialect,
    enabled: bool,
    gsql: bool,
    spanner: bool,
) -> Result<Option<Vec<OutputColumn>>> {
    let Some(statements) = parse(sql, dialect) else {
        return Ok(None);
    };
    let mut find = Find(false);
    let _ = statements.visit(&mut find);
    if !find.0 {
        return Ok(None);
    }
    if !enabled || statements.len() != 1 {
        return Err(refuse());
    }
    let a::Statement::Query(q) = &statements[0] else {
        return Err(refuse());
    };
    let a::SetExpr::Select(s) = q.body.as_ref() else {
        return Err(refuse());
    };
    if s.from.len() != 1 || !s.from[0].joins.is_empty() {
        return Err(refuse());
    }
    let a::TableFactor::Table { name, alias, .. } = &s.from[0].relation else {
        return Err(refuse());
    };
    if alias.as_ref().is_some_and(|a| !a.columns.is_empty()) {
        return Err(refuse());
    }
    let cols = columns(name, gsql, spanner)?;
    let qualifiers = alias
        .as_ref()
        .map(|a| vec![a.name.value.clone()])
        .unwrap_or_else(|| vec![parts(name)[1].clone()]);
    let scope = Scope {
        cols,
        qualifiers,
        gsql,
    };
    let mut outputs = vec![];
    for p in &s.projection {
        let (e, alias) = match p {
            a::SelectItem::UnnamedExpr(e) => (e, None),
            a::SelectItem::ExprWithAlias { expr, alias } => (expr, Some(alias.value.clone())),
            _ => return Err(hidden()),
        };
        let (name, ty) = scope.column(e)?;
        outputs.push(OutputColumn {
            name: alias.unwrap_or(name),
            label: Label::Plain,
            source: None,
            ty: Some(ty),
        });
    }
    if let Some(e) = &s.selection {
        // PostgreSQL permits user-defined operator resolution. Avoid invoking it in discovery.
        if !gsql {
            return Err(refuse());
        }
        scope.predicate(e)?;
    }
    if let Some(o) = &q.order_by {
        for e in &o.exprs {
            scope.column(&e.expr)?;
            if e.with_fill.is_some() {
                return Err(refuse());
            }
        }
        if o.interpolate.is_some() {
            return Err(refuse());
        }
    }
    for e in q.limit.iter().chain(q.offset.iter().map(|o| &o.value)) {
        if !matches!(e, a::Expr::Value(a::Value::Number(n, _)) if n.bytes().all(|b| b.is_ascii_digit()))
        {
            return Err(refuse());
        }
    }
    // Compare the remaining AST with a minimal SELECT: future parser fields fail closed.
    let base = parse("SELECT x FROM s.t", dialect).ok_or_else(refuse)?;
    let a::Statement::Query(base) = &base[0] else {
        return Err(refuse());
    };
    let a::SetExpr::Select(bs) = base.body.as_ref() else {
        return Err(refuse());
    };
    let mut table = s.from[0].relation.clone();
    if let a::TableFactor::Table { name, alias, .. } = &mut table {
        *name = match &bs.from[0].relation {
            a::TableFactor::Table { name, .. } => name.clone(),
            _ => unreachable!(),
        };
        *alias = None;
    }
    if table != bs.from[0].relation {
        return Err(refuse());
    }
    let mut normalized = q.clone();
    normalized.order_by = None;
    normalized.limit = None;
    normalized.offset = None;
    let a::SetExpr::Select(ns) = normalized.body.as_mut() else {
        unreachable!()
    };
    ns.projection = bs.projection.clone();
    ns.from = bs.from.clone();
    ns.selection = None;
    if normalized != *base {
        return Err(refuse());
    }
    Ok(Some(outputs))
}
pub(super) fn pg(sql: &str, enabled: bool, spanner: bool) -> Result<Option<ResolvedStatement>> {
    Ok(
        validate(sql, &PostgreSqlDialect {}, enabled, false, spanner)?.map(|outputs| {
            ResolvedStatement {
                canonical_sql: None,
                kind: StatementKind::Select,
                outputs,
                uses: vec![],
                writes: vec![],
                deletes_from: None,
                omits: vec![],
                param_count: 0,
                plain_params: vec![],
                source_span: Span {
                    start: 0,
                    end: sql.len(),
                },
            }
        }),
    )
}
pub(super) fn gsql(sql: &str, enabled: bool) -> Result<bool> {
    Ok(validate(sql, &BigQueryDialect {}, enabled, true, false)?.is_some())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn postgres_opt_in_and_names_types() {
        for sql in [
            "SELECT table_name FROM information_schema.tables",
            "SELECT c.column_name, c.data_type AS kind FROM information_schema.columns c ORDER BY c.ordinal_position LIMIT 10",
            "SELECT relname, relkind FROM pg_catalog.pg_class",
        ] {
            assert!(pg(sql, false, false).is_err(), "{sql}");
            let stmt = pg(sql, true, false).unwrap().unwrap();
            assert!(!stmt.outputs.is_empty());
            assert!(
                stmt.outputs
                    .iter()
                    .all(|o| o.label == Label::Plain && o.source.is_none())
            );
        }
        assert!(pg("SELECT relname FROM pg_catalog.pg_class", true, true).is_err());
        assert!(
            pg(
                "SELECT table_name FROM information_schema.tables",
                true,
                true
            )
            .unwrap()
            .is_some()
        );
        assert!(
            pg("SELECT id FROM customers", false, false)
                .unwrap()
                .is_none()
        );
    }
    #[test]
    fn sensitive_and_complex_catalogs_fail_closed_in_both_modes() {
        for sql in [
            "SELECT column_default FROM information_schema.columns",
            "SELECT table_name FROM information_schema.tables WHERE table_name='x'",
            "SELECT table_name FROM information_schema.tables WHERE column_default='secret'",
            "SELECT * FROM information_schema.tables",
            "SELECT pg_get_viewdef(oid) FROM pg_catalog.pg_class",
            "SELECT relacl FROM pg_catalog.pg_class",
            "SELECT reltuples FROM pg_catalog.pg_class",
            "SELECT query FROM pg_catalog.pg_stat_activity",
            "SELECT relname::text FROM pg_catalog.pg_class",
            "SELECT relname FROM pg_class",
            "SELECT relname FROM \"pg_catalog.pg_class\"",
            "SELECT c.relname FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON c.relnamespace=n.oid",
            "SELECT c.relname FROM pg_catalog.pg_class c JOIN customers x ON true",
            "WITH c AS (SELECT relname FROM pg_catalog.pg_class) SELECT relname FROM c",
            "SELECT (SELECT relname FROM pg_catalog.pg_class)",
            "SELECT relname FROM pg_catalog.pg_class UNION SELECT name FROM customers",
            "DELETE FROM pg_catalog.pg_class",
            "SELECT relname FROM pg_catalog.pg_class; SELECT name FROM customers",
            "SELECT relname FROM pg_catalog.pg_class FOR UPDATE",
            "SELECT relname INTO backup FROM pg_catalog.pg_class",
        ] {
            for enabled in [false, true] {
                assert!(pg(sql, enabled, false).is_err(), "{sql} enabled={enabled}");
            }
        }
    }
    #[test]
    fn googlesql_defaults_and_forbidden_metadata() {
        let sql = "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA=@schema ORDER BY TABLE_NAME LIMIT 2";
        assert!(gsql(sql, false).is_err());
        assert!(gsql(sql, true).is_ok());
        for sql in [
            "SELECT PACKAGE_NAME FROM INFORMATION_SCHEMA.SPANNER_STATISTICS",
            "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE COLUMN_DEFAULT='secret'",
            "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE EXISTS(SELECT id FROM records)",
            "WITH c AS (SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES) SELECT TABLE_NAME FROM c",
            "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES",
            "SELECT * FROM (SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES) t",
            "SELECT SESSION_ID FROM SPANNER_SYS.ACTIVE_QUERIES",
        ] {
            assert!(gsql(sql, true).is_err(), "{sql}");
        }
    }
}
