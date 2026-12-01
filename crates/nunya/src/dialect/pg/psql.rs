//! Closed stock-psql shapes answered exclusively from structural snapshot fields.
use super::*;
use sqlparser::{
    dialect::PostgreSqlDialect,
    tokenizer::{Token, Tokenizer},
};
#[path = "psql_templates.rs"]
mod templates;

/// Local text-only result. Text and binary PostgreSQL text representations coincide.
#[derive(Clone)]
pub(crate) struct ResultSet {
    pub(crate) names: Vec<String>,
    pub(crate) rows: Vec<Vec<Option<String>>>,
}
impl ResultSet {
    fn new(names: &[&str]) -> Self {
        Self {
            names: names.iter().map(|s| (*s).into()).collect(),
            rows: vec![],
        }
    }
    fn row(&mut self, cells: &[&str]) {
        assert_eq!(cells.len(), self.names.len());
        self.rows
            .push(cells.iter().map(|s| Some((*s).into())).collect());
    }
    pub(crate) fn statement(&self, sql: &str) -> ResolvedStatement {
        let mut s = empty(Span {
            start: 0,
            end: sql.len(),
        });
        s.outputs = self.names.iter().map(|n| metadata_output(n)).collect();
        s
    }
}
fn tokens(sql: &str) -> Option<Vec<Token>> {
    let mut tokens: Vec<_> = Tokenizer::new(&PostgreSqlDialect {}, sql)
        .tokenize()
        .ok()?
        .into_iter()
        .filter(|t| !matches!(t, Token::Whitespace(_)))
        .collect();
    if tokens.last() == Some(&Token::SemiColon) {
        tokens.pop();
    }
    Some(tokens)
}
// Only a complete fixed template matches. Slots never become executable SQL.
fn matches(sql: &[Token], template: &str, lookup: bool) -> Option<Vec<String>> {
    let template = tokens(template)?;
    if template.len() != sql.len() {
        return None;
    }
    let mut slots = vec![];
    for (got, want) in sql.iter().zip(&template) {
        match (got, want) {
            (Token::SingleQuotedString(value), Token::SingleQuotedString(base))
                if (!lookup && base == "16394") || (lookup && base.starts_with("^(")) =>
            {
                if lookup {
                    let name = value.strip_prefix("^(")?.strip_suffix(")$")?;
                    // Literal simple identifiers only, never arbitrary regular expressions.
                    if name.is_empty()
                        || !name.bytes().enumerate().all(|(i, b)| {
                            b.is_ascii_alphabetic()
                                || b == b'_'
                                || (i > 0 && (b.is_ascii_digit() || b == b'$'))
                        })
                    {
                        return None;
                    }
                    slots.push(name.into());
                } else {
                    if value.is_empty()
                        || !value.bytes().all(|b| b.is_ascii_digit())
                        || value.parse::<u32>().is_err()
                    {
                        return None;
                    }
                    if slots.first().is_some_and(|first| first != value) {
                        return None;
                    }
                    slots.push(value.clone());
                }
            }
            _ if got == want => {}
            _ => return None,
        }
    }
    Some(slots)
}
fn relations(snapshot: &Snapshot) -> Vec<&crate::schema::Relation> {
    let mut rs: Vec<_> = snapshot
        .relations
        .iter()
        .filter(|r| {
            matches!(
                r.kind,
                RelationKind::Table
                    | RelationKind::View
                    | RelationKind::MaterializedView
                    | RelationKind::Foreign
            )
        })
        .collect();
    rs.sort_by_key(|r| (&r.schema, &r.name));
    rs
}
fn relation_oid(snapshot: &Snapshot, relation: &crate::schema::Relation) -> Option<u32> {
    snapshot.column_ids.iter().find_map(|(column, id)| {
        if column.schema != relation.schema || column.table != relation.name {
            return None;
        }
        if let crate::schema::ColumnId::Pg { relation_oid, .. } = id {
            Some(*relation_oid)
        } else {
            None
        }
    })
}
// Only known PostgreSQL identities participate; no fabricated handles or OID interpolation.
fn relation(snapshot: &Snapshot, oid: &str) -> Option<crate::schema::Relation> {
    let oid = oid.parse::<u32>().ok()?;
    let mut rs = relations(snapshot)
        .into_iter()
        .filter(|r| relation_oid(snapshot, r) == Some(oid));
    let relation = rs.next()?.clone();
    if rs.next().is_some() {
        return None;
    }
    Some(relation)
}
fn ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}
fn columns(names: &[String]) -> String {
    names
        .iter()
        .map(|n| ident(n))
        .collect::<Vec<_>>()
        .join(", ")
}
fn type_name(ty: &ColumnType) -> String {
    use ColumnType::*;
    match ty {
        Text => "text".into(),
        Varchar(n) => n.map_or("character varying".into(), |n| {
            format!("character varying({n})")
        }),
        Bpchar(n) => n.map_or("character".into(), |n| format!("character({n})")),
        Int2 => "smallint".into(),
        Int4 => "integer".into(),
        Int8 => "bigint".into(),
        Uuid => "uuid".into(),
        Date => "date".into(),
        Timestamp => "timestamp without time zone".into(),
        Timestamptz => "timestamp with time zone".into(),
        Bool => "boolean".into(),
        Numeric => "numeric".into(),
        Bytea => "bytea".into(),
        Json => "json".into(),
        Jsonb => "jsonb".into(),
        Array(inner) => format!("{}[]", type_name(inner)),
        Enum(name) | Other(name) => name.clone(),
    }
}
fn fk(c: &crate::schema::ConstraintCoverage) -> Option<String> {
    let parent = c.other.first()?;
    if c.inexact
        || !c.paired
        || c.columns.len() != c.other.len()
        || c.other
            .iter()
            .any(|r| r.schema != parent.schema || r.table != parent.table)
    {
        return None;
    }
    Some(format!(
        "FOREIGN KEY ({}) REFERENCES {}.{} ({})",
        columns(&c.columns),
        ident(&parent.schema),
        ident(&parent.table),
        columns(&c.other.iter().map(|r| r.column.clone()).collect::<Vec<_>>())
    ))
}
fn lookup(snapshot: &Snapshot, name: &str, schema: Option<&str>) -> ResultSet {
    let mut out = ResultSet::new(&["oid", "nspname", "relname"]);
    if let Some(r) = snapshot.resolve_relation(schema, name)
        && r.kind == RelationKind::Table
        && let Some(oid) = relation_oid(snapshot, r)
    {
        out.row(&[&oid.to_string(), &r.schema, &r.name]);
    }
    out
}
/// Recognize only the captured psql 16.15 queries. Caller enforces the discovery switch.
pub(crate) fn query(sql: &str, snapshot: &Snapshot) -> Option<ResultSet> {
    let sql = tokens(sql)?;
    if let Some(slots) = matches(&sql, templates::UNQUALIFIED, true) {
        return Some(lookup(snapshot, &slots[0], None));
    }
    if matches(&sql, templates::LIST, false).is_some() {
        let mut out = ResultSet::new(&["Schema", "Name", "Type", "Owner"]);
        for r in relations(snapshot) {
            if matches!(r.schema.as_str(), "pg_catalog" | "information_schema")
                || r.schema.starts_with("pg_toast")
                || snapshot
                    .resolve_relation(None, &r.name)
                    .is_none_or(|visible| visible.schema != r.schema)
            {
                continue;
            }
            let kind = match r.kind {
                RelationKind::Table => "table",
                RelationKind::View => "view",
                RelationKind::MaterializedView => "materialized view",
                RelationKind::Foreign => "foreign table",
                RelationKind::Other => continue,
            };
            out.row(&[&r.schema, &r.name, kind, "[omitted]"]);
        }
        return Some(out);
    }
    for (kind, template) in templates::DESCRIBE.iter().enumerate() {
        let Some(slots) = matches(&sql, template, kind == 0) else {
            continue;
        };
        if kind == 0 {
            return Some(lookup(snapshot, &slots[0], Some(&slots[1])));
        }
        let r = relation(snapshot, slots.first()?)?;
        if r.kind != RelationKind::Table {
            return None;
        }
        let constraints: Vec<_> = snapshot
            .constraints
            .iter()
            .filter(|c| c.schema == r.schema && c.table == r.name)
            .collect();
        use crate::schema::ConstraintKind as K;
        let out = match kind {
            1 => {
                let mut out = ResultSet::new(&[
                    "relchecks",
                    "relkind",
                    "relhasindex",
                    "relhasrules",
                    "relhastriggers",
                    "relrowsecurity",
                    "relforcerowsecurity",
                    "relhasoids",
                    "relispartition",
                    "relpartbound",
                    "reltablespace",
                    "reloftype",
                    "relpersistence",
                    "relreplident",
                    "amname",
                ]);
                out.row(&[
                    "0",
                    "r",
                    if constraints
                        .iter()
                        .any(|c| matches!(c.kind, K::PrimaryKey | K::Unique))
                    {
                        "t"
                    } else {
                        "f"
                    },
                    "f",
                    "f",
                    "f",
                    "f",
                    "f",
                    "f",
                    "",
                    "0",
                    "",
                    "p",
                    "d",
                    "",
                ]);
                out
            }
            2 => {
                let mut out = ResultSet::new(&[
                    "attname",
                    "format_type",
                    "default",
                    "attnotnull",
                    "attcollation",
                    "attidentity",
                    "attgenerated",
                ]);
                for c in &r.columns {
                    out.rows.push(vec![
                        Some(c.name.clone()),
                        Some(type_name(&c.ty)),
                        None,
                        Some(if c.nullable { "f" } else { "t" }.into()),
                        None,
                        Some("".into()),
                        Some("".into()),
                    ]);
                }
                out
            }
            3 => {
                let mut out = ResultSet::new(&[
                    "relname",
                    "indisprimary",
                    "indisunique",
                    "indisclustered",
                    "indisvalid",
                    "pg_get_indexdef",
                    "pg_get_constraintdef",
                    "contype",
                    "condeferrable",
                    "condeferred",
                    "indisreplident",
                    "reltablespace",
                ]);
                let mut keys: Vec<_> = constraints
                    .iter()
                    .filter(|c| matches!(c.kind, K::PrimaryKey | K::Unique))
                    .collect();
                keys.sort_by_key(|c| (c.kind != K::PrimaryKey, &c.name));
                for c in keys {
                    let structure = if c.inexact {
                        "[definition omitted]".into()
                    } else {
                        format!("columns ({}) [definition omitted]", columns(&c.columns))
                    };
                    out.row(&[
                        &c.name,
                        if c.kind == K::PrimaryKey { "t" } else { "f" },
                        "t",
                        "f",
                        "t",
                        &structure,
                        "",
                        if c.kind == K::PrimaryKey { "p" } else { "u" },
                        "f",
                        "f",
                        "f",
                        "0",
                    ]);
                }
                out
            }
            4 => {
                let mut out = ResultSet::new(&["sametable", "conname", "condef", "ontable"]);
                for c in constraints.iter().filter(|c| c.kind == K::FkReferencing) {
                    if let Some(def) = fk(c) {
                        out.row(&[
                            "t",
                            &c.name,
                            &def,
                            &format!("{}.{}", ident(&r.schema), ident(&r.name)),
                        ]);
                    }
                }
                out
            }
            5 => {
                let mut out = ResultSet::new(&["conname", "ontable", "condef"]);
                for c in snapshot.constraints.iter().filter(|c| {
                    c.kind == K::FkReferencing
                        && c.other
                            .iter()
                            .any(|o| o.schema == r.schema && o.table == r.name)
                }) {
                    if let Some(def) = fk(c) {
                        out.row(&[
                            &c.name,
                            &format!("{}.{}", ident(&c.schema), ident(&c.table)),
                            &def,
                        ]);
                    }
                }
                out
            }
            // The fixed client requests these forbidden surfaces; empty local results redact them.
            6 => ResultSet::new(&["polname", "polpermissive", "roles", "using", "check", "cmd"]),
            7 => ResultSet::new(&[
                "oid",
                "stxrelid",
                "nsp",
                "stxname",
                "columns",
                "ndist_enabled",
                "deps_enabled",
                "mcv_enabled",
                "stxstattarget",
            ]),
            8 => ResultSet::new(&["pubname", "filter", "columns"]),
            9 => ResultSet::new(&[
                "tgname",
                "definition",
                "tgenabled",
                "tgisinternal",
                "parent",
            ]),
            10 => ResultSet::new(&["oid"]),
            11 => ResultSet::new(&["oid", "relkind", "inhdetachpending", "bound"]),
            _ => unreachable!(),
        };
        return Some(out);
    }
    None
}

#[cfg(test)]
pub(crate) fn test_query(kind: usize) -> &'static str {
    if kind == usize::MAX {
        templates::LIST
    } else if kind == usize::MAX - 1 {
        templates::UNQUALIFIED
    } else {
        templates::DESCRIBE[kind]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::{Column, ColumnId, ConstraintCoverage, ConstraintKind as K, Relation};
    fn snapshot() -> Snapshot {
        let relation = Relation {
            schema: "public".into(),
            name: "discovery_child".into(),
            kind: RelationKind::Table,
            columns: vec![Column {
                name: "id".into(),
                ty: ColumnType::Int8,
                nullable: false,
                default: Some("DEFAULT_SENTINEL".into()),
                generated: Some("GENERATED_SENTINEL".into()),
            }],
            view_definition: Some("VIEW_SENTINEL".into()),
            primary_key: vec!["id".into()],
        };
        Snapshot::new(vec![relation], vec![], vec!["public".into()], 0)
            .with_column_ids(BTreeMap::from([(
                ColumnRef {
                    schema: "public".into(),
                    table: "discovery_child".into(),
                    column: "id".into(),
                },
                ColumnId::Pg {
                    relation_oid: 16394,
                    attnum: 1,
                },
            )]))
            .with_constraints(vec![
                ConstraintCoverage {
                    schema: "public".into(),
                    table: "discovery_child".into(),
                    kind: K::PrimaryKey,
                    name: "child_pkey".into(),
                    columns: vec!["id".into()],
                    other: vec![],
                    inexact: false,
                    nulls_equal: false,
                    paired: false,
                },
                ConstraintCoverage {
                    schema: "public".into(),
                    table: "discovery_child".into(),
                    kind: K::FkReferencing,
                    name: "child_fkey".into(),
                    columns: vec!["id".into()],
                    other: vec![ColumnRef {
                        schema: "public".into(),
                        table: "parent".into(),
                        column: "id".into(),
                    }],
                    inexact: false,
                    nulls_equal: false,
                    paired: true,
                },
            ])
    }
    #[test]
    fn psql_all_captured_shapes_use_only_structural_fields() {
        let snapshot = snapshot();
        for sql in templates::DESCRIBE
            .iter()
            .copied()
            .chain([templates::LIST, templates::UNQUALIFIED])
        {
            let out = query(sql, &snapshot).unwrap();
            for row in &out.rows {
                assert_eq!(row.len(), out.names.len());
                for cell in row.iter().flatten() {
                    assert!(!cell.contains("SENTINEL"));
                }
            }
        }
        assert_eq!(
            query(templates::DESCRIBE[0], &snapshot).unwrap().rows[0],
            vec![
                Some("16394".into()),
                Some("public".into()),
                Some("discovery_child".into())
            ]
        );
        let columns = query(templates::DESCRIBE[2], &snapshot).unwrap();
        assert_eq!(columns.rows[0][1].as_deref(), Some("bigint"));
        assert_eq!(columns.rows[0][2], None);
        assert_eq!(columns.rows[0][3].as_deref(), Some("t"));
        assert_eq!(
            query(templates::DESCRIBE[3], &snapshot).unwrap().rows[0][0].as_deref(),
            Some("child_pkey")
        );
        assert_eq!(
            query(templates::DESCRIBE[4], &snapshot).unwrap().rows[0][2].as_deref(),
            Some("FOREIGN KEY (\"id\") REFERENCES \"public\".\"parent\" (\"id\")")
        );
        assert_eq!(
            query(templates::LIST, &snapshot).unwrap().rows[0][3].as_deref(),
            Some("[omitted]")
        );
    }
    #[test]
    fn psql_near_matches_and_arbitrary_slots_fail_closed() {
        let snapshot = snapshot();
        let lookup = templates::DESCRIBE[0];
        for sql in [
            lookup.replace("^(discovery_child)$", "^.*$"),
            lookup.replace("^(public)$", "^(public|secret)$"),
            lookup.replace("pg_catalog.~", "evil.~"),
            lookup.replace("c.relname", "c.relacl"),
            format!("{lookup} SELECT * FROM public.discovery_child"),
            templates::DESCRIBE[2].replace("'16394'", "'16394; SELECT 1'"),
            templates::DESCRIBE[2].replace("'16394'", "$1"),
            templates::DESCRIBE[2].replace("'16394'", "'4294967296'"),
            templates::DESCRIBE[2].replace("'16394'", "'16395'"),
            templates::DESCRIBE[2].replace("pg_catalog.pg_get_expr", "evil.pg_get_expr"),
            templates::DESCRIBE[8].replacen("'16394'", "'16395'", 1),
            templates::LIST.replace("as \"Owner\"", "as \"Comment\""),
        ] {
            assert!(query(&sql, &snapshot).is_none(), "{sql}");
        }
        assert!(
            query(
                &lookup.replace("^(discovery_child)$", "^(missing)$"),
                &snapshot
            )
            .unwrap()
            .rows
            .is_empty()
        );
        assert!(query(&lookup.replace('\n', " "), &snapshot).is_some());
    }
    #[test]
    fn psql_snapshot_identity_visibility_and_inexact_keys() {
        let mut snapshot = snapshot();
        snapshot.column_ids.clear();
        assert!(
            query(templates::DESCRIBE[0], &snapshot)
                .unwrap()
                .rows
                .is_empty()
        );
        assert!(query(templates::DESCRIBE[2], &snapshot).is_none());
        snapshot.search_path.clear();
        assert!(query(templates::LIST, &snapshot).unwrap().rows.is_empty());
        assert!(
            query(templates::UNQUALIFIED, &snapshot)
                .unwrap()
                .rows
                .is_empty()
        );
        let mut snapshot = self::snapshot();
        for c in &mut snapshot.constraints {
            c.inexact = true;
        }
        assert!(
            query(templates::DESCRIBE[4], &snapshot)
                .unwrap()
                .rows
                .is_empty()
        );
        assert_eq!(
            query(templates::DESCRIBE[3], &snapshot).unwrap().rows[0][5].as_deref(),
            Some("[definition omitted]")
        );
    }
}
