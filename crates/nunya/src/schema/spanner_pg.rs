//! Spanner PostgreSQL-dialect catalog snapshot loading through PGAdapter.
use super::{
    Column, ColumnId, ColumnRef, DependentKind, DependentObject, Relation, RelationKind, Snapshot,
};
use crate::{
    error::{NyCode, Refusal},
    value::ColumnType,
};
use std::collections::BTreeMap;
use tokio_postgres::{Client, types::ToSql};

const TABLES: &str = "SELECT table_schema,table_name,table_type FROM information_schema.tables WHERE table_type IN ('BASE TABLE','VIEW') AND ((COALESCE(array_length($1::text[],1),0)>0 AND table_schema=ANY($1)) OR (COALESCE(array_length($1::text[],1),0)=0 AND table_schema NOT IN ('information_schema','pg_catalog','spanner_sys'))) ORDER BY table_schema,table_name";
const COLUMNS: &str = "SELECT table_schema,table_name,column_name,COALESCE(spanner_type,data_type),is_nullable,is_generated,generation_expression,column_default FROM information_schema.columns WHERE ((COALESCE(array_length($1::text[],1),0)>0 AND table_schema=ANY($1)) OR (COALESCE(array_length($1::text[],1),0)=0 AND table_schema NOT IN ('information_schema','pg_catalog','spanner_sys'))) ORDER BY table_schema,table_name,ordinal_position";
const VIEWS: &str = "SELECT table_schema,table_name,view_definition FROM information_schema.views WHERE ((COALESCE(array_length($1::text[],1),0)>0 AND table_schema=ANY($1)) OR (COALESCE(array_length($1::text[],1),0)=0 AND table_schema NOT IN ('information_schema','pg_catalog','spanner_sys'))) ORDER BY table_schema,table_name";
const PRIMARY_KEY: &str = "SELECT table_schema,table_name,column_name FROM information_schema.index_columns WHERE index_type='PRIMARY_KEY' AND ((COALESCE(array_length($1::text[],1),0)>0 AND table_schema=ANY($1)) OR (COALESCE(array_length($1::text[],1),0)=0 AND table_schema NOT IN ('information_schema','pg_catalog','spanner_sys'))) ORDER BY table_schema,table_name,ordinal_position";
const STREAM_CATALOGS: &str = "SELECT table_name FROM information_schema.tables WHERE table_schema='information_schema' AND table_name IN ('change_streams','change_stream_tables','change_stream_columns')";
const SCHEMAS: &str = "SELECT schema_name FROM information_schema.schemata WHERE ((COALESCE(array_length($1::text[],1),0)>0 AND schema_name=ANY($1)) OR (COALESCE(array_length($1::text[],1),0)=0 AND schema_name NOT IN ('information_schema','pg_catalog','spanner_sys'))) ORDER BY schema_name";
const STREAMS: &str =
    "SELECT change_stream_name,CAST(\"all\" AS text) FROM information_schema.change_streams";
const STREAM_TABLES: &str = "SELECT change_stream_name,table_schema,table_name FROM information_schema.change_stream_tables";
const STREAM_COLUMNS: &str = "SELECT change_stream_name,table_schema,table_name FROM information_schema.change_stream_columns";
// Constraint views are read unfiltered so foreign keys into other schemas keep
// their referenced columns; rows for uncaptured relations are skipped.
const UNIQUE_INDEXES: &str = "SELECT ic.table_schema,ic.table_name,ic.index_name,ic.column_name,CAST(ic.ordinal_position AS text),i.is_null_filtered FROM information_schema.index_columns ic JOIN information_schema.indexes i ON i.table_schema=ic.table_schema AND i.table_name=ic.table_name AND i.index_name=ic.index_name WHERE i.is_unique='YES' AND i.index_type<>'PRIMARY_KEY' AND ic.ordinal_position IS NOT NULL AND ic.table_schema NOT IN ('information_schema','pg_catalog','spanner_sys')";
const INDEXES: &str = "SELECT i.table_schema,i.table_name,i.index_name,i.index_type,i.is_null_filtered,ic.column_name,CAST(ic.ordinal_position AS text),i.is_unique,i.index_state,i.spanner_is_managed FROM information_schema.indexes i LEFT JOIN information_schema.index_columns ic ON i.table_schema=ic.table_schema AND i.table_name=ic.table_name AND i.index_name=ic.index_name AND ic.ordinal_position IS NOT NULL WHERE i.index_type<>'PRIMARY_KEY' AND i.table_schema NOT IN ('information_schema','pg_catalog','spanner_sys')";
const CONSTRAINTS: &str = "SELECT tc.table_schema,tc.table_name,tc.constraint_schema,tc.constraint_name,tc.constraint_type,cc.check_clause FROM information_schema.table_constraints tc LEFT JOIN information_schema.check_constraints cc ON cc.constraint_schema=tc.constraint_schema AND cc.constraint_name=tc.constraint_name WHERE tc.table_schema NOT IN ('information_schema','pg_catalog','spanner_sys')";
const KEY_COLUMNS: &str = "SELECT constraint_schema,constraint_name,table_schema,table_name,column_name,CAST(ordinal_position AS text) FROM information_schema.key_column_usage WHERE table_schema NOT IN ('information_schema','pg_catalog','spanner_sys')";
const USAGE: &str = "SELECT constraint_schema,constraint_name,table_schema,table_name,column_name FROM information_schema.constraint_column_usage WHERE table_schema NOT IN ('information_schema','pg_catalog','spanner_sys')";

// PGAdapter returns one string column (Statement), one semicolon-terminated
// database DDL statement per row. This uses the configured upstream identity.
const DDL: &str = "SHOW DATABASE DDL";

fn unavailable() -> Refusal {
    Refusal::new(NyCode::SchemaStale, "catalog snapshot unavailable")
}
type CatalogRow = Vec<Option<String>>;

async fn query_catalog(
    client: &Client,
    sql: &str,
    params: &[&(dyn ToSql + Sync)],
) -> Result<Vec<CatalogRow>, Refusal> {
    client
        .query(sql, params)
        .await
        .map_err(|_| unavailable())?
        .iter()
        .map(|row| {
            (0..row.len())
                .map(|index| row.try_get(index).map_err(|_| unavailable()))
                .collect()
        })
        .collect()
}
fn required(row: &[Option<String>], index: usize) -> Result<&str, Refusal> {
    row.get(index)
        .and_then(Option::as_deref)
        .ok_or_else(unavailable)
}
fn optional(row: &[Option<String>], index: usize) -> Result<Option<String>, Refusal> {
    row.get(index).cloned().ok_or_else(unavailable)
}
fn relation_key(row: &[Option<String>]) -> Result<(String, String), Refusal> {
    Ok((required(row, 0)?.into(), required(row, 1)?.into()))
}
fn column_identity(
    schema: &str,
    table: &str,
    column: &str,
    raw_type: &str,
) -> (ColumnRef, ColumnId) {
    (
        ColumnRef {
            schema: schema.into(),
            table: table.into(),
            column: column.into(),
        },
        ColumnId::Spanner {
            schema: schema.into(),
            table: table.into(),
            column: column.into(),
            spanner_type: raw_type.into(),
        },
    )
}
fn reads(relation: &Relation) -> Vec<ColumnRef> {
    relation
        .columns
        .iter()
        .map(|column| ColumnRef {
            schema: relation.schema.clone(),
            table: relation.name.clone(),
            column: column.name.clone(),
        })
        .collect()
}
fn generated(is_generated: &str, expression: Option<String>) -> Result<Option<String>, Refusal> {
    match is_generated {
        "NEVER" => Ok(None),
        "ALWAYS" => expression
            .filter(|value| !value.trim().is_empty())
            .map(Some)
            .ok_or_else(unavailable),
        _ => Err(unavailable()),
    }
}
fn view_reads(definition: &str, relations: &[Relation]) -> Vec<ColumnRef> {
    let folded = definition.to_lowercase().replace("\"\"", "\"");
    relations
        .iter()
        .filter(|relation| folded.contains(&relation.name.to_lowercase()))
        .flat_map(reads)
        .collect()
}
fn add_stream(dependents: &mut Vec<DependentObject>, name: &str, relation: &Relation) {
    let dependent = DependentObject {
        kind: DependentKind::Rule,
        name: format!("change_stream:{name}"),
        reads: reads(relation),
        writes_table: None,
    };
    if !dependents.contains(&dependent) {
        dependents.push(dependent);
    }
}

/// Capture Spanner's PostgreSQL information schema using plain parameterized queries.
pub async fn load_spanner_pg_snapshot(
    client: &Client,
    schemas: &[String],
    search_path: &[String],
    now_unix_ms: u64,
) -> Result<Snapshot, Refusal> {
    load_snapshot(
        move |sql, filtered| async move {
            let selected = [&schemas as &(dyn ToSql + Sync)];
            let params: &[_] = if filtered { &selected } else { &[] };
            query_catalog(client, sql, params).await
        },
        search_path,
        now_unix_ms,
    )
    .await
}

async fn load_snapshot<F>(
    query: impl Fn(&'static str, bool) -> F,
    search_path: &[String],
    now_unix_ms: u64,
) -> Result<Snapshot, Refusal>
where
    F: Future<Output = Result<Vec<CatalogRow>, Refusal>>,
{
    let captured_schemas = query(SCHEMAS, true)
        .await?
        .iter()
        .map(|row| required(row, 0).map(str::to_owned))
        .collect::<Result<Vec<_>, _>>()?;
    let mut column_ids = BTreeMap::new();
    let mut relations = Vec::new();
    let mut relation_indexes = BTreeMap::new();
    for row in query(TABLES, true).await? {
        let (schema, name) = relation_key(&row)?;
        let kind = match required(&row, 2)? {
            "BASE TABLE" => RelationKind::Table,
            "VIEW" => RelationKind::View,
            _ => return Err(unavailable()),
        };
        relation_indexes.insert((schema.clone(), name.clone()), relations.len());
        relations.push(Relation {
            schema,
            name,
            kind,
            columns: vec![],
            view_definition: None,
            primary_key: vec![],
        });
    }
    for row in query(COLUMNS, true).await? {
        let Some(&index) = relation_indexes.get(&relation_key(&row)?) else {
            continue;
        };
        let relation = &mut relations[index];
        let nullable = match required(&row, 4)? {
            "YES" => true,
            "NO" => false,
            _ => return Err(unavailable()),
        };
        let column_name = required(&row, 2)?;
        let raw_type = required(&row, 3)?;
        let (column_ref, id) =
            column_identity(&relation.schema, &relation.name, column_name, raw_type);
        column_ids.insert(column_ref, id);
        relation.columns.push(Column {
            name: column_name.into(),
            ty: map_spanner_pg_type(raw_type),
            nullable,
            generated: generated(required(&row, 5)?, optional(&row, 6)?)?,
            default: optional(&row, 7)?,
        });
    }
    for row in query(VIEWS, true).await? {
        let Some(&index) = relation_indexes.get(&relation_key(&row)?) else {
            continue;
        };
        let relation = &mut relations[index];
        if relation.kind == RelationKind::View {
            let definition = required(&row, 2)?;
            if relation.view_definition.is_some() || definition.trim().is_empty() {
                return Err(unavailable());
            }
            relation.view_definition = Some(definition.into());
        }
    }
    for row in query(PRIMARY_KEY, true).await? {
        if let Some(&index) = relation_indexes.get(&relation_key(&row)?) {
            relations[index].primary_key.push(required(&row, 2)?.into());
        }
    }
    // Constraint coverage is required: a write guard without it would miss guess oracles.
    let mut constraint_rows = super::constraints::SpannerConstraintRows {
        unique_index_columns: query(UNIQUE_INDEXES, false).await?,
        constraints: query(CONSTRAINTS, false).await?,
        key_columns: query(KEY_COLUMNS, false).await?,
        usage: query(USAGE, false).await?,
        ddl: None,
    };
    let mut constraints = super::constraints::spanner_coverage(&relations, &constraint_rows)?;
    if constraints.iter().any(|c| {
        c.kind == super::ConstraintKind::FkReferencing
            && !c.inexact
            && !c.paired
            && c.columns.len() >= 2
    }) {
        // Optional pairing evidence only: denial, unsupported commands and bad
        // result shapes retain the conservative catalog/type coverage above.
        // Required catalog reads still propagate failures. DDL never discovers
        // relations or changes the policy/discovery surface.
        let ddl = query(DDL, false).await;
        if let Ok(rows) = ddl {
            let statements: Option<Vec<String>> = rows
                .into_iter()
                .map(|row| match row.as_slice() {
                    [Some(statement)] if !statement.trim().is_empty() => Some(statement.clone()),
                    _ => None,
                })
                .collect();
            if let Some(statements) = statements {
                constraint_rows.ddl = Some((super::spanner_ddl::DdlDialect::Postgres, statements));
                constraints = super::constraints::spanner_coverage(&relations, &constraint_rows)?;
            }
        }
    }
    let mut dependents = Vec::new();
    for relation in &relations {
        if relation.kind == RelationKind::View && relation.view_definition.is_none() {
            return Err(unavailable());
        }
        let names: Vec<&str> = relation.columns.iter().map(|c| c.name.as_str()).collect();
        for column in &relation.columns {
            if let Some(expression) = &column.generated {
                dependents.push(DependentObject {
                    kind: DependentKind::GeneratedColumn,
                    name: super::generated_name(&relation.schema, &relation.name, &column.name),
                    reads: super::generated::generated_reads(
                        &relation.schema,
                        &relation.name,
                        &column.name,
                        expression,
                        super::generated::Dialect::Postgres,
                        &names,
                    ),
                    writes_table: None,
                });
            }
        }
        if let Some(definition) = &relation.view_definition {
            dependents.push(DependentObject {
                kind: DependentKind::View,
                name: format!("{}.{}", relation.schema, relation.name),
                reads: view_reads(definition, &relations),
                writes_table: None,
            });
        }
    }
    let catalog_rows = query(STREAM_CATALOGS, false).await?;
    let catalogs = catalog_rows
        .iter()
        .map(|row| required(row, 0))
        .collect::<Result<Vec<_>, _>>()?;
    // Partial catalogs fail closed to avoid silently missing change-stream dependencies.
    if !catalogs.is_empty() {
        if ![
            "change_streams",
            "change_stream_tables",
            "change_stream_columns",
        ]
        .iter()
        .all(|name| catalogs.contains(name))
        {
            return Err(unavailable());
        }
        let mut streams = Vec::new();
        let stream_rows = query(STREAMS, false).await?;
        for row in &stream_rows {
            let name = required(row, 0)?;
            let all = match required(row, 1)? {
                "true" | "YES" => true,
                "false" | "NO" => false,
                _ => return Err(unavailable()),
            };
            if all {
                for relation in &relations {
                    if relation.kind == RelationKind::Table {
                        add_stream(&mut dependents, name, relation);
                    }
                }
            }
            streams.push(name);
        }
        for sql in [STREAM_TABLES, STREAM_COLUMNS] {
            for row in query(sql, false).await? {
                let stream = required(&row, 0)?;
                if !streams.contains(&stream) {
                    return Err(unavailable());
                }
                let key = (required(&row, 1)?.into(), required(&row, 2)?.into());
                if let Some(&index) = relation_indexes.get(&key) {
                    add_stream(&mut dependents, stream, &relations[index]);
                }
            }
        }
    }
    let indexes = super::spanner_gsql::index_rows(&query(INDEXES, false).await?, &relations)?;
    let mut snapshot = Snapshot::new(relations, dependents, search_path.to_vec(), now_unix_ms)
            .with_column_ids(column_ids)
            .with_constraints(constraints)
            .with_captured_schemas(captured_schemas);
    snapshot.spanner_indexes = indexes;
    snapshot.spanner_pg = true;
    Ok(snapshot)
}

/// Map Spanner PostgreSQL type names while preserving unsupported types.
pub fn map_spanner_pg_type(spanner_type: &str) -> ColumnType {
    let normalized = spanner_type.trim().to_ascii_lowercase();
    if let Some(element) = normalized.strip_suffix("[]") {
        return ColumnType::Array(Box::new(map_spanner_pg_type(element)));
    }
    let (base, length) = if let Some((base, modifier)) = normalized.split_once('(') {
        let Some(modifier) = modifier.strip_suffix(')') else {
            return ColumnType::Other(spanner_type.into());
        };
        (
            base.trim(),
            modifier
                .trim()
                .parse::<i32>()
                .ok()
                .filter(|length| *length > 0),
        )
    } else {
        (normalized.as_str(), None)
    };
    match base {
        "character varying" | "varchar" | "text" => {
            if normalized.contains('(') && length.is_none() {
                ColumnType::Other(spanner_type.into())
            } else if length.is_some() || base != "text" {
                ColumnType::Varchar(length)
            } else {
                ColumnType::Text
            }
        }
        "bigint" | "int8" if !normalized.contains('(') => ColumnType::Int8,
        "boolean" if !normalized.contains('(') => ColumnType::Bool,
        "bytea" if !normalized.contains('(') => ColumnType::Bytea,
        "date" if !normalized.contains('(') => ColumnType::Date,
        "timestamp with time zone" if !normalized.contains('(') => ColumnType::Timestamptz,
        "numeric" => ColumnType::Numeric,
        "jsonb" if !normalized.contains('(') => ColumnType::Jsonb,
        _ => ColumnType::Other(spanner_type.into()),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::schema::{ConstraintCoverage, ConstraintKind};
    fn cells<const N: usize>(cells: [Option<&str>; N]) -> CatalogRow {
        cells.map(|cell| cell.map(str::to_owned)).into()
    }

    fn text<const N: usize>(row: [&str; N]) -> CatalogRow {
        cells(row.map(Some))
    }

    fn column(fields: [&str; 6], generated: Option<&str>, default: Option<&str>) -> CatalogRow {
        let mut row = text(fields);
        row.extend([generated.map(str::to_owned), default.map(str::to_owned)]);
        row
    }

    const COMPOSITE_DDL: &str = "ALTER TABLE \"Sales\".\"Child\" ADD CONSTRAINT \"FK\"\"pair\" FOREIGN KEY (shop_ref, owner_ref) REFERENCES \"Sales\".\"Parent\" (owner_id, shop_id);";

    // Modes: absent FK, single component, unique type pairing, inexact child,
    // ambiguous same-type composite, incompatible parent types.
    fn composite_catalog(sql: &str, mode: u8) -> Vec<CatalogRow> {
        match sql {
            SCHEMAS => vec![text(["Sales"])],
            TABLES => ["Child", "Parent"]
                .map(|t| text(["Sales", t, "BASE TABLE"]))
                .into(),
            COLUMNS => [
                ("Child", "owner_ref"),
                ("Child", "shop_ref"),
                ("Parent", "owner_id"),
                ("Parent", "shop_id"),
            ]
            .into_iter()
            .map(|(t, c)| {
                let ty = if (mode == 2 && matches!(c, "owner_ref" | "shop_id"))
                    || (mode == 5 && t == "Parent")
                {
                    "bigint"
                } else {
                    "character varying"
                };
                column(["Sales", t, c, ty, "NO", "NEVER"], None, None)
            })
            .collect(),
            CONSTRAINTS if mode > 0 => vec![cells([
                Some("Sales"),
                Some("Child"),
                Some("Sales"),
                Some("FK\"pair"),
                Some("FOREIGN KEY"),
                None,
            ])],
            KEY_COLUMNS if mode > 0 && mode != 3 => ["owner_ref", "shop_ref"]
                .into_iter()
                .take(if mode == 1 { 1 } else { 2 })
                .enumerate()
                .map(|(i, c)| {
                    text([
                        "Sales",
                        "FK\"pair",
                        "Sales",
                        "Child",
                        c,
                        if i == 0 { "1" } else { "2" },
                    ])
                })
                .collect(),
            USAGE if mode > 0 => ["owner_id", "shop_id"]
                .into_iter()
                .take(if mode == 1 { 1 } else { 2 })
                .map(|c| text(["Sales", "FK\"pair", "Sales", "Parent", c]))
                .collect(),
            _ => vec![],
        }
    }

    #[tokio::test]
    async fn ddl_pairs_exact_quoted_same_type_components_only() {
        for ddl in [
            COMPOSITE_DDL.to_owned(),
            "CREATE TABLE \"Sales\".\"Child\" (owner_ref varchar, shop_ref varchar, CONSTRAINT \"FK\"\"pair\" FOREIGN KEY (shop_ref, owner_ref) REFERENCES \"Sales\".\"Parent\" (owner_id, shop_id));".to_owned(),
        ] {
            let snapshot = load_snapshot(|sql, filtered| {
                let rows = if sql == DDL {
                    assert!(!filtered);
                    vec![text([ddl.as_str()])]
                } else { composite_catalog(sql, 4) };
                async move { Ok(rows) }
            }, &[], 0).await.unwrap();
            let child = snapshot.constraints.iter().find(|c| c.kind == ConstraintKind::FkReferencing).unwrap();
            assert!(child.paired);
            assert_eq!(child.columns, ["owner_ref", "shop_ref"]);
            assert_eq!(child.other.iter().map(|c| (c.schema.as_str(), c.table.as_str(), c.column.as_str())).collect::<Vec<_>>(), [("Sales", "Parent", "shop_id"), ("Sales", "Parent", "owner_id")]);
            let parent = snapshot.constraints.iter().find(|c| c.kind == ConstraintKind::FkReferenced).unwrap();
            assert!(parent.paired);
            assert_eq!(parent.columns, ["shop_id", "owner_id"]);
            assert_eq!(snapshot.relations.len(), 2);
        }
    }

    #[tokio::test]
    async fn invalid_or_unavailable_ddl_keeps_conservative_coverage() {
        let mut cases = vec![
            Err(unavailable()),
            Ok(vec![]),
            Ok(vec![cells([None])]),
            Ok(vec![text([COMPOSITE_DDL, "extra"])]),
            Ok(vec![text([""])]),
            Ok(vec![text(["ALTER TABLE \"unterminated"])]),
            Ok(vec![text([COMPOSITE_DDL]), text([COMPOSITE_DDL])]),
            Ok(vec![
                text([COMPOSITE_DDL]),
                text([COMPOSITE_DDL.replace("\"Child\"", "\"Other\"").as_str()]),
            ]),
        ];
        for (from, to) in [
            ("\"Sales\"", "sales"),
            ("\"Child\"", "\"child\""),
            ("\"Parent\"", "\"Other\""),
            ("\"FK\"\"pair\"", "\"fk\"\"pair\""),
            ("shop_ref, owner_ref", "shop_ref, missing"),
            ("shop_ref, owner_ref", "shop_ref, \"Owner_ref\""),
            ("owner_id, shop_id", "owner_id, missing"),
            ("owner_id, shop_id", "\"Owner_id\", shop_id"),
            ("shop_ref, owner_ref", "shop_ref, shop_ref"),
            ("owner_id, shop_id", "owner_id, owner_id"),
        ] {
            cases.push(Ok(vec![text([COMPOSITE_DDL.replace(from, to).as_str()])]));
        }
        for ddl in cases {
            let snapshot = load_snapshot(
                |sql, _| {
                    let rows = if sql == DDL {
                        ddl.clone()
                    } else {
                        Ok(composite_catalog(sql, 4))
                    };
                    async move { rows }
                },
                &[],
                0,
            )
            .await
            .unwrap();
            assert_eq!(snapshot.relations.len(), 2);
            for key in snapshot.constraints.iter().filter(|c| {
                matches!(
                    c.kind,
                    ConstraintKind::FkReferencing | ConstraintKind::FkReferenced
                )
            }) {
                assert!(!key.paired, "{ddl:?}");
                assert_eq!(key.columns.len(), 2);
                assert_eq!(key.other.len(), 2);
            }
        }
        let snapshot = load_snapshot(
            |sql, _| async move {
                Ok(if sql == DDL {
                    vec![text([COMPOSITE_DDL])]
                } else {
                    composite_catalog(sql, 5)
                })
            },
            &[],
            0,
        )
        .await
        .unwrap();
        assert!(snapshot.constraints.iter().all(|c| !c.paired));
    }

    #[tokio::test]
    async fn ddl_is_read_only_for_unresolved_exact_composites() {
        for (mode, expected) in [(0, 0), (1, 0), (2, 0), (3, 0), (4, 1)] {
            let calls = std::cell::Cell::new(0);
            load_snapshot(
                |sql, _| {
                    let rows = if sql == DDL {
                        calls.set(calls.get() + 1);
                        Err(unavailable())
                    } else {
                        Ok(composite_catalog(sql, mode))
                    };
                    async move { rows }
                },
                &[],
                0,
            )
            .await
            .unwrap();
            assert_eq!(calls.get(), expected, "mode {mode}");
        }
    }

    #[tokio::test]
    async fn fake_column_query_preserves_exact_identity() {
        let snapshot = load_snapshot(
            |sql, _| async move {
                match sql {
                    SCHEMAS => Ok(vec![text(["public"])]),
                    TABLES => Ok(vec![text(["public", "items", "BASE TABLE"])]),
                    COLUMNS => Ok(vec![
                        column(
                            ["public", "items", "id", "bigint", "NO", "NEVER"],
                            None,
                            None,
                        ),
                        column(
                            [
                                "public",
                                "items",
                                "Label",
                                "character varying(42)",
                                "YES",
                                "NEVER",
                            ],
                            None,
                            None,
                        ),
                    ]),
                    INDEXES | VIEWS | PRIMARY_KEY | STREAM_CATALOGS | UNIQUE_INDEXES | CONSTRAINTS
                    | KEY_COLUMNS | USAGE => Ok(vec![]),
                    _ => panic!("unexpected catalog query"),
                }
            },
            &[],
            0,
        )
        .await
        .unwrap();
        assert_eq!(snapshot.column_ids.len(), 2);
        for (column, spanner_type) in [("id", "bigint"), ("Label", "character varying(42)")] {
            assert_eq!(
                snapshot.column_id(&ColumnRef {
                    schema: "public".into(),
                    table: "items".into(),
                    column: column.into(),
                }),
                Some(&ColumnId::Spanner {
                    schema: "public".into(),
                    table: "items".into(),
                    column: column.into(),
                    spanner_type: spanner_type.into(),
                })
            );
        }
    }

    #[tokio::test]
    async fn batched_catalog_matches_per_relation_snapshot() {
        let definition = "SELECT id FROM public.items";
        let queries = std::cell::RefCell::new(Vec::new());
        let calls = &queries;
        let search_path = vec!["public".into(), "archive".into()];
        let snapshot = load_snapshot(
            |sql, filtered| async move {
                calls.borrow_mut().push((sql, filtered));
                Ok(match sql {
                    SCHEMAS => vec![text(["archive"]), text(["public"])],
                    TABLES => vec![
                        text(["archive", "items", "BASE TABLE"]),
                        text(["public", "empty", "BASE TABLE"]),
                        text(["public", "item_view", "VIEW"]),
                        text(["public", "items", "BASE TABLE"]),
                    ],
                    COLUMNS => vec![
                        column(
                            ["archive", "items", "id", "text", "YES", "NEVER"],
                            None,
                            None,
                        ),
                        column(
                            ["public", "item_view", "id", "bigint", "YES", "NEVER"],
                            None,
                            None,
                        ),
                        column(
                            ["public", "items", "id", "bigint", "NO", "NEVER"],
                            None,
                            Some("0"),
                        ),
                        column(
                            ["public", "items", "derived", "bigint", "NO", "ALWAYS"],
                            Some("id + 1"),
                            None,
                        ),
                        cells([
                            Some("public"),
                            Some("orphan"),
                            Some("ignored"),
                            None,
                            Some("UNKNOWN"),
                            None,
                            None,
                            None,
                        ]),
                    ],
                    VIEWS => vec![text(["public", "item_view", definition])],
                    PRIMARY_KEY => vec![
                        text(["archive", "items", "id"]),
                        text(["public", "items", "derived"]),
                        text(["public", "items", "id"]),
                    ],
                    STREAM_CATALOGS => vec![
                        text(["change_streams"]),
                        text(["change_stream_tables"]),
                        text(["change_stream_columns"]),
                    ],
                    STREAMS => vec![text(["audit", "false"])],
                    STREAM_TABLES => vec![text(["audit", "public", "items"])],
                    STREAM_COLUMNS => vec![text(["audit", "public", "items"])],
                    INDEXES | UNIQUE_INDEXES | CONSTRAINTS | KEY_COLUMNS | USAGE => vec![],
                    _ => panic!("unexpected catalog query"),
                })
            },
            &search_path,
            123,
        )
        .await
        .unwrap();
        assert_eq!(
            queries.into_inner(),
            [
                (SCHEMAS, true),
                (TABLES, true),
                (COLUMNS, true),
                (VIEWS, true),
                (PRIMARY_KEY, true),
                (UNIQUE_INDEXES, false),
                (CONSTRAINTS, false),
                (KEY_COLUMNS, false),
                (USAGE, false),
                (STREAM_CATALOGS, false),
                (STREAMS, false),
                (STREAM_TABLES, false),
                (STREAM_COLUMNS, false),
                (INDEXES, false),
            ]
        );

        let expected_relations = vec![
            Relation {
                schema: "archive".into(),
                name: "items".into(),
                kind: RelationKind::Table,
                columns: vec![Column {
                    name: "id".into(),
                    ty: ColumnType::Text,
                    nullable: true,
                    generated: None,
                    default: None,
                }],
                view_definition: None,
                primary_key: vec!["id".into()],
            },
            Relation {
                schema: "public".into(),
                name: "empty".into(),
                kind: RelationKind::Table,
                columns: vec![],
                view_definition: None,
                primary_key: vec![],
            },
            Relation {
                schema: "public".into(),
                name: "item_view".into(),
                kind: RelationKind::View,
                columns: vec![Column {
                    name: "id".into(),
                    ty: ColumnType::Int8,
                    nullable: true,
                    generated: None,
                    default: None,
                }],
                view_definition: Some(definition.into()),
                primary_key: vec![],
            },
            Relation {
                schema: "public".into(),
                name: "items".into(),
                kind: RelationKind::Table,
                columns: vec![
                    Column {
                        name: "id".into(),
                        ty: ColumnType::Int8,
                        nullable: false,
                        generated: None,
                        default: Some("0".into()),
                    },
                    Column {
                        name: "derived".into(),
                        ty: ColumnType::Int8,
                        nullable: false,
                        generated: Some("id + 1".into()),
                        default: None,
                    },
                ],
                view_definition: None,
                primary_key: vec!["derived".into(), "id".into()],
            },
        ];
        let column_ref = |schema: &str, table: &str, column: &str| ColumnRef {
            schema: schema.into(),
            table: table.into(),
            column: column.into(),
        };
        let item_columns = vec![
            column_ref("public", "items", "id"),
            column_ref("public", "items", "derived"),
        ];
        let expected_dependents = vec![
            DependentObject {
                kind: DependentKind::View,
                name: "public.item_view".into(),
                reads: [
                    vec![column_ref("archive", "items", "id")],
                    item_columns.clone(),
                ]
                .concat(),
                writes_table: None,
            },
            DependentObject {
                kind: DependentKind::GeneratedColumn,
                name: "public.items.derived".into(),
                reads: vec![column_ref("public", "items", "id")],
                writes_table: None,
            },
            DependentObject {
                kind: DependentKind::Rule,
                name: "change_stream:audit".into(),
                reads: item_columns,
                writes_table: None,
            },
        ];
        let expected_ids = [
            ("archive", "items", "id", "text"),
            ("public", "item_view", "id", "bigint"),
            ("public", "items", "id", "bigint"),
            ("public", "items", "derived", "bigint"),
        ]
        .into_iter()
        .map(|(schema, table, column, raw_type)| {
            (
                column_ref(schema, table, column),
                ColumnId::Spanner {
                    schema: schema.into(),
                    table: table.into(),
                    column: column.into(),
                    spanner_type: raw_type.into(),
                },
            )
        })
        .collect();
        let primary_key = |schema: &str, columns: &[&str], nullable: bool| ConstraintCoverage {
            schema: schema.into(),
            table: "items".into(),
            kind: ConstraintKind::PrimaryKey,
            name: "PRIMARY_KEY".into(),
            columns: columns.iter().map(|c| (*c).to_owned()).collect(),
            other: vec![],
            inexact: false,
            nulls_equal: nullable,
            paired: false,
        };
        let mut expected = Snapshot::new(expected_relations, expected_dependents, search_path, 123)
            .with_column_ids(expected_ids)
            .with_constraints(vec![
                primary_key("archive", &["id"], true),
                primary_key("public", &["derived", "id"], false),
            ])
            .with_captured_schemas(vec!["archive".into(), "public".into()]);
        expected.spanner_pg = true;
        assert_eq!(snapshot.fingerprint, expected.fingerprint);
        assert_eq!(snapshot, expected);
    }

    #[tokio::test]
    async fn batched_catalog_rejects_unknown_table_or_nullability_metadata() {
        for (table_type, is_nullable) in [("UNKNOWN", "YES"), ("BASE TABLE", "UNKNOWN")] {
            let error = load_snapshot(
                |sql, _| async move {
                    match sql {
                        SCHEMAS => Ok(vec![]),
                        TABLES => Ok(vec![text(["public", "items", table_type])]),
                        COLUMNS => Ok(vec![column(
                            ["public", "items", "id", "bigint", is_nullable, "NEVER"],
                            None,
                            None,
                        )]),
                        _ => panic!("invalid metadata must end the capture"),
                    }
                },
                &[],
                0,
            )
            .await
            .unwrap_err();
            assert_eq!(error.code, NyCode::SchemaStale);
        }
    }

    #[tokio::test]
    async fn constraint_views_map_rows_and_fail_closed() {
        let catalog = |fail: Option<&'static str>| {
            move |sql: &'static str, _| async move {
                if Some(sql) == fail {
                    return Err(unavailable());
                }
                Ok(match sql {
                    SCHEMAS => vec![text(["public"])],
                    TABLES => ["api_keys", "grants"]
                        .map(|t| text(["public", t, "BASE TABLE"]))
                        .into(),
                    COLUMNS => [("api_keys", "id"), ("api_keys", "secret"), ("grants", "id"), ("grants", "key_id")]
                        .map(|(t, c)| column(["public", t, c, "bigint", "NO", "NEVER"], None, None))
                        .into(),
                    PRIMARY_KEY => vec![text(["public", "api_keys", "id"])],
                    INDEXES => vec![],
                    UNIQUE_INDEXES => vec![
                        text(["public", "api_keys", "by_secret", "secret", "1", "NO"]),
                        text(["public", "api_keys", "by_secret_filtered", "secret", "1", "YES"]),
                    ],
                    CONSTRAINTS => vec![
                        cells([Some("public"), Some("grants"), Some("public"), Some("fk_key"), Some("FOREIGN KEY"), None]),
                        text(["public", "grants", "public", "ck_key", "CHECK", "key_id > 0"]),
                    ],
                    KEY_COLUMNS => vec![text(["public", "fk_key", "public", "grants", "key_id", "1"])],
                    USAGE => vec![
                        text(["public", "fk_key", "public", "api_keys", "id"]),
                        text(["public", "ck_key", "public", "grants", "key_id"]),
                    ],
                    _ => vec![],
                })
            }
        };
        let snapshot = load_snapshot(catalog(None), &[], 0).await.unwrap();
        let found: Vec<_> = snapshot
            .constraints
            .iter()
            .map(|c| (c.table.as_str(), c.kind, c.name.as_str(), c.columns.join(","), c.other.len(), c.nulls_equal))
            .collect();
        assert_eq!(found, [
            ("api_keys", ConstraintKind::PrimaryKey, "PRIMARY_KEY", "id".to_owned(), 0, false),
            ("api_keys", ConstraintKind::Unique, "by_secret", "secret".to_owned(), 0, true),
            ("api_keys", ConstraintKind::Unique, "by_secret_filtered", "secret".to_owned(), 0, false),
            ("api_keys", ConstraintKind::FkReferenced, "fk_key", "id".to_owned(), 1, false),
            ("grants", ConstraintKind::FkReferencing, "fk_key", "key_id".to_owned(), 1, false),
            ("grants", ConstraintKind::Check, "ck_key", "key_id".to_owned(), 0, false),
        ]);
        for sql in [INDEXES, UNIQUE_INDEXES, CONSTRAINTS, KEY_COLUMNS, USAGE] {
            assert_eq!(
                load_snapshot(catalog(Some(sql)), &[], 0).await.unwrap_err().code,
                NyCode::SchemaStale
            );
        }
        // The spanner-pg route lowers through the PostgreSQL dialect: a chosen
        // value into the masked unique column, or into a child referencing it
        // through a foreign key, is refused before upstream.
        use crate::{dialect::{Lowering, pg::PgLowering}, policy::{Policy, ReadLogSink, Treatment}};
        let mut policy = Policy {
            retired_domains: Default::default(),
            json_filters: Default::default(),
            allow_masked_key_writes: Default::default(),
            columns: Default::default(),
            domains: Default::default(),
            snapshot_max_age_ms: 0,
            readlog: ReadLogSink::Stdout,
        };
        for (table, column) in [("api_keys", "id"), ("grants", "id"), ("grants", "key_id")] {
            policy.columns.insert(ColumnRef { schema: "public".into(), table: table.into(), column: column.into() }, Treatment::Show);
        }
        policy.columns.insert(
            ColumnRef { schema: "public".into(), table: "api_keys".into(), column: "secret".into() },
            Treatment::Masked { placeholder: None },
        );
        let snapshot = Snapshot { search_path: vec!["public".into()], ..snapshot };
        let run = |policy: &Policy, sql: &str| {
            let statement = PgLowering.lower(sql, &snapshot, policy, &[]).unwrap().remove(0);
            crate::ir::check::check(&statement, policy, &snapshot)
        };
        assert_eq!(
            run(&policy, "INSERT INTO api_keys (id, secret) VALUES ($1, $2)").unwrap_err().code,
            NyCode::MaskedExpression
        );
        // by_secret is not NULL-filtered, so a NULL is compared with stored NULLs.
        assert_eq!(
            run(&policy, "INSERT INTO api_keys (id, secret) VALUES ($1, NULL)").unwrap_err().code,
            NyCode::MaskedExpression
        );
        assert!(run(&policy, "INSERT INTO grants (id, key_id) VALUES (1, 2)").is_ok(), "the parent key is plain");
        policy.columns.insert(
            ColumnRef { schema: "public".into(), table: "api_keys".into(), column: "id".into() },
            Treatment::Masked { placeholder: None },
        );
        assert_eq!(
            run(&policy, "INSERT INTO grants (id, key_id) VALUES (1, 2)").unwrap_err().code,
            NyCode::MaskedExpression,
            "the referenced key is masked"
        );
    }

    /// Load the generic generated-column schema through the spanner-pg loader.
    pub(crate) async fn generated_snapshot() -> Snapshot {
        load_snapshot(
            |sql, _| async move {
                Ok(match sql {
                    SCHEMAS => vec![text(["public"])],
                    TABLES => ["coupons", "events", "people"]
                        .map(|t| text(["public", t, "BASE TABLE"]))
                        .into(),
                    COLUMNS => [
                        ("coupons", "id", "bigint", None),
                        ("coupons", "code", "character varying", None),
                        ("coupons", "code_lower", "character varying", Some("lower(code)")),
                        ("events", "id", "bigint", None),
                        ("events", "payload", "jsonb", None),
                        ("events", "kind", "character varying", Some("(payload ->> 'kind'::text)")),
                        ("people", "id", "bigint", None),
                        ("people", "first_name", "character varying", None),
                        ("people", "last_name", "character varying", None),
                        (
                            "people",
                            "full_name",
                            "character varying",
                            Some("((first_name || ' '::text) || last_name)"),
                        ),
                    ]
                    .into_iter()
                    .map(|(table, name, ty, expression)| {
                        let generated = if expression.is_some() { "ALWAYS" } else { "NEVER" };
                        column(["public", table, name, ty, "YES", generated], expression, None)
                    })
                    .collect(),
                    _ => vec![],
                })
            },
            &["public".into()],
            0,
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn generated_columns_read_only_their_expression_columns() {
        let s = generated_snapshot().await;
        let reads = |name: &str| {
            s.dependents
                .iter()
                .find(|d| d.kind == DependentKind::GeneratedColumn && d.name == name)
                .unwrap()
                .reads
                .iter()
                .map(|c| c.column.as_str())
                .collect::<Vec<_>>()
        };
        assert_eq!(reads("public.coupons.code_lower"), ["code"]);
        assert_eq!(reads("public.events.kind"), ["payload"]);
        assert_eq!(reads("public.people.full_name"), ["first_name", "last_name"]);
    }

    #[test]
    fn type_mapping() {
        for (name, expected) in [
            ("text", ColumnType::Text),
            ("varchar", ColumnType::Varchar(None)),
            ("character varying(42)", ColumnType::Varchar(Some(42))),
            ("text(8)", ColumnType::Varchar(Some(8))),
            ("bigint", ColumnType::Int8),
            ("int8", ColumnType::Int8),
            ("boolean", ColumnType::Bool),
            ("bytea", ColumnType::Bytea),
            ("date", ColumnType::Date),
            ("timestamp with time zone", ColumnType::Timestamptz),
            ("numeric", ColumnType::Numeric),
            ("numeric(38,9)", ColumnType::Numeric),
            ("jsonb", ColumnType::Jsonb),
        ] {
            assert_eq!(map_spanner_pg_type(name), expected, "{name}");
        }
        for name in [
            "double precision",
            "real",
            "integer",
            "timestamp",
            "varchar(0)",
            "text(-1)",
            "varchar(no)",
            "jsonb(1)",
        ] {
            assert_eq!(map_spanner_pg_type(name), ColumnType::Other(name.into()));
        }
        assert_eq!(
            map_spanner_pg_type(" BIGINT [] "),
            ColumnType::Array(Box::new(ColumnType::Int8))
        );
        assert_eq!(
            map_spanner_pg_type("varchar(12)[][]"),
            ColumnType::Array(Box::new(ColumnType::Array(Box::new(ColumnType::Varchar(
                Some(12)
            )))))
        );
    }
    fn relation(name: &str) -> Relation {
        Relation {
            schema: "public".into(),
            name: name.into(),
            kind: RelationKind::Table,
            columns: vec![Column {
                name: "secret".into(),
                ty: ColumnType::Text,
                nullable: false,
                generated: None,
                default: None,
            }],
            view_definition: None,
            primary_key: vec![],
        }
    }
    #[test]
    fn dependency_reads_are_conservative() {
        let relations = vec![relation("items"), relation("item"), relation("unrelated")];
        let found = view_reads("SELECT * FROM public.ITEMS", &relations);
        assert_eq!(found, [reads(&relations[0]), reads(&relations[1])].concat());
        let mut dependents = Vec::new();
        add_stream(&mut dependents, "audit", &relations[0]);
        add_stream(&mut dependents, "audit", &relations[0]);
        add_stream(&mut dependents, "audit", &relations[1]);
        assert_eq!(dependents.len(), 2);
        assert!(
            dependents
                .iter()
                .all(|dependent| dependent.kind == DependentKind::Rule
                    && dependent.name == "change_stream:audit")
        );
    }
    #[test]
    fn generated_metadata_fails_closed() {
        assert_eq!(generated("NEVER", None).unwrap(), None);
        assert_eq!(
            generated("ALWAYS", Some("x + 1".into())).unwrap(),
            Some("x + 1".into())
        );
        assert!(generated("ALWAYS", None).is_err());
        assert!(generated("ALWAYS", Some(" ".into())).is_err());
        assert!(generated("UNKNOWN", None).is_err());
    }
}
