//! GoogleSQL information-schema snapshots through a text-cell runner.
use super::{
    Column, ColumnId, ColumnRef, DependentKind, DependentObject, Relation, RelationKind, Snapshot,
};
use crate::{
    error::{NyCode, Refusal},
    value::ColumnType,
};
use std::{future::Future, pin::Pin};
/// Asynchronous catalog-query result.
pub type QueryResult<'a> =
    Pin<Box<dyn Future<Output = Result<Vec<Vec<Option<String>>>, Refusal>> + Send + 'a>>;
/// Asynchronous database-DDL result.
pub type DdlResult<'a> = Pin<Box<dyn Future<Output = Result<Vec<String>, Refusal>> + Send + 'a>>;
/// Executes constant catalog SQL and converts cells to text.
pub trait SqlRunner: Send + Sync {
    /// Execute a catalog query.
    fn query<'a>(&'a self, sql: &'a str) -> QueryResult<'a>;
    /// The database DDL statements (`GetDatabaseDdl`), which state the column
    /// pairing of composite foreign keys. A runner that cannot read them
    /// reports them unavailable, and the snapshot pairs keys without them.
    fn ddl(&self) -> DdlResult<'_> {
        Box::pin(async { Err(unavailable()) })
    }
    /// Observe a needed DDL read; persistent runners may report state changes.
    fn ddl_status(&self, _available: bool, _unpaired_keys: usize) {}
}
const TABLES: &str = "SELECT TABLE_SCHEMA,TABLE_NAME,TABLE_TYPE FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_TYPE IN ('BASE TABLE','VIEW') AND TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA','SPANNER_SYS') ORDER BY TABLE_SCHEMA,TABLE_NAME";
const COLUMNS: &str = "SELECT TABLE_SCHEMA,TABLE_NAME,COLUMN_NAME,ORDINAL_POSITION,IS_NULLABLE,SPANNER_TYPE,IS_GENERATED,GENERATION_EXPRESSION,COLUMN_DEFAULT FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA','SPANNER_SYS') ORDER BY TABLE_SCHEMA,TABLE_NAME,ORDINAL_POSITION";
const PRIMARY_KEY: &str = "SELECT TABLE_SCHEMA,TABLE_NAME,COLUMN_NAME,ORDINAL_POSITION FROM INFORMATION_SCHEMA.INDEX_COLUMNS WHERE INDEX_TYPE = 'PRIMARY_KEY' AND TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA','SPANNER_SYS') ORDER BY TABLE_SCHEMA,TABLE_NAME,ORDINAL_POSITION";
const VIEWS: &str = "SELECT TABLE_SCHEMA,TABLE_NAME,VIEW_DEFINITION FROM INFORMATION_SCHEMA.VIEWS WHERE TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA','SPANNER_SYS')";
const STREAMS: &str = "SELECT CHANGE_STREAM_NAME,TABLE_SCHEMA,TABLE_NAME FROM INFORMATION_SCHEMA.CHANGE_STREAM_TABLES";
// Key columns of unique secondary indexes (STORING columns have no ordinal).
const UNIQUE_INDEXES: &str = "SELECT ic.TABLE_SCHEMA,ic.TABLE_NAME,ic.INDEX_NAME,ic.COLUMN_NAME,ic.ORDINAL_POSITION,i.IS_NULL_FILTERED FROM INFORMATION_SCHEMA.INDEX_COLUMNS ic JOIN INFORMATION_SCHEMA.INDEXES i ON i.TABLE_SCHEMA=ic.TABLE_SCHEMA AND i.TABLE_NAME=ic.TABLE_NAME AND i.INDEX_NAME=ic.INDEX_NAME WHERE i.IS_UNIQUE AND i.INDEX_TYPE<>'PRIMARY_KEY' AND ic.ORDINAL_POSITION IS NOT NULL AND ic.TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA','SPANNER_SYS')";
// All access paths, independently of unique constraint coverage. A LEFT JOIN
// keeps an index with unknown key metadata present so FORCE_INDEX fails closed.
const INDEXES: &str = "SELECT i.TABLE_SCHEMA,i.TABLE_NAME,i.INDEX_NAME,i.INDEX_TYPE,i.IS_NULL_FILTERED,ic.COLUMN_NAME,ic.ORDINAL_POSITION,i.IS_UNIQUE,i.INDEX_STATE,i.SPANNER_IS_MANAGED FROM INFORMATION_SCHEMA.INDEXES i LEFT JOIN INFORMATION_SCHEMA.INDEX_COLUMNS ic ON i.TABLE_SCHEMA=ic.TABLE_SCHEMA AND i.TABLE_NAME=ic.TABLE_NAME AND i.INDEX_NAME=ic.INDEX_NAME AND ic.ORDINAL_POSITION IS NOT NULL WHERE i.INDEX_TYPE<>'PRIMARY_KEY' AND i.TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA','SPANNER_SYS')";
const CONSTRAINTS: &str = "SELECT tc.TABLE_SCHEMA,tc.TABLE_NAME,tc.CONSTRAINT_SCHEMA,tc.CONSTRAINT_NAME,tc.CONSTRAINT_TYPE,cc.CHECK_CLAUSE FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS tc LEFT JOIN INFORMATION_SCHEMA.CHECK_CONSTRAINTS cc ON cc.CONSTRAINT_SCHEMA=tc.CONSTRAINT_SCHEMA AND cc.CONSTRAINT_NAME=tc.CONSTRAINT_NAME WHERE tc.TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA','SPANNER_SYS')";
const KEY_COLUMNS: &str = "SELECT CONSTRAINT_SCHEMA,CONSTRAINT_NAME,TABLE_SCHEMA,TABLE_NAME,COLUMN_NAME,ORDINAL_POSITION FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE WHERE TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA','SPANNER_SYS')";
// For a foreign key these are the referenced columns; for a check, the columns it reads.
const USAGE: &str = "SELECT CONSTRAINT_SCHEMA,CONSTRAINT_NAME,TABLE_SCHEMA,TABLE_NAME,COLUMN_NAME FROM INFORMATION_SCHEMA.CONSTRAINT_COLUMN_USAGE WHERE TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA','SPANNER_SYS')";
fn unavailable() -> Refusal {
    Refusal::new(NyCode::SchemaStale, "catalog snapshot unavailable")
}
fn cell(row: &[Option<String>], i: usize) -> Result<&str, Refusal> {
    row.get(i)
        .and_then(Option::as_deref)
        .ok_or_else(unavailable)
}
fn optional(row: &[Option<String>], i: usize) -> Result<Option<String>, Refusal> {
    row.get(i).cloned().ok_or_else(unavailable)
}
fn relation<'a>(
    relations: &'a mut [Relation],
    row: &[Option<String>],
    offset: usize,
) -> Result<&'a mut Relation, Refusal> {
    let schema = cell(row, offset)?;
    let name = cell(row, offset + 1)?;
    relations
        .iter_mut()
        .find(|r| r.schema == schema && r.name == name)
        .ok_or_else(unavailable)
}
fn reads(r: &Relation) -> Vec<ColumnRef> {
    r.columns
        .iter()
        .map(|c| ColumnRef {
            schema: r.schema.clone(),
            table: r.name.clone(),
            column: c.name.clone(),
        })
        .collect()
}
/// Capture the GoogleSQL catalog, recording the columns each dependent reads.
pub async fn load_gsql_snapshot(
    runner: &dyn SqlRunner,
    now_unix_ms: u64,
) -> Result<Snapshot, Refusal> {
    let mut column_ids = std::collections::BTreeMap::new();
    let mut relations = Vec::new();
    for row in runner.query(TABLES).await.map_err(|_| unavailable())? {
        let kind = match cell(&row, 2)? {
            "BASE TABLE" => RelationKind::Table,
            "VIEW" => RelationKind::View,
            _ => return Err(unavailable()),
        };
        let schema = cell(&row, 0)?.to_owned();
        let name = cell(&row, 1)?.to_owned();
        if relations.iter().any(|r: &Relation| {
            r.schema.eq_ignore_ascii_case(&schema) && r.name.eq_ignore_ascii_case(&name)
        }) {
            return Err(unavailable());
        }
        relations.push(Relation {
            schema,
            name,
            kind,
            columns: vec![],
            primary_key: vec![],
            view_definition: None,
        });
    }
    let mut columns = runner.query(COLUMNS).await.map_err(|_| unavailable())?;
    columns.sort_by_key(|row| {
        row.get(3)
            .and_then(Option::as_deref)
            .and_then(|s| s.parse::<u64>().ok())
    });
    for row in columns {
        cell(&row, 3)?.parse::<u64>().map_err(|_| unavailable())?;
        let nullable = match cell(&row, 4)? {
            "YES" => true,
            "NO" => false,
            _ => return Err(unavailable()),
        };
        let generated = match cell(&row, 6)? {
            "NEVER" => None,
            "ALWAYS" => Some(
                optional(&row, 7)?
                    .filter(|s| !s.trim().is_empty())
                    .ok_or_else(unavailable)?,
            ),
            _ => return Err(unavailable()),
        };
        let r = relation(&mut relations, &row, 0)?;
        let name = cell(&row, 2)?.to_owned();
        if r.columns.iter().any(|c| c.name.eq_ignore_ascii_case(&name)) {
            return Err(unavailable());
        }
        column_ids.insert(
            ColumnRef {
                schema: r.schema.clone(),
                table: r.name.clone(),
                column: name.clone(),
            },
            ColumnId::Spanner {
                schema: r.schema.clone(),
                table: r.name.clone(),
                column: name.clone(),
                spanner_type: cell(&row, 5)?.to_owned(),
            },
        );
        r.columns.push(Column {
            name,
            ty: map_spanner_type(cell(&row, 5)?),
            nullable,
            generated,
            default: optional(&row, 8)?,
        });
    }
    let mut keys = runner.query(PRIMARY_KEY).await.map_err(|_| unavailable())?;
    keys.sort_by_key(|row| {
        row.get(3)
            .and_then(Option::as_deref)
            .and_then(|s| s.parse::<u64>().ok())
    });
    for row in keys {
        cell(&row, 3)?.parse::<u64>().map_err(|_| unavailable())?;
        let r = relation(&mut relations, &row, 0)?;
        let name = cell(&row, 2)?;
        let col = r
            .columns
            .iter()
            .find(|c| c.name.eq_ignore_ascii_case(name))
            .ok_or_else(unavailable)?;
        if r.primary_key.contains(&col.name) {
            return Err(unavailable());
        }
        r.primary_key.push(col.name.clone());
    }
    for row in runner.query(VIEWS).await.map_err(|_| unavailable())? {
        let r = relation(&mut relations, &row, 0)?;
        if r.kind != RelationKind::View || r.view_definition.is_some() {
            return Err(unavailable());
        }
        let definition = cell(&row, 2)?;
        if definition.trim().is_empty() {
            return Err(unavailable());
        }
        r.view_definition = Some(definition.to_owned());
    }
    let mut dependents = Vec::new();
    for r in &relations {
        if r.kind == RelationKind::View && r.view_definition.is_none() {
            return Err(unavailable());
        }
        let names: Vec<&str> = r.columns.iter().map(|c| c.name.as_str()).collect();
        for c in &r.columns {
            if let Some(expression) = &c.generated {
                dependents.push(DependentObject {
                    kind: DependentKind::GeneratedColumn,
                    name: super::generated_name(&r.schema, &r.name, &c.name),
                    reads: super::generated::generated_reads(
                        &r.schema,
                        &r.name,
                        &c.name,
                        expression,
                        super::generated::Dialect::GoogleSql,
                        &names,
                    ),
                    writes_table: None,
                });
            }
        }
        if let Some(definition) = &r.view_definition {
            let definition = definition.to_ascii_lowercase();
            dependents.push(DependentObject {
                kind: DependentKind::View,
                name: format!("{}.{}", r.schema, r.name),
                reads: relations
                    .iter()
                    .filter(|t| definition.contains(&t.name.to_ascii_lowercase()))
                    .flat_map(reads)
                    .collect(),
                writes_table: None,
            });
        }
    }
    if let Ok(rows) = runner.query(STREAMS).await {
        for row in rows {
            let name = cell(&row, 0)?;
            let r = relation(&mut relations, &row, 1)?;
            let dependent = DependentObject {
                kind: DependentKind::Rule,
                name: format!("change_stream:{name}"),
                reads: reads(r),
                writes_table: None,
            };
            if !dependents.contains(&dependent) {
                dependents.push(dependent);
            }
        }
    }
    // Constraint coverage is required: a write guard without it would miss guess oracles.
    let mut rows = super::constraints::SpannerConstraintRows {
        unique_index_columns: runner.query(UNIQUE_INDEXES).await.map_err(|_| unavailable())?,
        constraints: runner.query(CONSTRAINTS).await.map_err(|_| unavailable())?,
        key_columns: runner.query(KEY_COLUMNS).await.map_err(|_| unavailable())?,
        usage: runner.query(USAGE).await.map_err(|_| unavailable())?,
        ddl: None,
    };
    let mut constraints = super::constraints::spanner_coverage(&relations, &rows)?;
    let unpaired_keys = constraints
        .iter()
        .filter(|c| {
            c.kind == super::ConstraintKind::FkReferencing
                && !c.inexact
                && !c.paired
                && c.columns.len() >= 2
        })
        .count();
    if unpaired_keys > 0 {
        let ddl = runner.ddl().await;
        runner.ddl_status(ddl.is_ok(), unpaired_keys);
        if let Ok(statements) = ddl {
            rows.ddl = Some((super::spanner_ddl::DdlDialect::GoogleSql, statements));
            constraints = super::constraints::spanner_coverage(&relations, &rows)?;
        }
    }
    let indexes = index_rows(&runner.query(INDEXES).await.map_err(|_| unavailable())?, &relations)?;
    let mut snapshot = Snapshot::new(relations, dependents, vec![String::new()], now_unix_ms)
            .with_column_ids(column_ids)
            .with_constraints(constraints);
    snapshot.spanner_indexes = indexes;
    Ok(snapshot)
}
/// Decode access-path rows without changing unique constraint coverage or fingerprints.
pub(crate) fn index_rows(rows: &[Vec<Option<String>>], relations: &[Relation]) -> Result<Vec<super::SpannerIndex>, Refusal> {
    use std::collections::BTreeMap;
    type IndexKeys = BTreeMap<(String, String, String), (super::SpannerIndex, BTreeMap<u64, String>, (bool, String, bool), bool)>;
    let mut indexes = IndexKeys::new();
    let boolean = |row: &[Option<String>], position| -> Result<bool, Refusal> {
        match cell(row, position)? {
            "true" | "YES" => Ok(true), "false" | "NO" => Ok(false),
            _ => Err(unavailable()),
        }
    };
    for row in rows {
        let schema = cell(row,0)?;
        let table = cell(row,1)?;
        if !relations.iter().any(|r| r.schema == schema && r.name == table) { continue; }
        let name = cell(row,2)?;
        let index_type = cell(row,3)?;
        let null_filtered = match cell(row,4)? { "true" | "YES" => true, "false" | "NO" => false, _ => return Err(unavailable()) };
        let metadata = (boolean(row,7)?, cell(row,8)?.to_owned(), boolean(row,9)?);
        let enforced_unique = metadata.0 && metadata.1 == "READ_WRITE" && !metadata.2;
        let (index, columns, previous_metadata, missing) = indexes.entry((schema.into(),table.into(),name.into())).or_insert_with(|| (super::SpannerIndex {
            schema: schema.into(), table: table.into(), name: name.into(), index_type: index_type.into(), key_columns: vec![], null_filtered, enforced_unique,
        },BTreeMap::new(),metadata.clone(),false));
        if index.index_type != index_type || index.null_filtered != null_filtered || *previous_metadata != metadata { return Err(unavailable()); }
        match (optional(row,5)?,optional(row,6)?) {
            (Some(column),Some(ordinal)) => {
                let ordinal = ordinal.parse::<u64>().map_err(|_| unavailable())?;
                if ordinal == 0 || columns.insert(ordinal,column).is_some() { return Err(unavailable()); }
            }
            (None,None) => *missing = true,
            _ => return Err(unavailable()),
        }
    }
    Ok(indexes.into_values().map(|(mut index, columns, _, missing)| {
        // Missing ordinals make the key unknown rather than approving a partial key.
        if !missing && columns.keys().copied().eq(1..=columns.len() as u64) { index.key_columns = columns.into_values().collect(); }
        index
    }).collect())
}
/// Map GoogleSQL types, retaining unsupported names for fail-closed validation.
pub fn map_spanner_type(t: &str) -> ColumnType {
    let upper = t.trim().to_ascii_uppercase();
    if let Some(inner) = upper
        .strip_prefix("ARRAY<")
        .and_then(|s| s.strip_suffix('>'))
    {
        return ColumnType::Array(Box::new(map_spanner_type(inner)));
    }
    if ["STRING(", "BYTES("]
        .iter()
        .any(|prefix| upper.starts_with(prefix))
        && upper.ends_with(')')
    {
        let (base, size) = upper.split_once('(').unwrap_or(("", ""));
        let size = size.strip_suffix(')').unwrap_or("");
        if size == "MAX" || size.parse::<u64>().is_ok_and(|n| n > 0) {
            return if base == "STRING" {
                ColumnType::Text
            } else {
                ColumnType::Bytea
            };
        }
    }
    match upper.as_str() {
        "INT64" => ColumnType::Int8,
        "BOOL" => ColumnType::Bool,
        "DATE" => ColumnType::Date,
        "TIMESTAMP" => ColumnType::Timestamptz,
        "NUMERIC" => ColumnType::Numeric,
        "JSON" => ColumnType::Json,
        _ => ColumnType::Other(t.into()),
    }
}
#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::schema::ConstraintKind;
    struct Fake {
        fail: Option<&'static str>,
    }
    fn row(values: &[&str]) -> Vec<Option<String>> {
        values
            .iter()
            .map(|s| {
                if *s == "NULL" {
                    None
                } else {
                    Some((*s).into())
                }
            })
            .collect()
    }
    impl SqlRunner for Fake {
        fn query<'a>(&'a self, sql: &'a str) -> QueryResult<'a> {
            Box::pin(async move {
                if self.fail == Some(sql) {
                    return Err(Refusal::new(NyCode::NotAnalysable, "fake"));
                }
                Ok(match sql {
                    TABLES => vec![
                        row(&["", "Users", "BASE TABLE"]),
                        row(&["", "Names", "VIEW"]),
                    ],
                    COLUMNS => vec![
                        row(&[
                            "",
                            "Users",
                            "Generated",
                            "2",
                            "YES",
                            "INT64",
                            "ALWAYS",
                            "1",
                            "NULL",
                        ]),
                        row(&[
                            "",
                            "Users",
                            "Email",
                            "1",
                            "NO",
                            "STRING(MAX)",
                            "NEVER",
                            "NULL",
                            "'default'",
                        ]),
                        row(&[
                            "",
                            "Names",
                            "Email",
                            "1",
                            "YES",
                            "STRING(MAX)",
                            "NEVER",
                            "NULL",
                            "NULL",
                        ]),
                    ],
                    PRIMARY_KEY => vec![row(&["", "Users", "Email", "1"])],
                    VIEWS => vec![row(&["", "Names", "SELECT Email FROM USERS"])],
                    STREAMS => vec![row(&["audit", "", "Users"])],
                    INDEXES => vec![],
                    UNIQUE_INDEXES => vec![row(&["", "Users", "ByGenerated", "Generated", "1", "false"])],
                    CONSTRAINTS => vec![
                        row(&["", "Users", "", "CK_IS_NOT_NULL_Users_Email", "CHECK", "Email IS NOT NULL"]),
                        row(&["", "Users", "", "PositiveGenerated", "CHECK", "Generated > 0"]),
                    ],
                    KEY_COLUMNS => vec![],
                    USAGE => vec![row(&["", "PositiveGenerated", "", "Users", "Generated"])],
                    _ => return Err(unavailable()),
                })
            })
        }
    }
    #[test]
    fn secondary_index_keys_preserve_order_and_unique_coverage() {
        let relation = Relation { schema: "".into(), name: "records".into(), kind: RelationKind::Table, columns: vec![], primary_key: vec![], view_definition: None };
        let rows = vec![row(&["","records","by_key","INDEX","false","b","2","false","READ_WRITE","false"]),row(&["","records","by_key","INDEX","false","a","1","false","READ_WRITE","false"]),row(&["","records","unknown_key","SEARCH","true","NULL","NULL","false","READ_WRITE","false"])];
        let indexes = index_rows(&rows, std::slice::from_ref(&relation)).unwrap();
        assert_eq!(indexes[0].key_columns,["a","b"]);
        assert!(indexes[1].key_columns.is_empty());
        assert!(indexes[1].null_filtered);
        assert!(INDEXES.contains("i.IS_UNIQUE,i.INDEX_STATE,i.SPANNER_IS_MANAGED"));
        assert!(INDEXES.contains("ic.ORDINAL_POSITION IS NOT NULL"));
        let base = Snapshot::new(vec![relation],vec![],vec![],0);
        let mut loaded = base.clone(); loaded.spanner_indexes = indexes;
        assert_eq!(loaded.clone().with_constraints(vec![]).fingerprint,base.fingerprint);
        assert_eq!(loaded.constraints,base.constraints);
        let gaps = vec![row(&["","records","by_key","INDEX","false","b","2","false","READ_WRITE","false"])];
        assert!(index_rows(&gaps,&loaded.relations).unwrap()[0].key_columns.is_empty());
        let duplicate = vec![rows[0].clone(),rows[0].clone()];
        assert!(index_rows(&duplicate,&loaded.relations).is_err());
    }
    #[test]
    fn secondary_index_unique_proof_requires_ready_unmanaged_consistent_metadata() {
        let relation = Relation { schema: "".into(), name: "records".into(), kind: RelationKind::Table, columns: vec![], primary_key: vec![], view_definition: None };
        let good = row(&["","records","by_key","INDEX","false","a","1","true","READ_WRITE","false"]);
        let decode = |rows: &[Vec<Option<String>>]| index_rows(rows, std::slice::from_ref(&relation));
        assert!(decode(std::slice::from_ref(&good)).unwrap()[0].enforced_unique);
        for (position, value) in [(7,"false"),(8,"WRITE_ONLY_VALIDATE_UNIQUE"),(8,"UNKNOWN"),(9,"true")] {
            let mut r = good.clone(); r[position] = Some(value.into());
            assert!(!decode(&[r]).unwrap()[0].enforced_unique);
        }
        let mut pg = good.clone(); pg[7] = Some("YES".into()); pg[9] = Some("NO".into());
        assert!(decode(&[pg]).unwrap()[0].enforced_unique);
        for position in [7,8,9] {
            let mut r = good.clone(); r[position] = None;
            assert!(decode(&[r]).is_err());
        }
        for position in [7,9] {
            let mut r = good.clone(); r[position] = Some("unknown".into());
            assert!(decode(&[r]).is_err());
        }
        let mut r = good.clone(); r[5] = Some("b".into()); r[6] = Some("2".into()); r[7] = Some("false".into());
        assert!(decode(&[good.clone(),r]).is_err());
        let mut missing = good.clone(); missing[5] = None; missing[6] = None;
        assert!(decode(&[good,missing]).unwrap()[0].key_columns.is_empty());
        let legacy: super::super::SpannerIndex = serde_json::from_str(r#"{"schema":"","table":"records","name":"by_key","index_type":"INDEX","key_columns":["a"],"null_filtered":false}"#).unwrap();
        assert!(!legacy.enforced_unique);
    }
    #[tokio::test]
    async fn snapshot_and_conservative_dependents() {
        let s = load_gsql_snapshot(&Fake { fail: None }, 42).await.unwrap();
        assert_eq!(s.column_ids.len(), 3);
        for (column, spanner_type) in [("Email", "STRING(MAX)"), ("Generated", "INT64")] {
            assert_eq!(
                s.column_id(&ColumnRef {
                    schema: "".into(),
                    table: "Users".into(),
                    column: column.into()
                }),
                Some(&ColumnId::Spanner {
                    schema: "".into(),
                    table: "Users".into(),
                    column: column.into(),
                    spanner_type: spanner_type.into()
                })
            );
        }
        assert_eq!(s.taken_at_unix_ms, 42);
        assert_eq!(s.search_path, vec![""]);
        assert!(s.user_routines.is_empty());
        let r = &s.relations[0];
        assert_eq!(
            r.columns
                .iter()
                .map(|c| c.name.as_str())
                .collect::<Vec<_>>(),
            vec!["Email", "Generated"]
        );
        assert_eq!(r.primary_key, vec!["Email"]);
        assert_eq!(r.columns[0].default.as_deref(), Some("'default'"));
        assert!(!r.columns[0].nullable);
        for kind in [DependentKind::View, DependentKind::Rule] {
            let d = s.dependents.iter().find(|d| d.kind == kind).unwrap();
            assert_eq!(d.reads.len(), 2);
        }
        // The expression `1` names no column, so it falls back to every other column.
        let generated = s
            .dependents
            .iter()
            .find(|d| d.kind == DependentKind::GeneratedColumn)
            .unwrap();
        assert_eq!(generated.name, ".Users.Generated");
        assert_eq!(
            generated.reads,
            [ColumnRef {
                schema: "".into(),
                table: "Users".into(),
                column: "Email".into()
            }]
        );
        assert!(s.dependents.iter().any(|d| d.name == "change_stream:audit"));
        assert_eq!(
            load_gsql_snapshot(
                &Fake {
                    fail: Some(STREAMS)
                },
                0
            )
            .await
            .unwrap()
            .dependents
            .len(),
            2
        );
        let kinds: Vec<_> = s.constraints.iter().map(|c| (c.kind, c.name.as_str(), c.columns.clone(), c.nulls_equal)).collect();
        assert_eq!(kinds, [
            (ConstraintKind::PrimaryKey, "PRIMARY_KEY", vec!["Email".to_owned()], false),
            (ConstraintKind::Unique, "ByGenerated", vec!["Generated".to_owned()], true),
            (ConstraintKind::Check, "PositiveGenerated", vec!["Generated".to_owned()], false),
        ]);
        for sql in [TABLES, COLUMNS, PRIMARY_KEY, VIEWS, INDEXES, UNIQUE_INDEXES, CONSTRAINTS, KEY_COLUMNS, USAGE] {
            assert_eq!(
                load_gsql_snapshot(&Fake { fail: Some(sql) }, 0)
                    .await
                    .unwrap_err()
                    .code,
                NyCode::SchemaStale
            );
        }
    }
    /// A composite all-STRING foreign key, with the DDL readable or not.
    struct Keyed(Option<Vec<String>>);
    impl SqlRunner for Keyed {
        fn query<'a>(&'a self, sql: &'a str) -> QueryResult<'a> {
            Box::pin(async move {
                Ok(match sql {
                    TABLES => vec![row(&["", "shops", "BASE TABLE"]), row(&["", "coupons", "BASE TABLE"])],
                    COLUMNS => [("shops", "shop_id"), ("shops", "owner_id"), ("coupons", "owner_ref"), ("coupons", "shop_ref")]
                        .into_iter()
                        .enumerate()
                        .map(|(i, (t, c))| row(&["", t, c, &(i % 2 + 1).to_string(), "NO", "STRING(MAX)", "NEVER", "NULL", "NULL"]))
                        .collect(),
                    CONSTRAINTS => vec![row(&["", "coupons", "", "fk_coupons_shop", "FOREIGN KEY", "NULL"])],
                    KEY_COLUMNS => vec![
                        row(&["", "fk_coupons_shop", "", "coupons", "owner_ref", "1"]),
                        row(&["", "fk_coupons_shop", "", "coupons", "shop_ref", "2"]),
                    ],
                    USAGE => vec![
                        row(&["", "fk_coupons_shop", "", "shops", "owner_id"]),
                        row(&["", "fk_coupons_shop", "", "shops", "shop_id"]),
                    ],
                    _ => vec![],
                })
            })
        }
        fn ddl(&self) -> DdlResult<'_> {
            let ddl = self.0.clone();
            Box::pin(async move { ddl.ok_or_else(|| Refusal::new(NyCode::SchemaStale, "permission denied")) })
        }
    }
    #[tokio::test]
    async fn composite_foreign_keys_pair_from_the_ddl_when_it_is_readable() {
        let ddl = vec![
            "CREATE TABLE shops (\n  shop_id STRING(MAX) NOT NULL,\n  owner_id STRING(MAX) NOT NULL,\n) PRIMARY KEY(shop_id, owner_id)".to_owned(),
            "CREATE TABLE coupons (\n  owner_ref STRING(MAX) NOT NULL,\n  shop_ref STRING(MAX) NOT NULL,\n  CONSTRAINT fk_coupons_shop FOREIGN KEY(shop_ref, owner_ref) REFERENCES shops(owner_id, shop_id),\n) PRIMARY KEY(owner_ref)".to_owned(),
        ];
        let key = |s: &Snapshot| {
            let c = s.constraints.iter().find(|c| c.kind == ConstraintKind::FkReferencing).unwrap();
            (c.paired, c.columns.iter().cloned().zip(c.other.iter().map(|o| o.column.clone())).collect::<Vec<_>>())
        };
        let s = load_gsql_snapshot(&Keyed(Some(ddl)), 0).await.unwrap();
        assert_eq!(
            key(&s),
            (true, vec![("owner_ref".to_owned(), "shop_id".to_owned()), ("shop_ref".to_owned(), "owner_id".to_owned())])
        );
        // An unreadable DDL never fails the snapshot; the key stays unpaired.
        let s = load_gsql_snapshot(&Keyed(None), 0).await.unwrap();
        assert!(!key(&s).0);
        assert_eq!(s.relations.len(), 2);
    }
    struct Counting {
        calls: std::sync::atomic::AtomicUsize,
        mode: u8,
    }
    impl SqlRunner for Counting {
        fn query<'a>(&'a self, sql: &'a str) -> QueryResult<'a> {
            Box::pin(async move {
                let mut rows = Keyed(None).query(sql).await?;
                if self.mode == 0 && matches!(sql, CONSTRAINTS | KEY_COLUMNS | USAGE) {
                    rows.clear();
                }
                if self.mode == 1 && sql == COLUMNS {
                    // One INT64 on each side makes the type pairing unique.
                    for row in &mut rows {
                        if matches!(row[2].as_deref(), Some("shop_id" | "shop_ref")) {
                            row[5] = Some("INT64".into());
                        }
                    }
                }
                Ok(rows)
            })
        }
        fn ddl(&self) -> DdlResult<'_> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Box::pin(async { Err(unavailable()) })
        }
    }
    #[tokio::test]
    async fn ddl_is_requested_only_for_unpaired_composite_keys() {
        for (mode, expected) in [(0, 0), (1, 0), (2, 1)] {
            let runner = Counting { calls: Default::default(), mode };
            let snapshot = load_gsql_snapshot(&runner, 0).await.unwrap();
            assert_eq!(runner.calls.load(std::sync::atomic::Ordering::Relaxed), expected);
            if mode > 0 {
                let key = snapshot.constraints.iter().find(|c| c.kind == ConstraintKind::FkReferencing).unwrap();
                assert_eq!(key.paired, mode == 1);
            }
        }
    }
    /// Answers the column query with fixed rows and every other query with none.
    struct Generated(Vec<Vec<Option<String>>>);
    impl SqlRunner for Generated {
        fn query<'a>(&'a self, sql: &'a str) -> QueryResult<'a> {
            Box::pin(async move {
                Ok(match sql {
                    TABLES => ["coupons", "events", "people"]
                        .into_iter()
                        .map(|t| row(&["", t, "BASE TABLE"]))
                        .collect(),
                    COLUMNS => self.0.clone(),
                    _ => vec![],
                })
            })
        }
    }
    /// Generic generated-column schema used by the loader and policy tests.
    pub(crate) fn generated_rows() -> Vec<Vec<Option<String>>> {
        [
            ("coupons", "id", "1", "INT64", None),
            ("coupons", "code", "2", "STRING(MAX)", None),
            ("coupons", "code_lower", "3", "STRING(MAX)", Some("LOWER(code)")),
            ("events", "id", "1", "INT64", None),
            ("events", "payload", "2", "JSON", None),
            ("events", "kind", "3", "STRING(MAX)", Some("JSON_VALUE(payload, '$.kind')")),
            ("people", "id", "1", "INT64", None),
            ("people", "first_name", "2", "STRING(MAX)", None),
            ("people", "last_name", "3", "STRING(MAX)", None),
            ("people", "full_name", "4", "STRING(MAX)", Some("CONCAT(first_name, ' ', last_name)")),
        ]
        .into_iter()
        .map(|(table, column, position, ty, expression)| {
            let mut r = row(&["", table, column, position, "YES", ty]);
            r.push(Some(if expression.is_some() { "ALWAYS" } else { "NEVER" }.into()));
            r.push(expression.map(Into::into));
            r.push(None);
            r
        })
        .collect()
    }
    /// Load the generic generated-column schema through the GoogleSQL loader.
    pub(crate) async fn generated_snapshot() -> Snapshot {
        load_gsql_snapshot(&Generated(generated_rows()), 0).await.unwrap()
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
                .map(|c| (c.table.as_str(), c.column.as_str()))
                .collect::<Vec<_>>()
        };
        assert_eq!(reads(".coupons.code_lower"), [("coupons", "code")]);
        assert_eq!(reads(".events.kind"), [("events", "payload")]);
        assert_eq!(
            reads(".people.full_name"),
            [("people", "first_name"), ("people", "last_name")]
        );
    }
    #[test]
    fn every_type_branch() {
        for (t, expected) in [
            ("STRING(12)", ColumnType::Text),
            ("STRING(MAX)", ColumnType::Text),
            ("INT64", ColumnType::Int8),
            ("BOOL", ColumnType::Bool),
            ("BYTES(MAX)", ColumnType::Bytea),
            ("BYTES(4)", ColumnType::Bytea),
            ("DATE", ColumnType::Date),
            ("TIMESTAMP", ColumnType::Timestamptz),
            ("NUMERIC", ColumnType::Numeric),
            ("JSON", ColumnType::Json),
            (
                "ARRAY<INT64>",
                ColumnType::Array(Box::new(ColumnType::Int8)),
            ),
            (
                "ARRAY<ARRAY<BOOL>>",
                ColumnType::Array(Box::new(ColumnType::Array(Box::new(ColumnType::Bool)))),
            ),
        ] {
            assert_eq!(map_spanner_type(t), expected);
        }
        for t in [
            "FLOAT64",
            "FLOAT32",
            "STRUCT<X INT64>",
            "unknown",
            "STRING(0)",
            "STRING(no)",
            "ARRAY<INT64",
        ] {
            assert_eq!(map_spanner_type(t), ColumnType::Other(t.into()));
        }
    }
}
