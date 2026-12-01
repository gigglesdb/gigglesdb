//! PostgreSQL catalog snapshot loading.
use super::{
    Column, ColumnId, ColumnRef, ConstraintCoverage, ConstraintKind, DependentKind,
    DependentObject, Relation, RelationKind, Snapshot,
};
use crate::{
    error::{NyCode, Refusal},
    value::ColumnType,
};
use futures::FutureExt;
use tokio_postgres::{Client, Row, types::FromSqlOwned};
/// Schema selection and name resolution settings.
pub struct PgSchemaOptions {
    /// Exact schemas; empty selects all non-system schemas.
    pub schemas: Vec<String>,
    /// Search path retained for name resolution.
    pub search_path: Vec<String>,
}
fn unavailable() -> Refusal {
    Refusal::new(NyCode::SchemaStale, "catalog snapshot unavailable")
}
fn get<T: FromSqlOwned>(r: &Row, i: usize) -> Result<T, Refusal> {
    r.try_get(i).map_err(|_| unavailable())
}
// In pinned tokio-postgres 0.7.15, the first poll queues batch_execute's request.
// This guard also queues rollback when the loader is cancelled while awaiting I/O.
struct Rollback<'a> {
    client: &'a Client,
    armed: bool,
}
impl Drop for Rollback<'_> {
    fn drop(&mut self) {
        if self.armed {
            let _ = self.client.batch_execute("ROLLBACK").now_or_never();
        }
    }
}
const SCHEMAS: &str = "SELECT nspname::text FROM pg_catalog.pg_namespace WHERE (cardinality($1::text[])>0 AND nspname=ANY($1)) OR (cardinality($1::text[])=0 AND nspname NOT IN ('pg_catalog','information_schema','pg_toast') AND nspname NOT LIKE 'pg_temp%' AND nspname NOT LIKE 'pg_toast_temp%') ORDER BY 1";
const RELATIONS: &str = "SELECT c.oid,n.nspname::text,c.relname::text,c.relkind::text,CASE WHEN c.relkind IN ('v','m') THEN pg_catalog.pg_get_viewdef(c.oid,true) END FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=ANY($1::text[]) ORDER BY 2,3";
const COLUMNS: &str = "SELECT a.attname::text,pg_catalog.format_type(a.atttypid,a.atttypmod),t.typtype::text,CASE WHEN t.typelem<>0 AND t.typlen=-1 THEN pg_catalog.format_type(t.typelem,NULL) END,a.atttypmod,NOT a.attnotnull,CASE WHEN a.attgenerated<>'' THEN pg_catalog.pg_get_expr(d.adbin,d.adrelid) END,CASE WHEN a.attgenerated='' THEN pg_catalog.pg_get_expr(d.adbin,d.adrelid) END,et.typtype::text,a.attnum,t.oid,t.typelem FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_type t ON t.oid=a.atttypid LEFT JOIN pg_catalog.pg_type et ON et.oid=t.typelem LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum WHERE a.attrelid=$1 AND a.attnum>0 AND NOT a.attisdropped ORDER BY a.attnum";
const PRIMARY_KEY: &str = "SELECT a.attname::text FROM pg_catalog.pg_index i CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY k(attnum,ord) JOIN pg_catalog.pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=k.attnum WHERE i.indrelid=$1 AND i.indisprimary AND k.ord<=i.indnkeyatts ORDER BY k.ord";
const DEPENDENTS: &str = "SELECT 'trigger'::text,tgname::text,oid FROM pg_catalog.pg_trigger WHERE tgrelid=$1 AND NOT tgisinternal UNION ALL SELECT 'rule',rulename::text,oid FROM pg_catalog.pg_rewrite WHERE ev_class=$1 AND rulename<>'_RETURN' UNION ALL SELECT 'policy',polname::text,oid FROM pg_catalog.pg_policy WHERE polrelid=$1 ORDER BY 1,2";
// pg_policy has an AUTO dependency on its owning table even for USING (true).
// Only NORMAL column dependencies describe expression reads, across BOTH USING
// and WITH CHECK, including subqueries into other relations. Whole-row Vars add
// no column dependency in PostgreSQL, so recover their composite relation type
// from the catalog expression trees. This describes explicit expression reads,
// not the internals of called routines (see the policy trust-boundary warning).
// Anonymous whole joined rows have RECORD rather than a relation's composite
// type. In that case conservatively expand the referenced base relations.
const POLICY_READS: &str = r#"WITH whole_types AS (
 SELECT v.typ[1]::oid AS oid FROM pg_catalog.pg_policy p
 CROSS JOIN LATERAL pg_catalog.regexp_matches(COALESCE(p.polqual::text,'') || ' ' || COALESCE(p.polwithcheck::text,''), '\{VAR :varno [0-9]+ :varattno 0 :vartype ([0-9]+)', 'g') v(typ)
 WHERE p.oid=$1
), refs AS (
 SELECT d.refobjid AS relid,d.refobjsubid AS attnum
 FROM pg_catalog.pg_depend d
 WHERE d.classid='pg_catalog.pg_policy'::regclass AND d.objid=$1
 AND d.refclassid='pg_catalog.pg_class'::regclass AND d.deptype='n' AND d.refobjsubid>0
 UNION
 SELECT t.typrelid,0 FROM whole_types v JOIN pg_catalog.pg_type t ON t.oid=v.oid WHERE t.typrelid<>0
 UNION
 SELECT d.refobjid,0 FROM pg_catalog.pg_depend d
 WHERE d.classid='pg_catalog.pg_policy'::regclass AND d.objid=$1
 AND d.refclassid='pg_catalog.pg_class'::regclass AND d.deptype='n'
 AND EXISTS(SELECT 1 FROM whole_types WHERE oid='record'::regtype)
)
SELECT DISTINCT n.nspname::text,c.relname::text,a.attname::text
FROM refs r JOIN pg_catalog.pg_class c ON c.oid=r.relid
JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
JOIN pg_catalog.pg_attribute a ON a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped AND (r.attnum=0 OR a.attnum=r.attnum)
ORDER BY 1,2,3"#;
const VIEW_READS: &str = "SELECT DISTINCT n.nspname::text,c.relname::text,a.attname::text FROM pg_catalog.pg_rewrite r JOIN pg_catalog.pg_depend d ON d.classid='pg_catalog.pg_rewrite'::regclass AND d.objid=r.oid AND d.refclassid='pg_catalog.pg_class'::regclass JOIN pg_catalog.pg_class c ON c.oid=d.refobjid JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace JOIN pg_catalog.pg_attribute a ON a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped AND (d.refobjsubid=0 OR a.attnum=d.refobjsubid) WHERE r.ev_class=$1 AND d.refobjid<>r.ev_class ORDER BY 1,2,3";
// A generated column depends on each column its expression reads (on the column
// itself in PostgreSQL 12+, on its pg_attrdef row for defaults). A whole-row
// reference (refobjsubid 0) reads every column.
const GENERATED_READS: &str = "SELECT DISTINCT g.attname::text,a.attname::text FROM pg_catalog.pg_attribute g JOIN pg_catalog.pg_attrdef ad ON ad.adrelid=g.attrelid AND ad.adnum=g.attnum JOIN pg_catalog.pg_depend d ON d.refclassid='pg_catalog.pg_class'::regclass AND d.refobjid=g.attrelid AND ((d.classid='pg_catalog.pg_attrdef'::regclass AND d.objid=ad.oid) OR (d.classid='pg_catalog.pg_class'::regclass AND d.objid=g.attrelid AND d.objsubid=g.attnum)) JOIN pg_catalog.pg_attribute a ON a.attrelid=g.attrelid AND a.attnum>0 AND NOT a.attisdropped AND (d.refobjsubid=0 OR a.attnum=d.refobjsubid) WHERE g.attrelid=$1 AND g.attnum>0 AND NOT g.attisdropped AND g.attgenerated<>'' AND a.attnum<>g.attnum ORDER BY 1,2";
// Constraints of a relation (and foreign keys referencing it) plus unique
// indexes that back no constraint. Each row: name, kind (p, u, f, c, x, or i for
// an index), relation schema, relation, its columns, referenced schema,
// referenced relation, referenced columns, whether an expression or predicate
// makes the column list inexact, the relation columns the backing index
// depends on (a whole-row dependency reads every column), and whether the
// backing index treats NULLs as equal (NULLS NOT DISTINCT; NULL when none).
macro_rules! constraints_query {
    ($nulls_not_distinct:literal) => {
        concat!(
            "SELECT c.conname::text,c.contype::text,cn.nspname::text,cc.relname::text,ARRAY(SELECT a.attname::text FROM unnest(c.conkey) WITH ORDINALITY k(n,o) JOIN pg_catalog.pg_attribute a ON a.attrelid=c.conrelid AND a.attnum=k.n ORDER BY k.o),fn.nspname::text,fc.relname::text,ARRAY(SELECT a.attname::text FROM unnest(c.confkey) WITH ORDINALITY k(n,o) JOIN pg_catalog.pg_attribute a ON a.attrelid=c.confrelid AND a.attnum=k.n ORDER BY k.o),COALESCE(0=ANY(c.conkey),false) OR COALESCE(i.indexprs IS NOT NULL OR i.indpred IS NOT NULL,false),ARRAY(SELECT DISTINCT a.attname::text FROM pg_catalog.pg_depend d JOIN pg_catalog.pg_attribute a ON a.attrelid=d.refobjid AND a.attnum>0 AND NOT a.attisdropped AND (d.refobjsubid=0 OR a.attnum=d.refobjsubid) WHERE c.contype IN ('p','u','x') AND d.classid='pg_catalog.pg_class'::regclass AND d.objid=c.conindid AND d.refclassid='pg_catalog.pg_class'::regclass AND d.refobjid=c.conrelid ORDER BY 1),",
            $nulls_not_distinct,
            " FROM pg_catalog.pg_constraint c JOIN pg_catalog.pg_class cc ON cc.oid=c.conrelid JOIN pg_catalog.pg_namespace cn ON cn.oid=cc.relnamespace LEFT JOIN pg_catalog.pg_class fc ON fc.oid=c.confrelid LEFT JOIN pg_catalog.pg_namespace fn ON fn.oid=fc.relnamespace LEFT JOIN pg_catalog.pg_index i ON c.contype IN ('p','u','x') AND i.indexrelid=c.conindid WHERE c.contype IN ('p','u','f','c','x') AND (c.conrelid=$1 OR (c.contype='f' AND c.confrelid=$1)) UNION ALL SELECT ic.relname::text,'i',n.nspname::text,t.relname::text,ARRAY(SELECT a.attname::text FROM unnest(i.indkey) WITH ORDINALITY k(n,o) JOIN pg_catalog.pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=k.n WHERE k.o<=i.indnkeyatts ORDER BY k.o),NULL,NULL,ARRAY[]::text[],i.indexprs IS NOT NULL OR i.indpred IS NOT NULL,ARRAY(SELECT DISTINCT a.attname::text FROM pg_catalog.pg_depend d JOIN pg_catalog.pg_attribute a ON a.attrelid=d.refobjid AND a.attnum>0 AND NOT a.attisdropped AND (d.refobjsubid=0 OR a.attnum=d.refobjsubid) WHERE d.classid='pg_catalog.pg_class'::regclass AND d.objid=i.indexrelid AND d.refclassid='pg_catalog.pg_class'::regclass AND d.refobjid=i.indrelid ORDER BY 1),",
            $nulls_not_distinct,
            " FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class ic ON ic.oid=i.indexrelid JOIN pg_catalog.pg_class t ON t.oid=i.indrelid JOIN pg_catalog.pg_namespace n ON n.oid=t.relnamespace WHERE i.indrelid=$1 AND i.indisunique AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_constraint x WHERE x.conindid=i.indexrelid AND x.conrelid=i.indrelid AND x.contype IN ('p','u','x')) ORDER BY 1,2"
        )
    };
}
const CONSTRAINTS: &str = constraints_query!("i.indnullsnotdistinct");
// Before PostgreSQL 15 every unique index treats NULLs as distinct.
const CONSTRAINTS_PRE15: &str = constraints_query!("false");
// pg_index.indnullsnotdistinct exists from PostgreSQL 15.
const HAS_NULLS_NOT_DISTINCT: &str = "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_attribute WHERE attrelid='pg_catalog.pg_index'::regclass AND attname='indnullsnotdistinct' AND NOT attisdropped)";
// The SQL lowerer conservatively refuses names that have user overloads. A
// citext comparison is an audited exception: prove ownership by OID for the
// type, operator AND implementation, and verify its signature and code entry
// point. Do not exempt an entire extension or schema (both can contain user
// overloads). Keep citext as Other below: this is not a text token codec.
const ROUTINES: &str = r#"WITH citext_type AS (
    SELECT t.oid, t.typnamespace, e.oid AS extension_oid
    FROM pg_catalog.pg_extension e
    JOIN pg_catalog.pg_type t ON t.typnamespace=e.extnamespace AND t.typname='citext' AND t.typtype='b'
    JOIN pg_catalog.pg_depend d ON d.classid='pg_catalog.pg_type'::regclass AND d.objid=t.oid
        AND d.refclassid='pg_catalog.pg_extension'::regclass AND d.refobjid=e.oid AND d.deptype='e'
    WHERE e.extname='citext'
), citext_operators AS (
    SELECT o.oid
    FROM citext_type t
    JOIN pg_catalog.pg_operator o ON o.oprnamespace=t.typnamespace AND o.oprleft=t.oid
    JOIN pg_catalog.pg_proc p ON p.oid=o.oprcode AND p.pronamespace=t.typnamespace
    JOIN pg_catalog.pg_language l ON l.oid=p.prolang
    JOIN (VALUES
        ('=', 'citext_eq', 'c'), ('<>', 'citext_ne', 'c'),
        ('<', 'citext_lt', 'c'), ('<=', 'citext_le', 'c'),
        ('>', 'citext_gt', 'c'), ('>=', 'citext_ge', 'c'),
        ('~', 'texticregexeq', 'internal'), ('~*', 'texticregexeq', 'internal'),
        ('!~', 'texticregexne', 'internal'), ('!~*', 'texticregexne', 'internal'),
        ('~~', 'texticlike', 'internal'), ('~~*', 'texticlike', 'internal'),
        ('!~~', 'texticnlike', 'internal'), ('!~~*', 'texticnlike', 'internal')
    ) expected(name, implementation, language) ON o.oprname=expected.name
        AND p.proname=expected.implementation AND p.prosrc=expected.implementation AND l.lanname=expected.language
    JOIN pg_catalog.pg_depend od ON od.classid='pg_catalog.pg_operator'::regclass AND od.objid=o.oid
        AND od.refclassid='pg_catalog.pg_extension'::regclass AND od.refobjid=t.extension_oid AND od.deptype='e'
    JOIN pg_catalog.pg_depend pd ON pd.classid='pg_catalog.pg_proc'::regclass AND pd.objid=p.oid
        AND pd.refclassid='pg_catalog.pg_extension'::regclass AND pd.refobjid=t.extension_oid AND pd.deptype='e'
    WHERE o.oprresult=16 AND p.prorettype=16 AND p.pronargs=2
        AND p.proargtypes[0]=o.oprleft AND p.proargtypes[1]=o.oprright
        AND p.proisstrict AND p.provolatile='i'
        AND ((expected.language='c' AND p.probin='$libdir/citext' AND o.oprright=t.oid)
            OR (expected.language='internal' AND p.probin IS NULL AND o.oprright IN (t.oid,25)))
)
SELECT p.proname::text FROM pg_catalog.pg_proc p
JOIN pg_catalog.pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname=ANY($1::text[])
UNION
SELECT o.oprname::text FROM pg_catalog.pg_operator o
JOIN pg_catalog.pg_namespace n ON n.oid=o.oprnamespace
WHERE n.nspname=ANY($1::text[]) AND NOT EXISTS(SELECT 1 FROM citext_operators c WHERE c.oid=o.oid)
ORDER BY 1"#;
/// Capture a consistent snapshot; the supplied client must be idle and exclusively used.
pub async fn load_pg_snapshot(
    client: &Client,
    opts: &PgSchemaOptions,
    now_unix_ms: u64,
) -> Result<Snapshot, Refusal> {
    let mut rollback = Rollback {
        client,
        armed: true,
    };
    let result = async {
        client
            .batch_execute("BEGIN; SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .await
            .map_err(|_| unavailable())?;
        let schemas = client
            .query(SCHEMAS, &[&opts.schemas])
            .await
            .map_err(|_| unavailable())?
            .iter()
            .map(|r| get::<String>(r, 0))
            .collect::<Result<Vec<_>, _>>()?;
        let mut column_ids = std::collections::BTreeMap::new();
        let mut relations = Vec::new();
        let mut dependents = Vec::new();
        let mut constraints = Vec::new();
        let has_nulls_not_distinct = client
            .query_one(HAS_NULLS_NOT_DISTINCT, &[])
            .await
            .map_err(|_| unavailable())
            .and_then(|r| get::<bool>(&r, 0))?;
        let constraints_sql = if has_nulls_not_distinct {
            CONSTRAINTS
        } else {
            CONSTRAINTS_PRE15
        };
        for row in client
            .query(RELATIONS, &[&schemas])
            .await
            .map_err(|_| unavailable())?
        {
            let oid: u32 = get(&row, 0)?;
            let schema: String = get(&row, 1)?;
            let name: String = get(&row, 2)?;
            let kind = match get::<String>(&row, 3)?.as_str() {
                "r" | "p" => RelationKind::Table,
                "v" => RelationKind::View,
                "m" => RelationKind::MaterializedView,
                "f" => RelationKind::Foreign,
                _ => RelationKind::Other,
            };
            let view_definition = get::<Option<String>>(&row, 4)?
                .map(|s| s.trim_end().trim_end_matches(';').trim_end().to_owned());
            let mut columns = Vec::new();
            for r in client
                .query(COLUMNS, &[&oid])
                .await
                .map_err(|_| unavailable())?
            {
                let typtype = get::<String>(&r, 2)?
                    .chars()
                    .next()
                    .ok_or_else(unavailable)?;
                let column_name: String = get(&r, 0)?;
                column_ids.insert(
                    ColumnRef {
                        schema: schema.clone(),
                        table: name.clone(),
                        column: column_name.clone(),
                    },
                    ColumnId::Pg {
                        relation_oid: oid,
                        attnum: get::<i16>(&r, 9)?,
                    },
                );
                let element_name = get::<Option<String>>(&r, 3)?;
                let element_oid = get::<u32>(&r, 11)?;
                let element_kind = get::<Option<String>>(&r, 8)?
                    .and_then(|s| s.chars().next())
                    .unwrap_or('?');
                columns.push(Column {
                    name: column_name,
                    ty: map_pg_column_type(
                        get(&r, 10)?,
                        &get::<String>(&r, 1)?,
                        typtype,
                        element_name
                            .as_deref()
                            .map(|name| (element_oid, name, element_kind)),
                        get(&r, 4)?,
                    ),
                    nullable: get(&r, 5)?,
                    generated: get(&r, 6)?,
                    default: get(&r, 7)?,
                });
            }
            let reads: Vec<_> = columns
                .iter()
                .map(|c| ColumnRef {
                    schema: schema.clone(),
                    table: name.clone(),
                    column: c.name.clone(),
                })
                .collect();
            if columns.iter().any(|c| c.generated.is_some()) {
                let rows = client
                    .query(GENERATED_READS, &[&oid])
                    .await
                    .map_err(|_| unavailable())?
                    .iter()
                    .map(|r| Ok((get::<String>(r, 0)?, get::<String>(r, 1)?)))
                    .collect::<Result<Vec<_>, Refusal>>()?;
                dependents.extend(generated_dependents(&schema, &name, &columns, &rows));
            }
            for r in client
                .query(DEPENDENTS, &[&oid])
                .await
                .map_err(|_| unavailable())?
            {
                let kind = match get::<String>(&r, 0)?.as_str() {
                    "trigger" => DependentKind::Trigger,
                    "rule" => DependentKind::Rule,
                    "policy" => DependentKind::Policy,
                    _ => return Err(unavailable()),
                };
                dependents.push(DependentObject {
                    name: get(&r, 1)?,
                    reads: if kind == DependentKind::Policy {
                        client.query(POLICY_READS, &[&get::<u32>(&r, 2)?])
                            .await.map_err(|_| unavailable())?
                            .iter().map(|r| Ok(ColumnRef {
                                schema: get(r, 0)?, table: get(r, 1)?, column: get(r, 2)?,
                            })).collect::<Result<Vec<_>, Refusal>>()?
                    } else {
                        reads.clone()
                    },
                    kind,
                    writes_table: None,
                });
            }
            if matches!(kind, RelationKind::View | RelationKind::MaterializedView) {
                let mut reads = Vec::new();
                for r in client
                    .query(VIEW_READS, &[&oid])
                    .await
                    .map_err(|_| unavailable())?
                {
                    reads.push(ColumnRef {
                        schema: get(&r, 0)?,
                        table: get(&r, 1)?,
                        column: get(&r, 2)?,
                    });
                }
                dependents.push(DependentObject {
                    kind: DependentKind::View,
                    name: format!("{schema}.{name}"),
                    reads,
                    writes_table: None,
                });
            }
            if kind == RelationKind::Table {
                let rows = client
                    .query(constraints_sql, &[&oid])
                    .await
                    .map_err(|_| unavailable())?
                    .iter()
                    .map(constraint_row)
                    .collect::<Result<Vec<_>, _>>()?;
                let names: Vec<_> = columns.iter().map(|c| c.name.clone()).collect();
                constraints.extend(pg_coverage(&schema, &name, &names, &rows)?);
            }
            let primary_key = client
                .query(PRIMARY_KEY, &[&oid])
                .await
                .map_err(|_| unavailable())?
                .iter()
                .map(|r| get(r, 0))
                .collect::<Result<Vec<_>, _>>()?;
            relations.push(Relation {
                schema,
                name,
                kind,
                columns,
                view_definition,
                primary_key,
            });
        }
        let routines = client
            .query(ROUTINES, &[&schemas])
            .await
            .map_err(|_| unavailable())?
            .iter()
            .map(|r| get(r, 0))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(
            Snapshot::new(relations, dependents, opts.search_path.clone(), now_unix_ms)
                .with_column_ids(column_ids)
                .with_constraints(constraints)
                .with_user_routines(routines)
                .with_captured_schemas(schemas),
        )
    }
    .await;
    client
        .batch_execute(if result.is_ok() { "COMMIT" } else { "ROLLBACK" })
        .await
        .map_err(|_| unavailable())?;
    rollback.armed = false;
    result
}
/// One row of the constraint query.
#[derive(Debug, Clone, PartialEq)]
struct ConstraintRow {
    name: String,
    kind: String,
    schema: String,
    table: String,
    columns: Vec<String>,
    referenced: Option<(String, String)>,
    referenced_columns: Vec<String>,
    inexact: bool,
    depends: Vec<String>,
    /// NULLS NOT DISTINCT on the backing index; `None` when unreadable.
    nulls_not_distinct: Option<bool>,
}
fn constraint_row(r: &Row) -> Result<ConstraintRow, Refusal> {
    let referenced = match (get::<Option<String>>(r, 5)?, get::<Option<String>>(r, 6)?) {
        (Some(schema), Some(table)) => Some((schema, table)),
        (None, None) => None,
        _ => return Err(unavailable()),
    };
    Ok(ConstraintRow {
        name: get(r, 0)?,
        kind: get(r, 1)?,
        schema: get(r, 2)?,
        table: get(r, 3)?,
        columns: get(r, 4)?,
        referenced,
        referenced_columns: get(r, 7)?,
        inexact: get(r, 8)?,
        depends: get(r, 9)?,
        nulls_not_distinct: get(r, 10)?,
    })
}
/// Map constraint rows to the coverage of one relation. An expression or
/// partial index covers every column it depends on, or the whole table when
/// that is unknown; an unknown constraint kind fails closed.
fn pg_coverage(
    schema: &str,
    table: &str,
    all_columns: &[String],
    rows: &[ConstraintRow],
) -> Result<Vec<ConstraintCoverage>, Refusal> {
    let refs = |schema: &str, table: &str, columns: &[String]| -> Vec<ColumnRef> {
        columns
            .iter()
            .map(|column| ColumnRef {
                schema: schema.into(),
                table: table.into(),
                column: column.clone(),
            })
            .collect()
    };
    let mut out = vec![];
    for row in rows {
        let kind = match row.kind.as_str() {
            "p" => ConstraintKind::PrimaryKey,
            "u" | "i" => ConstraintKind::Unique,
            "f" => ConstraintKind::FkReferencing,
            "c" => ConstraintKind::Check,
            "x" => ConstraintKind::Exclusion,
            _ => return Err(unavailable()),
        };
        if kind == ConstraintKind::FkReferencing {
            let (parent_schema, parent_table) = row.referenced.clone().ok_or_else(unavailable)?;
            if row.columns.is_empty() || row.referenced_columns.is_empty() {
                return Err(unavailable());
            }
            if parent_schema == schema && parent_table == table {
                out.push(ConstraintCoverage {
                    schema: schema.into(),
                    table: table.into(),
                    kind: ConstraintKind::FkReferenced,
                    name: row.name.clone(),
                    columns: row.referenced_columns.clone(),
                    other: refs(&row.schema, &row.table, &row.columns),
                    inexact: false,
                    nulls_equal: false,
                    // conkey and confkey are read in key order.
                    paired: row.columns.len() == row.referenced_columns.len(),
                });
            }
            if row.schema == schema && row.table == table {
                out.push(ConstraintCoverage {
                    schema: schema.into(),
                    table: table.into(),
                    kind,
                    name: row.name.clone(),
                    columns: row.columns.clone(),
                    other: refs(&parent_schema, &parent_table, &row.referenced_columns),
                    inexact: false,
                    nulls_equal: false,
                    paired: row.columns.len() == row.referenced_columns.len(),
                });
            }
            continue;
        }
        if row.schema != schema || row.table != table {
            return Err(unavailable());
        }
        let mut columns = row.columns.clone();
        if row.inexact {
            columns.extend(row.depends.iter().cloned());
            if columns.is_empty() {
                columns = all_columns.to_vec();
            }
            let mut seen = std::collections::BTreeSet::new();
            columns.retain(|c| seen.insert(c.clone()));
        }
        // Primary-key columns are NOT NULL; a unique constraint or index whose
        // NULLS NOT DISTINCT flag is unreadable fails closed as NULL-equal.
        let nulls_equal =
            kind == ConstraintKind::Unique && row.nulls_not_distinct.unwrap_or(true);
        out.push(ConstraintCoverage {
            schema: schema.into(),
            table: table.into(),
            kind,
            name: row.name.clone(),
            columns,
            other: vec![],
            inexact: row.inexact,
            nulls_equal,
            paired: false,
        });
    }
    Ok(out)
}
/// Record each generated column with exactly the columns `pg_depend` says it reads.
fn generated_dependents(
    schema: &str,
    table: &str,
    columns: &[Column],
    rows: &[(String, String)],
) -> Vec<DependentObject> {
    columns
        .iter()
        .filter(|c| c.generated.is_some())
        .map(|c| DependentObject {
            kind: DependentKind::GeneratedColumn,
            name: super::generated_name(schema, table, &c.name),
            reads: rows
                .iter()
                .filter(|(generated, read)| *generated == c.name && *read != c.name)
                .map(|(_, read)| ColumnRef {
                    schema: schema.into(),
                    table: table.into(),
                    column: read.clone(),
                })
                .collect(),
            writes_table: None,
        })
        .collect()
}
// Live PostgreSQL columns use catalog OIDs, never an unqualified display name,
// to choose built-in codecs. In particular neither citext nor a domain over it
// may acquire Text's case-sensitive token semantics. Domains keep their identity.
fn map_pg_column_type(
    oid: u32,
    name: &str,
    kind: char,
    element: Option<(u32, &str, char)>,
    typmod: i32,
) -> ColumnType {
    if kind != 'b' {
        return map_pg_type(name, kind, None, typmod);
    }
    if let Some((oid, name, kind)) = element {
        return ColumnType::Array(Box::new(map_pg_column_type(oid, name, kind, None, typmod)));
    }
    let builtin = match oid {
        25 => "text",
        1043 => "varchar",
        1042 => "bpchar",
        21 => "int2",
        23 => "int4",
        20 => "int8",
        2950 => "uuid",
        1082 => "date",
        1114 => "timestamp",
        1184 => "timestamptz",
        16 => "bool",
        1700 => "numeric",
        17 => "bytea",
        114 => "json",
        3802 => "jsonb",
        _ => return ColumnType::Other(name.into()),
    };
    map_pg_type(builtin, kind, None, typmod)
}
/// Map internal and formatted PostgreSQL type names, preserving unsupported types.
pub fn map_pg_type(
    typname: &str,
    typtype: char,
    elem_typname: Option<&str>,
    typmod: i32,
) -> ColumnType {
    map_pg_type_with_element(typname, typtype, elem_typname, Some('b'), typmod)
}
fn map_pg_type_with_element(
    typname: &str,
    typtype: char,
    elem_typname: Option<&str>,
    elem_typtype: Option<char>,
    typmod: i32,
) -> ColumnType {
    if typtype == 'e' {
        return ColumnType::Enum(typname.into());
    }
    if typtype != 'b' {
        return ColumnType::Other(typname.into());
    }
    if let Some(elem) = elem_typname {
        return ColumnType::Array(Box::new(map_pg_type(elem, elem_typtype.unwrap_or('?'), None, typmod)));
    }
    let length = if typmod >= 0 { Some(typmod - 4) } else { None };
    match typname {
        "text" => ColumnType::Text,
        "varchar" | "character varying" => ColumnType::Varchar(length),
        n if n.starts_with("varchar(") || n.starts_with("character varying(") => {
            ColumnType::Varchar(length)
        }
        "bpchar" | "character" => ColumnType::Bpchar(length),
        n if n.starts_with("bpchar(") || n.starts_with("character(") => ColumnType::Bpchar(length),
        "int2" | "smallint" => ColumnType::Int2,
        "int4" | "integer" => ColumnType::Int4,
        "int8" | "bigint" => ColumnType::Int8,
        "uuid" => ColumnType::Uuid,
        "date" => ColumnType::Date,
        "timestamp" | "timestamp without time zone" => ColumnType::Timestamp,
        n if n.starts_with("timestamp(") && n.ends_with("without time zone") => {
            ColumnType::Timestamp
        }
        "timestamptz" | "timestamp with time zone" => ColumnType::Timestamptz,
        n if n.starts_with("timestamp(") && n.ends_with("with time zone") => {
            ColumnType::Timestamptz
        }
        "bool" | "boolean" => ColumnType::Bool,
        "numeric" => ColumnType::Numeric,
        n if n.starts_with("numeric(") => ColumnType::Numeric,
        "bytea" => ColumnType::Bytea,
        "json" => ColumnType::Json,
        "jsonb" => ColumnType::Jsonb,
        _ => ColumnType::Other(typname.into()),
    }
}
#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    #[test]
    fn live_types_use_oid_identity_and_keep_unsupported_semantics() {
        assert_eq!(
            map_pg_column_type(25, "pg_catalog.text", 'b', None, -1),
            ColumnType::Text
        );
        assert_eq!(
            map_pg_column_type(1043, "pg_catalog.varchar(20)", 'b', None, 24),
            ColumnType::Varchar(Some(20))
        );
        for name in ["citext", "other_schema.citext", "text"] {
            assert_eq!(
                map_pg_column_type(50_000, name, 'b', None, -1),
                ColumnType::Other(name.into())
            );
        }
        assert_eq!(
            map_pg_column_type(50_001, "email_domain", 'd', None, -1),
            ColumnType::Other("email_domain".into())
        );
        assert_eq!(
            map_pg_column_type(1009, "text[]", 'b', Some((25, "pg_catalog.text", 'b')), -1),
            ColumnType::Array(Box::new(ColumnType::Text))
        );
        assert_eq!(
            map_pg_column_type(50_002, "citext[]", 'b', Some((50_000, "citext", 'b')), -1),
            ColumnType::Array(Box::new(ColumnType::Other("citext".into())))
        );
    }
    /// Generic generated-column schema as the PostgreSQL loader records it,
    /// with reads taken from catalog dependency rows.
    type TestColumn<'a> = (&'a str, ColumnType, Option<&'a str>);
    type TestTable<'a> = (&'a str, u32, &'a [TestColumn<'a>], &'a [(&'a str, &'a str)]);
    pub(crate) fn generated_snapshot() -> Snapshot {
        let tables: [TestTable; 3] = [
            (
                "coupons",
                501,
                &[
                    ("id", ColumnType::Int8, None),
                    ("code", ColumnType::Text, None),
                    ("code_lower", ColumnType::Text, Some("lower(code)")),
                ],
                &[("code_lower", "code")],
            ),
            (
                "events",
                502,
                &[
                    ("id", ColumnType::Int8, None),
                    ("payload", ColumnType::Jsonb, None),
                    ("kind", ColumnType::Text, Some("(payload ->> 'kind'::text)")),
                ],
                &[("kind", "payload")],
            ),
            (
                "people",
                503,
                &[
                    ("id", ColumnType::Int8, None),
                    ("first_name", ColumnType::Text, None),
                    ("last_name", ColumnType::Text, None),
                    (
                        "full_name",
                        ColumnType::Text,
                        Some("((first_name || ' '::text) || last_name)"),
                    ),
                ],
                &[("full_name", "first_name"), ("full_name", "last_name")],
            ),
        ];
        let mut relations = vec![];
        let mut dependents = vec![];
        let mut ids = std::collections::BTreeMap::new();
        for (table, oid, columns, rows) in tables {
            let columns: Vec<Column> = columns
                .iter()
                .map(|(name, ty, generated)| Column {
                    name: (*name).into(),
                    ty: ty.clone(),
                    nullable: true,
                    generated: generated.map(Into::into),
                    default: None,
                })
                .collect();
            for (attnum, column) in (1i16..).zip(&columns) {
                ids.insert(
                    ColumnRef {
                        schema: "public".into(),
                        table: table.into(),
                        column: column.name.clone(),
                    },
                    ColumnId::Pg {
                        relation_oid: oid,
                        attnum,
                    },
                );
            }
            let rows: Vec<_> = rows
                .iter()
                .map(|(g, r)| ((*g).to_owned(), (*r).to_owned()))
                .collect();
            dependents.extend(generated_dependents("public", table, &columns, &rows));
            relations.push(Relation {
                schema: "public".into(),
                name: table.into(),
                kind: RelationKind::Table,
                columns,
                view_definition: None,
                primary_key: vec!["id".into()],
            });
        }
        Snapshot::new(relations, dependents, vec!["public".into()], 0).with_column_ids(ids)
    }
    fn column(name: &str, generated: Option<&str>) -> Column {
        Column {
            name: name.into(),
            ty: ColumnType::Text,
            nullable: true,
            generated: generated.map(Into::into),
            default: None,
        }
    }
    #[test]
    fn generated_reads_follow_catalog_dependencies() {
        let columns = [
            column("code", None),
            column("code_lower", Some("lower(code)")),
            column("first_name", None),
            column("last_name", None),
            column("full_name", Some("((first_name || ' '::text) || last_name)")),
            column("constant", Some("1")),
        ];
        let rows: Vec<_> = [
            ("code_lower", "code"),
            ("full_name", "first_name"),
            ("full_name", "last_name"),
            ("full_name", "full_name"),
        ]
        .into_iter()
        .map(|(g, r)| (g.to_owned(), r.to_owned()))
        .collect();
        let found = generated_dependents("public", "people", &columns, &rows);
        let reads = |name: &str| {
            found
                .iter()
                .find(|d| d.name == format!("public.people.{name}"))
                .unwrap()
                .reads
                .iter()
                .map(|c| c.column.as_str())
                .collect::<Vec<_>>()
        };
        assert_eq!(found.len(), 3);
        assert!(found.iter().all(|d| d.kind == DependentKind::GeneratedColumn));
        assert_eq!(reads("code_lower"), ["code"]);
        assert_eq!(reads("full_name"), ["first_name", "last_name"]);
        assert!(reads("constant").is_empty());
        assert!(found[0].reads.iter().all(|c| c.schema == "public" && c.table == "people"));
        for part in ["pg_catalog.pg_depend", "attgenerated", "refobjsubid=0", "a.attnum<>g.attnum"] {
            assert!(GENERATED_READS.contains(part), "{part}");
        }
    }
    fn constraint(name: &str, kind: &str, table: &str, columns: &[&str]) -> ConstraintRow {
        ConstraintRow {
            name: name.into(),
            kind: kind.into(),
            schema: "public".into(),
            table: table.into(),
            columns: columns.iter().map(|c| (*c).to_owned()).collect(),
            referenced: None,
            referenced_columns: vec![],
            inexact: false,
            depends: vec![],
            nulls_not_distinct: (kind != "f" && kind != "c").then_some(false),
        }
    }
    #[test]
    fn constraint_rows_map_every_kind_and_side() {
        let all: Vec<String> = ["id", "secret", "owner", "note"].map(str::to_owned).into();
        let mut lower = constraint("api_keys_lower", "i", "api_keys", &[]);
        lower.inexact = true;
        lower.depends = vec!["secret".into()];
        let mut opaque = constraint("api_keys_opaque", "i", "api_keys", &[]);
        opaque.inexact = true;
        let mut partial = constraint("api_keys_partial", "i", "api_keys", &["owner"]);
        partial.inexact = true;
        partial.depends = vec!["note".into(), "owner".into()];
        let mut child = constraint("grants_key_fkey", "f", "grants", &["key_id"]);
        child.referenced = Some(("public".into(), "api_keys".into()));
        child.referenced_columns = vec!["id".into()];
        let mut own = constraint("api_keys_parent_fkey", "f", "api_keys", &["owner"]);
        own.referenced = Some(("other".into(), "owners".into()));
        own.referenced_columns = vec!["name".into()];
        let rows = [
            constraint("api_keys_pkey", "p", "api_keys", &["id"]),
            constraint("api_keys_owner_note_key", "u", "api_keys", &["owner", "note"]),
            constraint("api_keys_note_check", "c", "api_keys", &["note"]),
            constraint("api_keys_excl", "x", "api_keys", &["owner", "note"]),
            lower, opaque, partial, child, own,
        ];
        let found = pg_coverage("public", "api_keys", &all, &rows).unwrap();
        let summary: Vec<_> = found
            .iter()
            .map(|c| (c.name.as_str(), c.kind, c.columns.join(","), c.inexact, c.other.iter().map(|o| format!("{}.{}.{}", o.schema, o.table, o.column)).collect::<Vec<_>>()))
            .collect();
        assert_eq!(summary, [
            ("api_keys_pkey", ConstraintKind::PrimaryKey, "id".to_owned(), false, vec![]),
            ("api_keys_owner_note_key", ConstraintKind::Unique, "owner,note".to_owned(), false, vec![]),
            ("api_keys_note_check", ConstraintKind::Check, "note".to_owned(), false, vec![]),
            ("api_keys_excl", ConstraintKind::Exclusion, "owner,note".to_owned(), false, vec![]),
            ("api_keys_lower", ConstraintKind::Unique, "secret".to_owned(), true, vec![]),
            ("api_keys_opaque", ConstraintKind::Unique, "id,secret,owner,note".to_owned(), true, vec![]),
            ("api_keys_partial", ConstraintKind::Unique, "owner,note".to_owned(), true, vec![]),
            ("grants_key_fkey", ConstraintKind::FkReferenced, "id".to_owned(), false, vec!["public.grants.key_id".to_owned()]),
            ("api_keys_parent_fkey", ConstraintKind::FkReferencing, "owner".to_owned(), false, vec!["other.owners.name".to_owned()]),
        ]);
        // conkey and confkey are read in key order, so both sides are paired.
        assert!(found.iter().filter(|c| c.kind.is_foreign_key()).all(|c| c.paired));
        assert!(found.iter().filter(|c| !c.kind.is_foreign_key()).all(|c| !c.paired));
        let mut unknown = constraint("trigger", "t", "api_keys", &["id"]);
        assert_eq!(pg_coverage("public", "api_keys", &all, &[unknown.clone()]).unwrap_err().code, NyCode::SchemaStale);
        unknown.kind = "f".into();
        assert_eq!(pg_coverage("public", "api_keys", &all, &[unknown]).unwrap_err().code, NyCode::SchemaStale);
        for part in ["pg_catalog.pg_constraint", "contype IN ('p','u','f','c','x')", "c.confrelid=$1", "i.indisunique", "indpred", "indexprs", "refobjsubid=0"] {
            assert!(CONSTRAINTS.contains(part), "{part}");
            assert!(CONSTRAINTS_PRE15.contains(part), "{part}");
        }
    }
    #[test]
    fn nulls_not_distinct_maps_to_null_equal_and_fails_closed() {
        let all: Vec<String> = ["id", "secret"].map(str::to_owned).into();
        let mut rows = vec![];
        for (name, kind, flag) in [
            ("distinct_key", "u", Some(false)),
            ("not_distinct_key", "u", Some(true)),
            ("unreadable_key", "u", None),
            ("distinct_index", "i", Some(false)),
            ("not_distinct_index", "i", Some(true)),
            ("unreadable_index", "i", None),
            ("pkey", "p", Some(true)),
            ("check", "c", None),
            ("excl", "x", Some(true)),
        ] {
            let mut row = constraint(name, kind, "api_keys", &["secret"]);
            row.nulls_not_distinct = flag;
            rows.push(row);
        }
        let found = pg_coverage("public", "api_keys", &all, &rows).unwrap();
        let equal: Vec<_> = found.iter().filter(|c| c.nulls_equal).map(|c| c.name.as_str()).collect();
        assert_eq!(equal, ["not_distinct_key", "unreadable_key", "not_distinct_index", "unreadable_index"]);
        // Both arms of the query read the flag, from the backing index only.
        assert_eq!(CONSTRAINTS.matches("i.indnullsnotdistinct").count(), 2);
        assert!(!CONSTRAINTS_PRE15.contains("indnullsnotdistinct"));
        assert_eq!(CONSTRAINTS_PRE15.matches(",false FROM").count(), 2);
        assert!(HAS_NULLS_NOT_DISTINCT.contains("attname='indnullsnotdistinct'"));
    }
    #[test]
    fn loader_maps_enum_array() {
        assert_eq!(
            map_pg_type_with_element("mood[]", 'b', Some("mood"), Some('e'), -1),
            ColumnType::Array(Box::new(ColumnType::Enum("mood".into())))
        );
    }
    #[test]
    fn maps_all_type_branches() {
        for (n, t) in [
            ("text", ColumnType::Text),
            ("varchar", ColumnType::Varchar(None)),
            ("bpchar", ColumnType::Bpchar(None)),
            ("int2", ColumnType::Int2),
            ("int4", ColumnType::Int4),
            ("int8", ColumnType::Int8),
            ("uuid", ColumnType::Uuid),
            ("date", ColumnType::Date),
            ("timestamp", ColumnType::Timestamp),
            ("timestamp without time zone", ColumnType::Timestamp),
            ("timestamptz", ColumnType::Timestamptz),
            ("bool", ColumnType::Bool),
            ("numeric", ColumnType::Numeric),
            ("bytea", ColumnType::Bytea),
            ("json", ColumnType::Json),
            ("jsonb", ColumnType::Jsonb),
            ("smallint", ColumnType::Int2),
            ("integer", ColumnType::Int4),
            ("bigint", ColumnType::Int8),
            ("boolean", ColumnType::Bool),
            ("timestamp with time zone", ColumnType::Timestamptz),
            ("timestamp(3) without time zone", ColumnType::Timestamp),
            ("timestamp(3) with time zone", ColumnType::Timestamptz),
            ("numeric(10,2)", ColumnType::Numeric),
        ] {
            assert_eq!(map_pg_type(n, 'b', None, -1), t);
        }
        for n in [
            "varchar",
            "character varying",
            "varchar(12)",
            "character varying(12)",
        ] {
            assert_eq!(map_pg_type(n, 'b', None, 16), ColumnType::Varchar(Some(12)));
        }
        for n in ["bpchar", "character", "bpchar(12)", "character(12)"] {
            assert_eq!(map_pg_type(n, 'b', None, 16), ColumnType::Bpchar(Some(12)));
        }
        assert_eq!(
            map_pg_type("mood", 'e', None, -1),
            ColumnType::Enum("mood".into())
        );
        assert_eq!(
            map_pg_type("_int4", 'b', Some("integer"), -1),
            ColumnType::Array(Box::new(ColumnType::Int4))
        );
        assert_eq!(
            map_pg_type("text", 'd', None, -1),
            ColumnType::Other("text".into())
        );
        assert_eq!(
            map_pg_type("unknown", 'b', None, -1),
            ColumnType::Other("unknown".into())
        );
    }
}
