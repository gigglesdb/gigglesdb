//! Assemble constraint coverage from Spanner information-schema rows.
//!
//! GoogleSQL and the PostgreSQL dialect expose the same views (upper- and
//! lower-case names), so both loaders read the same row shapes and share this
//! assembly. Every cell is text.
use super::{
    ColumnRef, ConstraintCoverage, ConstraintKind, Relation, RelationKind,
    spanner_ddl::{DdlDialect, DdlForeignKey},
};
use crate::{
    error::{NyCode, Refusal},
    value::ColumnType,
};
use std::collections::BTreeMap;

type Row = Vec<Option<String>>;
/// Key-column usage of one constraint: table schema, table, ordinal, column.
type KeyColumns = BTreeMap<(String, String), Vec<(String, String, u64, String)>>;

/// Rows read from the Spanner constraint views.
#[derive(Debug, Default, Clone)]
pub(crate) struct SpannerConstraintRows {
    /// Key columns of unique secondary indexes: table schema, table, index,
    /// column, ordinal position, and whether the index is NULL-filtered
    /// (`true`/`YES` or `false`/`NO`; anything else counts as not filtered).
    pub unique_index_columns: Vec<Row>,
    /// TABLE_CONSTRAINTS joined to CHECK_CONSTRAINTS: table schema, table,
    /// constraint schema, constraint name, constraint type, check clause.
    pub constraints: Vec<Row>,
    /// KEY_COLUMN_USAGE: constraint schema, constraint name, table schema,
    /// table, column, ordinal position.
    pub key_columns: Vec<Row>,
    /// CONSTRAINT_COLUMN_USAGE: constraint schema, constraint name, table
    /// schema, table, column.
    pub usage: Vec<Row>,
    /// The database DDL statements and their dialect, when the loader could
    /// read them; they state the column pairing of composite foreign keys.
    pub ddl: Option<(DdlDialect, Vec<String>)>,
}

fn unavailable() -> Refusal {
    Refusal::new(NyCode::SchemaStale, "catalog snapshot unavailable")
}
fn cell(row: &[Option<String>], i: usize) -> Result<&str, Refusal> {
    row.get(i)
        .and_then(Option::as_deref)
        .ok_or_else(unavailable)
}
fn ordinal(row: &[Option<String>], i: usize) -> Result<u64, Refusal> {
    cell(row, i)?.parse().map_err(|_| unavailable())
}
fn find<'a>(relations: &'a [Relation], schema: &str, table: &str) -> Option<&'a Relation> {
    relations
        .iter()
        .find(|r| r.kind == RelationKind::Table && r.schema == schema && r.name == table)
}
/// The stored name of a column of a captured relation; an unknown column fails closed.
fn stored(relation: &Relation, name: &str) -> Result<String, Refusal> {
    relation
        .columns
        .iter()
        .find(|c| c.name == name)
        .or_else(|| {
            relation
                .columns
                .iter()
                .find(|c| c.name.eq_ignore_ascii_case(name))
        })
        .map(|c| c.name.clone())
        .ok_or_else(unavailable)
}
fn every_column(relation: &Relation) -> Vec<String> {
    relation.columns.iter().map(|c| c.name.clone()).collect()
}
fn coverage(
    relation: &Relation,
    kind: ConstraintKind,
    name: &str,
    columns: Vec<String>,
    other: Vec<ColumnRef>,
    inexact: bool,
    nulls_equal: bool,
) -> ConstraintCoverage {
    ConstraintCoverage {
        schema: relation.schema.clone(),
        table: relation.name.clone(),
        kind,
        name: name.into(),
        columns,
        other,
        inexact,
        nulls_equal,
        // Set by the caller for a foreign key whose pairing it can prove.
        paired: false,
    }
}
/// The type family a Spanner foreign key compares within: Spanner refuses a
/// foreign key whose paired columns differ in type (lengths aside). `None`
/// for a type this version does not classify, which may pair with any.
fn family(ty: &ColumnType) -> Option<u8> {
    Some(match ty {
        ColumnType::Text | ColumnType::Varchar(_) | ColumnType::Bpchar(_) => 0,
        ColumnType::Int2 | ColumnType::Int4 | ColumnType::Int8 => 1,
        ColumnType::Bool => 2,
        ColumnType::Bytea => 3,
        ColumnType::Date => 4,
        ColumnType::Timestamp | ColumnType::Timestamptz => 5,
        ColumnType::Numeric => 6,
        ColumnType::Json | ColumnType::Jsonb => 7,
        ColumnType::Uuid => 8,
        ColumnType::Array(_) | ColumnType::Enum(_) | ColumnType::Other(_) => return None,
    })
}
fn column_type<'a>(relation: &'a Relation, name: &str) -> Option<&'a ColumnType> {
    relation
        .columns
        .iter()
        .find(|c| c.name == name)
        .or_else(|| relation.columns.iter().find(|c| c.name.eq_ignore_ascii_case(name)))
        .map(|c| &c.ty)
}
/// The referenced column paired with each referencing column of a composite
/// foreign key, when the column types allow exactly one pairing.
///
/// The information-schema views do not say which referenced column each
/// referencing column is compared with: CONSTRAINT_COLUMN_USAGE has no order,
/// and the Spanner emulator reports POSITION_IN_UNIQUE_CONSTRAINT equal to
/// ORDINAL_POSITION even when the referenced columns are listed in another
/// order than the referenced key, so it cannot be trusted. Spanner does
/// require each pair to have the same type, so a pairing is proven when it is
/// the only one under which every pair's types match; otherwise the key stays
/// unpaired. Returns the referenced columns in referencing-column order.
fn type_pairing(
    relations: &[Relation],
    child: &Relation,
    columns: &[String],
    parent: &[ColumnRef],
) -> Option<Vec<ColumnRef>> {
    let mut parent: Vec<ColumnRef> = parent.to_vec();
    parent.sort();
    parent.dedup();
    if columns.len() < 2 || columns.len() != parent.len() || columns.len() > 8 {
        return None;
    }
    let first = &parent[0];
    if parent.iter().any(|c| c.schema != first.schema || c.table != first.table) {
        return None;
    }
    let parent_relation = find(relations, &first.schema, &first.table)?;
    let families = |relation: &Relation, names: &mut dyn Iterator<Item = &String>| {
        names
            .map(|name| column_type(relation, name).map(family))
            .collect::<Option<Vec<_>>>()
    };
    let child_families = families(child, &mut columns.iter())?;
    let parent_families = families(parent_relation, &mut parent.iter().map(|c| &c.column))?;
    let compatible = |a: Option<u8>, b: Option<u8>| a.is_none() || b.is_none() || a == b;
    // Count type-consistent bijections, stopping at a second one.
    fn search(
        at: usize,
        used: &mut Vec<bool>,
        current: &mut Vec<usize>,
        found: &mut Vec<Vec<usize>>,
        ok: &dyn Fn(usize, usize) -> bool,
    ) {
        if found.len() > 1 {
            return;
        }
        if at == used.len() {
            found.push(current.clone());
            return;
        }
        for j in 0..used.len() {
            if !used[j] && ok(at, j) {
                used[j] = true;
                current.push(j);
                search(at + 1, used, current, found, ok);
                current.pop();
                used[j] = false;
            }
        }
    }
    let mut found = vec![];
    search(
        0,
        &mut vec![false; columns.len()],
        &mut vec![],
        &mut found,
        &|i, j| compatible(child_families[i], parent_families[j]),
    );
    match found.as_slice() {
        [only] => Some(only.iter().map(|&j| parent[j].clone()).collect()),
        _ => None,
    }
}
/// A foreign key as the information schema lists it: referencing schema,
/// table, referencing columns and referenced columns.
struct CatalogForeignKey {
    schema: String,
    table: String,
    columns: Vec<String>,
    parent: Vec<ColumnRef>,
}
/// Foreign-key clauses read from the database DDL, with the information-schema
/// foreign keys an unnamed clause may be matched against.
struct DdlKeys {
    dialect: DdlDialect,
    keys: Vec<DdlForeignKey>,
    catalog: Vec<CatalogForeignKey>,
}
impl DdlKeys {
    /// Whether `names` holds exactly the names of `stored`, once each.
    fn same_set(&self, names: &[String], stored: &[String]) -> bool {
        names.len() == stored.len()
            && names.iter().enumerate().all(|(i, a)| {
                names[..i].iter().all(|b| !self.dialect.same(a, b))
                    && stored.iter().filter(|s| self.dialect.same(a, s)).count() == 1
            })
    }
    fn same_table(&self, schema: &str, table: &str, other_schema: &str, other_table: &str) -> bool {
        self.dialect.same(schema, other_schema) && self.dialect.same(table, other_table)
    }
    /// Whether a DDL clause names the same tables and column sets as an
    /// information-schema foreign key (whose referenced columns must be
    /// deduplicated and all in one table).
    fn fits(&self, key: &DdlForeignKey, schema: &str, table: &str, columns: &[String], parent: &[ColumnRef]) -> bool {
        let Some(first) = parent.first() else {
            return false;
        };
        let parent_columns: Vec<String> = parent.iter().map(|c| c.column.clone()).collect();
        parent.iter().all(|c| c.schema == first.schema && c.table == first.table)
            && self.same_table(&key.schema, &key.table, schema, table)
            && self.same_table(&key.parent_schema, &key.parent_table, &first.schema, &first.table)
            && self.same_set(&key.columns, columns)
            && self.same_set(&key.parent_columns, &parent_columns)
    }
}
fn deduplicated(parent: &[ColumnRef]) -> Vec<ColumnRef> {
    let mut parent = parent.to_vec();
    parent.sort();
    parent.dedup();
    parent
}
/// The referenced column paired with each referencing column of a foreign
/// key, read from the database DDL.
///
/// The clause is found by constraint name (which must appear at most once in
/// the DDL, on the same referencing table), or, for an unnamed clause, when it
/// is the only clause and the key the only information-schema foreign key with
/// the same tables and column sets. It is accepted only when its column lists
/// are exactly the information-schema columns on both sides and every pair's
/// column types may be compared; columns are never paired by name. Returns the
/// referenced columns in referencing-column order.
fn ddl_pairing(
    ddl: &DdlKeys,
    relations: &[Relation],
    child: &Relation,
    name: &str,
    columns: &[String],
    parent: &[ColumnRef],
) -> Option<Vec<ColumnRef>> {
    let parent = deduplicated(parent);
    let named: Vec<&DdlForeignKey> = ddl
        .keys
        .iter()
        .filter(|k| k.name.as_deref().is_some_and(|n| ddl.dialect.same(n, name)))
        .collect();
    let key = match named.as_slice() {
        [key] => *key,
        [] => {
            let fitting: Vec<&DdlForeignKey> = ddl
                .keys
                .iter()
                .filter(|k| ddl.fits(k, &child.schema, &child.name, columns, &parent))
                .collect();
            let [key] = fitting.as_slice() else {
                return None;
            };
            let catalog = ddl
                .catalog
                .iter()
                .filter(|c| ddl.fits(key, &c.schema, &c.table, &c.columns, &deduplicated(&c.parent)))
                .count();
            if key.name.is_some() || catalog != 1 {
                return None;
            }
            *key
        }
        _ => return None,
    };
    if !ddl.fits(key, &child.schema, &child.name, columns, &parent) {
        return None;
    }
    let parent_relation = find(relations, &parent[0].schema, &parent[0].table)?;
    columns
        .iter()
        .map(|column| {
            let at = key.columns.iter().position(|c| ddl.dialect.same(c, column))?;
            let referenced = parent
                .iter()
                .find(|p| ddl.dialect.same(&p.column, &key.parent_columns[at]))?;
            let a = column_type(child, column).map(family)?;
            let b = column_type(parent_relation, &referenced.column).map(family)?;
            (a.is_none() || b.is_none() || a == b).then(|| referenced.clone())
        })
        .collect()
}
/// Whether an index row says the index is NULL-filtered. GoogleSQL reports a
/// BOOL, the PostgreSQL dialect `YES`/`NO`; a missing or unknown value fails
/// closed as not filtered (NULLs compare equal).
fn null_filtered(row: &[Option<String>]) -> bool {
    matches!(
        row.get(5).and_then(Option::as_deref),
        Some("true" | "TRUE" | "YES" | "yes")
    )
}
/// Whether a check clause only tests one column for NULL. Spanner lists each
/// NOT NULL column as such a CHECK constraint; it reveals nothing beyond
/// NULL-ness, which is accepted.
pub(crate) fn is_not_null_check(clause: &str) -> bool {
    let mut text = clause.trim();
    while let Some(inner) = text.strip_prefix('(').and_then(|t| t.strip_suffix(')')) {
        text = inner.trim();
    }
    let upper = text.to_ascii_uppercase();
    let Some(subject) = upper.strip_suffix("IS NOT NULL") else {
        return false;
    };
    let subject = subject.trim_end();
    if subject.len() == upper.len() - "IS NOT NULL".len() {
        // No whitespace between the identifier and IS.
        return false;
    }
    let subject = subject
        .strip_prefix('`')
        .and_then(|s| s.strip_suffix('`'))
        .or_else(|| subject.strip_prefix('"').and_then(|s| s.strip_suffix('"')))
        .unwrap_or(subject);
    !subject.is_empty() && subject.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Build constraint coverage for the captured relations. Rows for relations
/// outside the snapshot are skipped; a malformed row fails closed.
pub(crate) fn spanner_coverage(
    relations: &[Relation],
    rows: &SpannerConstraintRows,
) -> Result<Vec<ConstraintCoverage>, Refusal> {
    let mut out = vec![];
    for relation in relations.iter().filter(|r| r.kind == RelationKind::Table) {
        if !relation.primary_key.is_empty() {
            // A Spanner key column may be nullable, and NULL is a key value;
            // an unknown key column fails closed as nullable.
            let nullable = relation.primary_key.iter().any(|key| {
                relation
                    .columns
                    .iter()
                    .find(|c| c.name == *key)
                    .is_none_or(|c| c.nullable)
            });
            out.push(coverage(
                relation,
                ConstraintKind::PrimaryKey,
                "PRIMARY_KEY",
                relation.primary_key.clone(),
                vec![],
                false,
                nullable,
            ));
        }
    }
    type Index = (Vec<(u64, String)>, bool);
    let mut indexes: BTreeMap<(String, String, String), Index> = BTreeMap::new();
    for row in &rows.unique_index_columns {
        let key = (
            cell(row, 0)?.to_owned(),
            cell(row, 1)?.to_owned(),
            cell(row, 2)?.to_owned(),
        );
        let entry = (ordinal(row, 4)?, cell(row, 3)?.to_owned());
        let (columns, nulls_equal) = indexes.entry(key).or_insert((vec![], false));
        columns.push(entry);
        *nulls_equal |= !null_filtered(row);
    }
    for ((schema, table, index), (mut columns, nulls_equal)) in indexes {
        let Some(relation) = find(relations, &schema, &table) else {
            continue;
        };
        columns.sort();
        let columns = columns
            .iter()
            .map(|(_, name)| stored(relation, name))
            .collect::<Result<Vec<_>, _>>()?;
        out.push(coverage(relation, ConstraintKind::Unique, &index, columns, vec![], false, nulls_equal));
    }
    let mut keys: KeyColumns = BTreeMap::new();
    for row in &rows.key_columns {
        keys.entry((cell(row, 0)?.to_owned(), cell(row, 1)?.to_owned()))
            .or_default()
            .push((
                cell(row, 2)?.to_owned(),
                cell(row, 3)?.to_owned(),
                ordinal(row, 5)?,
                cell(row, 4)?.to_owned(),
            ));
    }
    for columns in keys.values_mut() {
        columns.sort_by_key(|(_, _, position, _)| *position);
    }
    let mut usage: BTreeMap<(String, String), Vec<ColumnRef>> = BTreeMap::new();
    for row in &rows.usage {
        usage
            .entry((cell(row, 0)?.to_owned(), cell(row, 1)?.to_owned()))
            .or_default()
            .push(ColumnRef {
                schema: cell(row, 2)?.to_owned(),
                table: cell(row, 3)?.to_owned(),
                column: cell(row, 4)?.to_owned(),
            });
    }
    let ddl = rows.ddl.as_ref().map(|(dialect, statements)| DdlKeys {
        dialect: *dialect,
        keys: super::spanner_ddl::foreign_keys(statements, *dialect),
        catalog: rows
            .constraints
            .iter()
            .filter(|row| matches!(row.get(4).and_then(Option::as_deref), Some("FOREIGN KEY")))
            .filter_map(|row| {
                let key = (cell(row, 2).ok()?.to_owned(), cell(row, 3).ok()?.to_owned());
                let (schema, table) = (cell(row, 0).ok()?, cell(row, 1).ok()?);
                Some(CatalogForeignKey {
                    schema: schema.to_owned(),
                    table: table.to_owned(),
                    columns: keys
                        .get(&key)
                        .into_iter()
                        .flatten()
                        .filter(|(s, t, _, _)| s == schema && t == table)
                        .map(|(_, _, _, c)| c.clone())
                        .collect(),
                    parent: usage.get(&key).cloned().unwrap_or_default(),
                })
            })
            .collect(),
    });
    for row in &rows.constraints {
        let Some(relation) = find(relations, cell(row, 0)?, cell(row, 1)?) else {
            continue;
        };
        let key = (cell(row, 2)?.to_owned(), cell(row, 3)?.to_owned());
        let name = key.1.as_str();
        let clause = row.get(5).ok_or_else(unavailable)?.as_deref();
        let own_keys = |relation: &Relation| -> Result<Vec<String>, Refusal> {
            keys.get(&key)
                .into_iter()
                .flatten()
                .filter(|(s, t, _, _)| *s == relation.schema && *t == relation.name)
                .map(|(_, _, _, c)| stored(relation, c))
                .collect()
        };
        let own_usage = |relation: &Relation| -> Result<Vec<String>, Refusal> {
            usage
                .get(&key)
                .into_iter()
                .flatten()
                .filter(|c| c.schema == relation.schema && c.table == relation.name)
                .map(|c| stored(relation, &c.column))
                .collect()
        };
        // Unresolved columns cover the whole table.
        let or_all = |columns: Vec<String>| {
            if columns.is_empty() {
                (every_column(relation), true)
            } else {
                (columns, false)
            }
        };
        match cell(row, 4)? {
            "PRIMARY KEY" | "PLACEMENT KEY" => {}
            "UNIQUE" => {
                let mut columns = own_keys(relation)?;
                if columns.is_empty() {
                    columns = own_usage(relation)?;
                }
                let (columns, inexact) = or_all(columns);
                // Whether a UNIQUE constraint filters NULLs is not recorded.
                out.push(coverage(relation, ConstraintKind::Unique, name, columns, vec![], inexact, true));
            }
            "CHECK" if clause.is_some_and(is_not_null_check) => {}
            "FOREIGN KEY" => {
                let (columns, inexact) = or_all(own_keys(relation)?);
                let mut parent: Vec<ColumnRef> = usage.get(&key).cloned().unwrap_or_default();
                // The DDL states the pairing; without it, column types may prove it.
                let pairing = if inexact {
                    None
                } else {
                    ddl.as_ref()
                        .and_then(|ddl| ddl_pairing(ddl, relations, relation, name, &columns, &parent))
                        .or_else(|| type_pairing(relations, relation, &columns, &parent))
                };
                if let Some(paired) = &pairing {
                    parent = paired.clone();
                }
                let child: Vec<ColumnRef> = columns
                    .iter()
                    .map(|column| ColumnRef {
                        schema: relation.schema.clone(),
                        table: relation.name.clone(),
                        column: column.clone(),
                    })
                    .collect();
                let mut parents: BTreeMap<(String, String), Vec<String>> = BTreeMap::new();
                for column in &parent {
                    parents
                        .entry((column.schema.clone(), column.table.clone()))
                        .or_default()
                        .push(column.column.clone());
                }
                for ((schema, table), columns) in parents {
                    if let Some(parent_relation) = find(relations, &schema, &table) {
                        let columns = columns
                            .iter()
                            .map(|c| stored(parent_relation, c))
                            .collect::<Result<Vec<_>, _>>()?;
                        let mut referenced = coverage(
                            parent_relation,
                            ConstraintKind::FkReferenced,
                            name,
                            columns,
                            child.clone(),
                            inexact,
                            false,
                        );
                        referenced.paired = pairing.is_some();
                        out.push(referenced);
                    }
                }
                let mut referencing = coverage(
                    relation,
                    ConstraintKind::FkReferencing,
                    name,
                    columns,
                    parent,
                    inexact,
                    false,
                );
                referencing.paired = pairing.is_some();
                out.push(referencing);
            }
            // A check over named columns, or any constraint kind this
            // version does not know, covers the columns it names or the table.
            _ => {
                let (columns, inexact) = or_all(own_usage(relation)?);
                out.push(coverage(relation, ConstraintKind::Check, name, columns, vec![], inexact, false));
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{schema::Column, value::ColumnType};
    fn relation(name: &str, columns: &[&str], key: &[&str]) -> Relation {
        Relation {
            schema: "".into(),
            name: name.into(),
            kind: RelationKind::Table,
            columns: columns
                .iter()
                .map(|c| Column {
                    name: (*c).into(),
                    ty: ColumnType::Text,
                    nullable: true,
                    generated: None,
                    default: None,
                })
                .collect(),
            view_definition: None,
            primary_key: key.iter().map(|k| (*k).into()).collect(),
        }
    }
    fn row(cells: &[&str]) -> Row {
        cells
            .iter()
            .map(|c| (*c != "NULL").then(|| (*c).to_owned()))
            .collect()
    }
    fn find_kind<'a>(
        all: &'a [ConstraintCoverage],
        table: &str,
        kind: ConstraintKind,
    ) -> Vec<&'a ConstraintCoverage> {
        all.iter().filter(|c| c.table == table && c.kind == kind).collect()
    }
    #[test]
    fn not_null_checks_are_recognized_exactly() {
        for clause in ["code IS NOT NULL", "(`Code` IS NOT NULL)", "\"code\" is not null", " ( code  IS NOT NULL ) "] {
            assert!(is_not_null_check(clause), "{clause}");
        }
        for clause in ["code > 0", "LOWER(code) IS NOT NULL", "a = b OR c IS NOT NULL", "IS NOT NULL", "codeIS NOT NULL"] {
            assert!(!is_not_null_check(clause), "{clause}");
        }
    }
    #[test]
    fn maps_keys_unique_indexes_foreign_keys_and_checks() {
        let relations = vec![
            relation("api_keys", &["id", "secret", "owner"], &["id"]),
            relation("coupons", &["id", "code", "amount"], &["id"]),
            relation("grants", &["id", "key_id", "code"], &["id"]),
        ];
        let rows = SpannerConstraintRows {
            unique_index_columns: vec![
                row(&["", "api_keys", "by_secret_owner", "owner", "2"]),
                row(&["", "api_keys", "by_secret_owner", "secret", "1"]),
                row(&["", "missing", "ignored", "x", "1"]),
            ],
            constraints: vec![
                row(&["", "grants", "", "fk_key", "FOREIGN KEY", "NULL"]),
                row(&["", "coupons", "", "ck_amount", "CHECK", "amount > 0"]),
                row(&["", "coupons", "", "CK_IS_NOT_NULL_coupons_code", "CHECK", "code IS NOT NULL"]),
                row(&["", "coupons", "", "ck_opaque", "CHECK", "TRUE"]),
                row(&["", "coupons", "", "PK_coupons", "PRIMARY KEY", "NULL"]),
                row(&["", "coupons", "", "uq_code", "UNIQUE", "NULL"]),
                row(&["", "coupons", "", "future", "SOMETHING NEW", "NULL"]),
            ],
            key_columns: vec![
                row(&["", "fk_key", "", "grants", "key_id", "1"]),
                row(&["", "uq_code", "", "coupons", "CODE", "1"]),
            ],
            usage: vec![
                row(&["", "fk_key", "", "api_keys", "id", "NULL"]),
                row(&["", "ck_amount", "", "coupons", "amount"]),
            ],
            ddl: None,
        };
        let all = spanner_coverage(&relations, &rows).unwrap();
        assert_eq!(find_kind(&all, "api_keys", ConstraintKind::PrimaryKey)[0].columns, ["id"]);
        let unique = find_kind(&all, "api_keys", ConstraintKind::Unique);
        assert_eq!(unique.len(), 1);
        assert_eq!(unique[0].columns, ["secret", "owner"]);
        assert_eq!(unique[0].name, "by_secret_owner");
        let child = find_kind(&all, "grants", ConstraintKind::FkReferencing);
        assert_eq!(child[0].columns, ["key_id"]);
        assert_eq!(child[0].other.iter().map(|c| c.column.as_str()).collect::<Vec<_>>(), ["id"]);
        let parent = find_kind(&all, "api_keys", ConstraintKind::FkReferenced);
        assert_eq!(parent[0].columns, ["id"]);
        assert_eq!(parent[0].other[0].table, "grants");
        let checks = find_kind(&all, "coupons", ConstraintKind::Check);
        assert_eq!(checks.len(), 3, "{checks:?}");
        assert!(checks.iter().any(|c| c.name == "ck_amount" && c.columns == ["amount"] && !c.inexact));
        assert!(checks.iter().any(|c| c.name == "ck_opaque" && c.inexact && c.columns.len() == 3));
        assert!(checks.iter().any(|c| c.name == "future" && c.inexact));
        let unique = find_kind(&all, "coupons", ConstraintKind::Unique);
        assert_eq!(unique[0].columns, ["code"], "stored case is used");
        assert_eq!(find_kind(&all, "coupons", ConstraintKind::PrimaryKey).len(), 1);
    }
    fn typed(name: &str, columns: &[(&str, ColumnType)], key: &[&str]) -> Relation {
        let mut r = relation(name, &columns.iter().map(|(c, _)| *c).collect::<Vec<_>>(), key);
        for (column, (_, ty)) in r.columns.iter_mut().zip(columns) {
            column.ty = ty.clone();
        }
        r
    }
    /// Rows as the emulator returns them for FOREIGN KEY (holder, account_ref)
    /// REFERENCES seats (email, account_id) over PRIMARY KEY (account_id,
    /// email): referencing columns in key order, referenced columns unordered.
    fn composite_rows() -> SpannerConstraintRows {
        SpannerConstraintRows {
            constraints: vec![row(&["", "invites", "", "invites_seat_fkey", "FOREIGN KEY", "NULL"])],
            key_columns: vec![
                row(&["", "invites_seat_fkey", "", "invites", "account_ref", "2"]),
                row(&["", "invites_seat_fkey", "", "invites", "holder", "1"]),
            ],
            usage: vec![
                row(&["", "invites_seat_fkey", "", "seats", "account_id"]),
                row(&["", "invites_seat_fkey", "", "seats", "email"]),
            ],
            ..Default::default()
        }
    }
    fn pairs(all: &[ConstraintCoverage], table: &str, kind: ConstraintKind) -> (bool, Vec<(String, String)>) {
        let c = find_kind(all, table, kind)[0];
        (c.paired, c.columns.iter().cloned().zip(c.other.iter().map(|o| o.column.clone())).collect())
    }
    #[test]
    fn composite_foreign_keys_pair_only_when_column_types_prove_it() {
        let own = |a: &str, b: &str| (a.to_owned(), b.to_owned());
        // email is text and account_id an integer on both sides: one pairing.
        let relations = vec![
            typed("seats", &[("account_id", ColumnType::Int8), ("email", ColumnType::Text)], &["account_id", "email"]),
            typed("invites", &[("id", ColumnType::Int8), ("holder", ColumnType::Varchar(Some(256))), ("account_ref", ColumnType::Int8)], &["id"]),
        ];
        let all = spanner_coverage(&relations, &composite_rows()).unwrap();
        assert_eq!(
            pairs(&all, "invites", ConstraintKind::FkReferencing),
            (true, vec![own("holder", "email"), own("account_ref", "account_id")])
        );
        assert_eq!(
            pairs(&all, "seats", ConstraintKind::FkReferenced),
            (true, vec![own("email", "holder"), own("account_id", "account_ref")])
        );
        // The pairing survives the snapshot, which keeps a paired key's order.
        let snapshot = crate::schema::Snapshot::new(relations, vec![], vec![], 0).with_constraints(all);
        assert_eq!(
            pairs(&snapshot.constraints, "invites", ConstraintKind::FkReferencing),
            (true, vec![own("holder", "email"), own("account_ref", "account_id")])
        );
        // A type this version cannot classify pairs with any type, so one
        // classified pair can still force the pairing.
        let relations = vec![
            typed("seats", &[("account_id", ColumnType::Int8), ("email", ColumnType::Text)], &["account_id", "email"]),
            typed("invites", &[("id", ColumnType::Int8), ("holder", ColumnType::Other("FLOAT32".into())), ("account_ref", ColumnType::Int8)], &["id"]),
        ];
        let all = spanner_coverage(&relations, &composite_rows()).unwrap();
        assert_eq!(
            pairs(&all, "invites", ConstraintKind::FkReferencing),
            (true, vec![own("holder", "email"), own("account_ref", "account_id")])
        );
        // Two columns of one type, or unclassified types on one side, allow
        // more than one pairing: the key stays unpaired.
        for (holder, account_ref) in [
            (ColumnType::Text, ColumnType::Text),
            (ColumnType::Other("FLOAT32".into()), ColumnType::Array(Box::new(ColumnType::Int8))),
        ] {
            let relations = vec![
                typed("seats", &[("account_id", ColumnType::Int8), ("email", ColumnType::Text)], &["account_id", "email"]),
                typed("invites", &[("id", ColumnType::Int8), ("holder", holder), ("account_ref", account_ref)], &["id"]),
            ];
            let all = spanner_coverage(&relations, &composite_rows()).unwrap();
            assert!(!find_kind(&all, "invites", ConstraintKind::FkReferencing)[0].paired);
            assert!(!find_kind(&all, "seats", ConstraintKind::FkReferenced)[0].paired);
        }
        // No pairing matches the types (a catalog this version misreads), or
        // the referenced columns are missing: unpaired.
        let relations = vec![
            typed("seats", &[("account_id", ColumnType::Bool), ("email", ColumnType::Bool)], &["account_id", "email"]),
            typed("invites", &[("id", ColumnType::Int8), ("holder", ColumnType::Text), ("account_ref", ColumnType::Int8)], &["id"]),
        ];
        assert!(!find_kind(&spanner_coverage(&relations, &composite_rows()).unwrap(), "invites", ConstraintKind::FkReferencing)[0].paired);
        let mut rows = composite_rows();
        rows.usage.pop();
        let relations = vec![
            typed("seats", &[("account_id", ColumnType::Int8), ("email", ColumnType::Text)], &["account_id", "email"]),
            typed("invites", &[("id", ColumnType::Int8), ("holder", ColumnType::Text), ("account_ref", ColumnType::Int8)], &["id"]),
        ];
        assert!(!find_kind(&spanner_coverage(&relations, &rows).unwrap(), "invites", ConstraintKind::FkReferencing)[0].paired);
    }
    /// shops (shop_id, owner_id) and coupons (id, owner_ref, shop_ref), every
    /// key column a STRING, so column types cannot pair the composite key.
    fn string_shops() -> Vec<Relation> {
        vec![
            typed("shops", &[("shop_id", ColumnType::Text), ("owner_id", ColumnType::Text)], &["shop_id", "owner_id"]),
            typed(
                "coupons",
                &[("id", ColumnType::Int8), ("owner_ref", ColumnType::Text), ("shop_ref", ColumnType::Varchar(Some(64)))],
                &["id"],
            ),
        ]
    }
    /// Information-schema rows for a foreign key from coupons (owner_ref,
    /// shop_ref) to shops: referencing columns in key order, referenced ones
    /// unordered.
    fn string_rows(name: &str, ddl: Option<&[&str]>) -> SpannerConstraintRows {
        SpannerConstraintRows {
            constraints: vec![row(&["", "coupons", "", name, "FOREIGN KEY", "NULL"])],
            key_columns: vec![
                row(&["", name, "", "coupons", "shop_ref", "2"]),
                row(&["", name, "", "coupons", "owner_ref", "1"]),
            ],
            usage: vec![
                row(&["", name, "", "shops", "shop_id"]),
                row(&["", name, "", "shops", "owner_id"]),
            ],
            ddl: ddl.map(|statements| {
                (DdlDialect::GoogleSql, statements.iter().map(|s| (*s).to_owned()).collect())
            }),
            ..Default::default()
        }
    }
    const SHOPS: &str = "CREATE TABLE shops (shop_id STRING(MAX) NOT NULL, owner_id STRING(MAX) NOT NULL) PRIMARY KEY (shop_id, owner_id)";
    #[test]
    fn composite_foreign_keys_pair_from_the_database_ddl() {
        let own = |a: &str, b: &str| (a.to_owned(), b.to_owned());
        let relations = string_shops();
        // Without the DDL the all-STRING key stays unpaired, as before.
        let all = spanner_coverage(&relations, &string_rows("FK_coupons_shop", None)).unwrap();
        assert!(!find_kind(&all, "coupons", ConstraintKind::FkReferencing)[0].paired);
        // Every order the DDL may list the columns in pairs by position, in
        // referencing-column order; names are compared case-insensitively.
        for (clause, expected) in [
            (
                "FOREIGN KEY (owner_ref, shop_ref) REFERENCES shops (owner_id, shop_id)",
                [own("owner_ref", "owner_id"), own("shop_ref", "shop_id")],
            ),
            (
                "FOREIGN KEY (shop_ref, owner_ref) REFERENCES shops (shop_id, owner_id)",
                [own("owner_ref", "owner_id"), own("shop_ref", "shop_id")],
            ),
            (
                "FOREIGN KEY (owner_ref, shop_ref) REFERENCES shops (shop_id, owner_id)",
                [own("owner_ref", "shop_id"), own("shop_ref", "owner_id")],
            ),
            (
                "FOREIGN KEY (Shop_Ref, OWNER_REF) REFERENCES SHOPS (Owner_Id, Shop_Id)",
                [own("owner_ref", "shop_id"), own("shop_ref", "owner_id")],
            ),
        ] {
            let create = format!(
                "CREATE TABLE coupons (id INT64 NOT NULL, owner_ref STRING(MAX), shop_ref STRING(64), CONSTRAINT fk_coupons_shop {clause}) PRIMARY KEY (id)"
            );
            let alter = format!("ALTER TABLE coupons ADD CONSTRAINT FK_coupons_shop {clause} ON DELETE NO ACTION");
            for ddl in [[SHOPS, create.as_str()], [SHOPS, alter.as_str()]] {
                let all = spanner_coverage(&relations, &string_rows("FK_coupons_shop", Some(&ddl))).unwrap();
                assert_eq!(pairs(&all, "coupons", ConstraintKind::FkReferencing), (true, expected.to_vec()), "{clause}");
                let parent = pairs(&all, "shops", ConstraintKind::FkReferenced);
                assert!(parent.0, "{clause}");
                let flipped: Vec<_> = expected.iter().map(|(a, b)| own(b, a)).collect();
                assert_eq!(parent.1, flipped, "{clause}");
            }
        }
        // An unnamed clause is matched by its tables and column sets when it
        // is the only one that fits and the key the only one it fits.
        let unnamed = "ALTER TABLE coupons ADD FOREIGN KEY (shop_ref, owner_ref) REFERENCES shops (owner_id, shop_id)";
        let all = spanner_coverage(&relations, &string_rows("FK_generated_1", Some(&[SHOPS, unnamed]))).unwrap();
        assert_eq!(
            pairs(&all, "coupons", ConstraintKind::FkReferencing),
            (true, vec![own("owner_ref", "shop_id"), own("shop_ref", "owner_id")])
        );
    }
    #[test]
    fn ddl_pairings_that_disagree_or_are_ambiguous_are_ignored() {
        let relations = string_shops();
        let paired = |name: &str, ddl: &[&str]| {
            find_kind(&spanner_coverage(&relations, &string_rows(name, Some(ddl))).unwrap(), "coupons", ConstraintKind::FkReferencing)[0]
                .paired
        };
        let named = |clause: &str| format!("ALTER TABLE coupons ADD CONSTRAINT fk {clause}");
        for ddl in [
            // DDL unavailable or naming no such key.
            vec![],
            vec![named("FOREIGN KEY (owner_ref, shop_ref) REFERENCES shops (owner_id, shop_id)").replace("fk", "other")],
            // Column sets, sizes or tables that disagree with the information schema.
            vec![named("FOREIGN KEY (owner_ref, id) REFERENCES shops (owner_id, shop_id)")],
            vec![named("FOREIGN KEY (owner_ref, shop_ref) REFERENCES shops (owner_id, owner_id)")],
            vec![named("FOREIGN KEY (owner_ref, owner_ref) REFERENCES shops (owner_id, shop_id)")],
            vec![named("FOREIGN KEY (owner_ref) REFERENCES shops (owner_id)")],
            vec![named("FOREIGN KEY (owner_ref, shop_ref) REFERENCES stores (owner_id, shop_id)")],
            vec![named("FOREIGN KEY (owner_ref, shop_ref) REFERENCES other.shops (owner_id, shop_id)")],
            vec![named("FOREIGN KEY (owner_ref, shop_ref) REFERENCES shops (owner_id, shop_id)").replace("coupons", "vouchers")],
            // The name twice, even on another table.
            vec![
                named("FOREIGN KEY (owner_ref, shop_ref) REFERENCES shops (owner_id, shop_id)"),
                named("FOREIGN KEY (a, b) REFERENCES shops (owner_id, shop_id)").replace("coupons", "vouchers"),
            ],
            // A clause the parser cannot read.
            vec![named("FOREIGN KEY (owner_ref, shop_ref) REFERENCES shops (owner_id, LOWER(shop_id))")],
        ] {
            assert!(!paired("fk", &ddl.iter().map(String::as_str).collect::<Vec<_>>()), "{ddl:?}");
        }
        // Two unnamed clauses, or a named clause under another name, fitting
        // the same key: ambiguous.
        let unnamed = "ALTER TABLE coupons ADD FOREIGN KEY (shop_ref, owner_ref) REFERENCES shops (owner_id, shop_id)";
        let swapped = "ALTER TABLE coupons ADD FOREIGN KEY (owner_ref, shop_ref) REFERENCES shops (owner_id, shop_id)";
        assert!(!paired("FK_generated_1", &[unnamed, swapped]));
        assert!(!paired("FK_generated_1", &[&named("FOREIGN KEY (shop_ref, owner_ref) REFERENCES shops (owner_id, shop_id)")]));
        // Two information-schema keys an unnamed clause fits: ambiguous.
        let mut rows = string_rows("FK_generated_1", Some(&[unnamed]));
        let twin = string_rows("FK_generated_2", None);
        rows.constraints.extend(twin.constraints);
        rows.key_columns.extend(twin.key_columns);
        rows.usage.extend(twin.usage);
        let all = spanner_coverage(&relations, &rows).unwrap();
        assert!(find_kind(&all, "coupons", ConstraintKind::FkReferencing).iter().all(|c| !c.paired));
    }
    #[test]
    fn duplicate_and_unreadable_ddl_clauses_do_not_resolve_ambiguity() {
        let clause = "FOREIGN KEY (owner_ref, shop_ref) REFERENCES shops (owner_id, shop_id)";
        let create = format!("CREATE TABLE coupons (CONSTRAINT fk {clause}) PRIMARY KEY (owner_ref)");
        let alter = format!("ALTER TABLE coupons ADD CONSTRAINT fk {clause}");
        let first_schema = format!("ALTER TABLE alpha.coupons ADD CONSTRAINT fk {clause}").replace("REFERENCES shops", "REFERENCES alpha.shops");
        let second_schema = format!("ALTER TABLE beta.coupons ADD CONSTRAINT fk {clause}").replace("REFERENCES shops", "REFERENCES beta.shops");
        let unreadable = "ALTER TABLE coupons ADD CONSTRAINT fk FOREIGN KEY (owner_ref, shop_ref) REFERENCES shops (owner_id, LOWER(shop_id))";
        let unnamed = format!("ALTER TABLE coupons ADD {clause}");
        for (ddl, twin, named_schemas) in [
            (vec![create.as_str(), alter.as_str()], false, false),
            (vec![first_schema.as_str(), second_schema.as_str()], false, true),
            (vec![unreadable, unnamed.as_str()], true, false),
        ] {
            let mut relations = string_shops();
            let mut rows = string_rows("fk", Some(&ddl));
            if named_schemas {
                for relation in &mut relations {
                    relation.schema = "alpha".into();
                }
                rows.constraints[0][0] = Some("alpha".into());
                rows.constraints[0][2] = Some("alpha".into());
                for row in rows.key_columns.iter_mut().chain(&mut rows.usage) {
                    row[0] = Some("alpha".into());
                    row[2] = Some("alpha".into());
                }
                // The first clause alone fits; the second name makes it ambiguous.
                let mut single = rows.clone();
                single.ddl.as_mut().unwrap().1.truncate(1);
                let all = spanner_coverage(&relations, &single).unwrap();
                assert!(find_kind(&all, "coupons", ConstraintKind::FkReferencing)[0].paired);
            }
            if twin {
                let other = string_rows("generated_fk", None);
                rows.constraints.extend(other.constraints);
                rows.key_columns.extend(other.key_columns);
                rows.usage.extend(other.usage);
            }
            let all = spanner_coverage(&relations, &rows).unwrap();
            let keys = find_kind(&all, "coupons", ConstraintKind::FkReferencing);
            assert_eq!(keys.len(), if twin { 2 } else { 1 });
            assert!(keys.iter().all(|key| !key.paired));
        }
    }
    #[test]
    fn ddl_pairings_must_match_column_types() {
        // Spanner refuses a pairing of different types, so a DDL pairing that
        // compares a STRING with an INT64 is a misread and is ignored, and
        // the type pairing (the only one that fits) is used instead.
        let relations = vec![
            typed("shops", &[("shop_id", ColumnType::Int8), ("owner_id", ColumnType::Text)], &["shop_id", "owner_id"]),
            typed("coupons", &[("id", ColumnType::Int8), ("owner_ref", ColumnType::Text), ("shop_ref", ColumnType::Int8)], &["id"]),
        ];
        let own = |a: &str, b: &str| (a.to_owned(), b.to_owned());
        let crossed = ["ALTER TABLE coupons ADD CONSTRAINT fk FOREIGN KEY (owner_ref, shop_ref) REFERENCES shops (shop_id, owner_id)"];
        let all = spanner_coverage(&relations, &string_rows("fk", Some(&crossed))).unwrap();
        assert_eq!(
            pairs(&all, "coupons", ConstraintKind::FkReferencing),
            (true, vec![own("owner_ref", "owner_id"), own("shop_ref", "shop_id")])
        );
        // All of one type except a crossed pair of different families: unpaired.
        let relations = vec![
            typed("shops", &[("shop_id", ColumnType::Text), ("owner_id", ColumnType::Text)], &["shop_id", "owner_id"]),
            typed("coupons", &[("id", ColumnType::Int8), ("owner_ref", ColumnType::Text), ("shop_ref", ColumnType::Bool)], &["id"]),
        ];
        let all = spanner_coverage(&relations, &string_rows("fk", Some(&crossed))).unwrap();
        assert!(!find_kind(&all, "coupons", ConstraintKind::FkReferencing)[0].paired);
    }
    #[test]
    fn postgres_dialect_ddl_names_compare_exactly() {
        let mut relations = string_shops();
        for r in &mut relations {
            r.schema = "public".into();
        }
        let rows = |ddl: &str| {
            let mut rows = string_rows("coupons_shop_fkey", None);
            for row in rows.constraints.iter_mut().chain(&mut rows.key_columns).chain(&mut rows.usage) {
                for i in [0, 2] {
                    if row.len() > 3 {
                        row[i] = Some("public".into());
                    }
                }
            }
            rows.ddl = Some((DdlDialect::Postgres, vec![ddl.to_owned()]));
            rows
        };
        let paired = |ddl: &str| {
            find_kind(&spanner_coverage(&relations, &rows(ddl)).unwrap(), "coupons", ConstraintKind::FkReferencing)[0].paired
        };
        assert!(paired("ALTER TABLE coupons ADD CONSTRAINT coupons_shop_fkey FOREIGN KEY (Owner_Ref, shop_ref) REFERENCES public.shops (shop_id, owner_id)"));
        assert!(paired("ALTER TABLE public.coupons ADD CONSTRAINT \"coupons_shop_fkey\" FOREIGN KEY (\"owner_ref\", shop_ref) REFERENCES shops (shop_id, owner_id)"));
        assert!(!paired("ALTER TABLE coupons ADD CONSTRAINT \"Coupons_Shop_Fkey\" FOREIGN KEY (owner_ref, shop_ref) REFERENCES shops (shop_id, owner_id)"));
        assert!(!paired("ALTER TABLE coupons ADD CONSTRAINT coupons_shop_fkey FOREIGN KEY (\"Owner_Ref\", shop_ref) REFERENCES shops (shop_id, owner_id)"));
    }
    #[test]
    fn null_filtering_maps_per_index_and_fails_closed() {
        let mut keyed = relation("keyed", &["id", "code"], &["id"]);
        keyed.columns[0].nullable = false;
        let relations = vec![relation("api_keys", &["id", "secret", "owner"], &["id", "owner"]), keyed];
        let rows = SpannerConstraintRows {
            unique_index_columns: vec![
                row(&["", "api_keys", "gsql_filtered", "secret", "1", "true"]),
                row(&["", "api_keys", "gsql_plain", "secret", "1", "false"]),
                row(&["", "api_keys", "pg_filtered", "secret", "1", "YES"]),
                row(&["", "api_keys", "pg_plain", "secret", "1", "NO"]),
                row(&["", "api_keys", "unreadable", "secret", "1", "NULL"]),
                row(&["", "api_keys", "unknown", "secret", "1", "maybe"]),
                row(&["", "api_keys", "missing", "secret", "1"]),
                row(&["", "api_keys", "mixed", "secret", "1", "true"]),
                row(&["", "api_keys", "mixed", "owner", "2", "NULL"]),
            ],
            constraints: vec![row(&["", "api_keys", "", "uq_owner", "UNIQUE", "NULL"])],
            key_columns: vec![row(&["", "uq_owner", "", "api_keys", "owner", "1"])],
            ..Default::default()
        };
        let all = spanner_coverage(&relations, &rows).unwrap();
        let equal = |name: &str| all.iter().find(|c| c.name == name).unwrap().nulls_equal;
        for name in ["gsql_filtered", "pg_filtered"] {
            assert!(!equal(name), "{name}");
        }
        for name in ["gsql_plain", "pg_plain", "unreadable", "unknown", "missing", "mixed", "uq_owner"] {
            assert!(equal(name), "{name}");
        }
        let key = |table: &str| find_kind(&all, table, ConstraintKind::PrimaryKey)[0].nulls_equal;
        assert!(key("api_keys"), "a nullable key column makes NULL a key value");
        assert!(!key("keyed"), "NOT NULL key columns");
        let fk = SpannerConstraintRows {
            constraints: vec![row(&["", "api_keys", "", "fk", "FOREIGN KEY", "NULL"])],
            ..Default::default()
        };
        assert!(spanner_coverage(&relations, &fk).unwrap().iter().all(|c| c.kind == ConstraintKind::PrimaryKey || !c.nulls_equal));
    }
    #[test]
    fn unresolved_foreign_key_parent_is_kept_empty_and_bad_rows_fail_closed() {
        let relations = vec![relation("grants", &["id", "key_id"], &[])];
        let rows = SpannerConstraintRows {
            constraints: vec![row(&["", "grants", "", "fk_key", "FOREIGN KEY", "NULL"])],
            ..Default::default()
        };
        let all = spanner_coverage(&relations, &rows).unwrap();
        assert_eq!(all.len(), 1);
        assert!(all[0].other.is_empty());
        assert!(all[0].inexact);
        assert_eq!(all[0].columns, ["id", "key_id"]);
        for bad in [
            SpannerConstraintRows {
                unique_index_columns: vec![row(&["", "grants", "ix", "key_id", "first"])],
                ..Default::default()
            },
            SpannerConstraintRows {
                unique_index_columns: vec![row(&["", "grants", "ix", "missing", "1"])],
                ..Default::default()
            },
            SpannerConstraintRows {
                constraints: vec![row(&["", "grants", "", "x", "NULL", "NULL"])],
                ..Default::default()
            },
            SpannerConstraintRows {
                constraints: vec![row(&["", "grants", "", "x", "CHECK"])],
                ..Default::default()
            },
        ] {
            assert_eq!(spanner_coverage(&relations, &bad).unwrap_err().code, NyCode::SchemaStale);
        }
    }
}
