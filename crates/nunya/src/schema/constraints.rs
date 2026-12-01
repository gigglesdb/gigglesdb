//! Assemble constraint coverage from Spanner information-schema rows.
//!
//! GoogleSQL and the PostgreSQL dialect expose the same views (upper- and
//! lower-case names), so both loaders read the same row shapes and share this
//! assembly. Every cell is text.
use super::{ColumnRef, ConstraintCoverage, ConstraintKind, Relation, RelationKind};
use crate::error::{NyCode, Refusal};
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
    }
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
                let parent: Vec<ColumnRef> = usage.get(&key).cloned().unwrap_or_default();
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
                        out.push(coverage(
                            parent_relation,
                            ConstraintKind::FkReferenced,
                            name,
                            columns,
                            child.clone(),
                            inexact,
                            false,
                        ));
                    }
                }
                out.push(coverage(
                    relation,
                    ConstraintKind::FkReferencing,
                    name,
                    columns,
                    parent,
                    inexact,
                    false,
                ));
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
