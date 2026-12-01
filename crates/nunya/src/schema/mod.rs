//! Database schema snapshots and exact-name resolution.
use crate::value::ColumnType;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
/// Constraint coverage assembled from Spanner information-schema rows.
pub mod constraints;
/// Column references of generated-column expressions.
pub mod generated;
/// Pg.
pub mod pg;
/// Foreign-key pairing read from Spanner database DDL.
pub(crate) mod spanner_ddl;
/// Spanner gsql.
pub mod spanner_gsql;
/// Spanner pg.
pub mod spanner_pg;
#[derive(
    Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
/// Fully qualified column name using database-stored case, preserving quoted identifiers.
pub struct ColumnRef {
    /// Schema.
    pub schema: String,
    /// Table.
    pub table: String,
    /// Column.
    pub column: String,
}
/// Database identity of a captured column.
#[derive(
    Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
pub enum ColumnId {
    /// PostgreSQL identity, stable across column renames.
    Pg {
        /// Owning relation OID.
        relation_oid: u32,
        /// Attribute number within the relation.
        attnum: i16,
    },
    /// Spanner identity from exact names and the raw information-schema type.
    Spanner {
        /// Schema name.
        schema: String,
        /// Table name.
        table: String,
        /// Column name.
        column: String,
        /// Exact information-schema type string.
        spanner_type: String,
    },
}
/// Column.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Column {
    /// Name.
    pub name: String,
    /// Database column type.
    pub ty: ColumnType,
    /// Whether the database allows NULL.
    pub nullable: bool,
    /// Generated expression text, when present.
    pub generated: Option<String>,
    /// Default expression text, when present.
    pub default: Option<String>,
}
/// Relation kind.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum RelationKind {
    /// Table.
    Table,
    /// View.
    View,
    /// MaterializedView.
    MaterializedView,
    /// Foreign.
    Foreign,
    /// Other.
    Other,
}
/// Relation.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Relation {
    /// Schema.
    pub schema: String,
    /// Name.
    pub name: String,
    /// Kind.
    pub kind: RelationKind,
    /// Columns.
    pub columns: Vec<Column>,
    /// View definition.
    pub view_definition: Option<String>,
    /// Primary-key column names in key order.
    pub primary_key: Vec<String>,
}
/// Dependent kind.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum DependentKind {
    /// Trigger.
    Trigger,
    /// Rule.
    Rule,
    /// Policy.
    Policy,
    /// GeneratedColumn.
    GeneratedColumn,
    /// Default.
    Default,
    /// View.
    View,
}
/// Dependent object.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DependentObject {
    /// Kind.
    pub kind: DependentKind,
    /// Name.
    pub name: String,
    /// Columns read by this dependent object.
    pub reads: Vec<ColumnRef>,
    /// Qualified table written by this dependent object, if any.
    pub writes_table: Option<(String, String)>,
}
/// Kind of a database constraint or unique index that checks written values
/// against stored values.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum ConstraintKind {
    /// Primary key.
    PrimaryKey,
    /// Unique constraint or unique index.
    Unique,
    /// The referencing (child) side of a foreign key.
    FkReferencing,
    /// The referenced (parent) side of a foreign key.
    FkReferenced,
    /// Check constraint.
    Check,
    /// Exclusion constraint.
    Exclusion,
}
impl ConstraintKind {
    /// Names-only word used in refusals and warnings.
    pub fn word(self) -> &'static str {
        match self {
            Self::PrimaryKey => "primary key",
            Self::Unique => "unique",
            Self::FkReferencing | Self::FkReferenced => "foreign key",
            Self::Check => "check",
            Self::Exclusion => "exclusion",
        }
    }
    /// Whether the constraint compares whole values for equality only.
    pub fn is_equality(self) -> bool {
        matches!(
            self,
            Self::PrimaryKey | Self::Unique | Self::FkReferencing | Self::FkReferenced
        )
    }
    /// Whether this is either side of a foreign key.
    pub fn is_foreign_key(self) -> bool {
        matches!(self, Self::FkReferencing | Self::FkReferenced)
    }
}
/// One constraint or unique index as it covers the columns of one relation.
#[derive(
    Debug, Clone, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
pub struct ConstraintCoverage {
    /// Schema of the covered relation.
    pub schema: String,
    /// Covered relation.
    pub table: String,
    /// Kind.
    pub kind: ConstraintKind,
    /// Constraint or index name.
    pub name: String,
    /// Columns of this relation the constraint checks.
    pub columns: Vec<String>,
    /// For a foreign key, the columns on the other side; empty when they
    /// could not be resolved, which is treated as protected.
    pub other: Vec<ColumnRef>,
    /// An expression or partial index, or a constraint whose exact columns
    /// could not be resolved (its columns are then every column of the table).
    pub inexact: bool,
    /// For a primary key or unique constraint or index, whether it treats
    /// NULLs as equal, so a stored NULL conflicts with a written NULL: Spanner
    /// unique indexes without NULL_FILTERED and primary keys over nullable
    /// columns, and PostgreSQL NULLS NOT DISTINCT. Unknown counts as equal.
    #[serde(default = "nulls_equal_unknown")]
    pub nulls_equal: bool,
    /// For a foreign key, whether `other[i]` is known to be the column that
    /// `columns[i]` is compared with. A loader that cannot read the pairing
    /// leaves it false; `other` is then kept sorted and a key over more than
    /// one column is judged without pairs.
    #[serde(default, skip_serializing_if = "is_false")]
    pub paired: bool,
}
fn nulls_equal_unknown() -> bool {
    true
}
fn is_false(value: &bool) -> bool {
    !*value
}
impl ConstraintCoverage {
    /// Fully qualified columns of this relation the constraint checks.
    pub fn column_refs(&self) -> impl Iterator<Item = ColumnRef> + '_ {
        self.columns.iter().map(|column| ColumnRef {
            schema: self.schema.clone(),
            table: self.table.clone(),
            column: column.clone(),
        })
    }
    /// Whether the constraint checks the named column of its relation.
    pub fn covers(&self, column: &ColumnRef) -> bool {
        column.schema == self.schema
            && column.table == self.table
            && self.columns.contains(&column.column)
    }
}
/// Secondary-index access paths captured from the trusted Spanner catalog.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
pub struct SpannerIndex {
    /// Owning schema.
    pub schema: String,
    /// Base table.
    pub table: String,
    /// Stored index name.
    pub name: String,
    /// INDEX, SEARCH, or another catalog index kind.
    pub index_type: String,
    /// Catalog key columns in ordinal order, excluding STORING columns.
    /// Use `Snapshot::spanner_index_keys` to include implicit primary-key suffixes.
    pub key_columns: Vec<String>,
    /// Whether NULL keys are excluded.
    pub null_filtered: bool,
    /// Trusted catalog proves IS_UNIQUE, READ_WRITE and not Spanner-managed.
    /// Legacy snapshots cannot grant protected native index equality.
    #[serde(default, skip_serializing_if = "is_false")]
    pub enforced_unique: bool,
}
/// Snapshot.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Snapshot {
    /// Trusted Spanner access-path metadata; excluded from legacy schema fingerprints.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub spanner_indexes: Vec<SpannerIndex>,
    /// Enables Spanner-specific comment validation on the PostgreSQL wire route.
    #[serde(default, skip_serializing_if = "is_false")]
    pub spanner_pg: bool,
    /// Relations.
    pub relations: Vec<Relation>,
    /// Captured column identities; an empty map means identity is unknown.
    #[serde(default)]
    pub column_ids: BTreeMap<ColumnRef, ColumnId>,
    /// Dependents.
    pub dependents: Vec<DependentObject>,
    /// Sorted, deduplicated lower-case names of user-defined routines and operators.
    #[serde(default)]
    pub user_routines: Vec<String>,
    /// Search path.
    pub search_path: Vec<String>,
    /// Exact schema names captured by the loader, when provenance is known.
    #[serde(default)]
    pub captured_schemas: Option<Vec<String>>,
    /// Constraints and unique indexes that check written values against
    /// stored values, sorted and deduplicated.
    #[serde(default)]
    pub constraints: Vec<ConstraintCoverage>,
    /// SHA-256 of canonical relations, dependents, routine names, and known column identities.
    pub fingerprint: [u8; 32],
    /// Snapshot capture time in milliseconds since the Unix epoch.
    pub taken_at_unix_ms: u64,
}
impl Snapshot {
    /// Resolve an ordinary index's effective ordering keys, including the base
    /// primary-key suffix. Missing, ambiguous or incomplete metadata refuses.
    /// Both native reads and forced SQL indexes must check every returned key.
    pub fn spanner_index_keys(&self, table: &Relation, name: &str) -> Option<Vec<String>> {
        if table.kind != RelationKind::Table || table.primary_key.is_empty() {
            return None;
        }
        let mut found = self.spanner_indexes.iter().filter(|index| {
            index.schema.eq_ignore_ascii_case(&table.schema)
                && index.table.eq_ignore_ascii_case(&table.name)
                && index.name.eq_ignore_ascii_case(name)
        });
        let index = found.next()?;
        if found.next().is_some() || index.index_type != "INDEX" || index.key_columns.is_empty() {
            return None;
        }
        let resolve = |names: &[String]| -> Option<Vec<String>> {
            let mut keys = Vec::new();
            for name in names {
                let mut columns = table.columns.iter().filter(|c| c.name.eq_ignore_ascii_case(name));
                let column = columns.next()?;
                if columns.next().is_some() || keys.contains(&column.name) {
                    return None;
                }
                keys.push(column.name.clone());
            }
            Some(keys)
        };
        let mut keys = resolve(&index.key_columns)?;
        for key in resolve(&table.primary_key)? {
            if !keys.contains(&key) {
                keys.push(key);
            }
        }
        Some(keys)
    }
    /// Build a snapshot with a canonical, order-independent schema fingerprint.
    pub fn new(
        relations: Vec<Relation>,
        dependents: Vec<DependentObject>,
        search_path: Vec<String>,
        taken_at_unix_ms: u64,
    ) -> Self {
        Self {
            spanner_indexes: vec![],
            spanner_pg: false,
            relations,
            column_ids: BTreeMap::new(),
            dependents,
            search_path,
            captured_schemas: None,
            constraints: vec![],
            user_routines: vec![],
            fingerprint: [0; 32],
            taken_at_unix_ms,
        }
        .with_user_routines(vec![])
    }
    /// Record captured schema names without changing the schema fingerprint.
    pub fn with_captured_schemas(mut self, mut schemas: Vec<String>) -> Self {
        schemas.sort();
        schemas.dedup();
        self.captured_schemas = Some(schemas);
        self
    }
    /// Canonicalize user routine names and include them in the schema fingerprint.
    pub fn with_user_routines(mut self, names: Vec<String>) -> Snapshot {
        self.user_routines = names.into_iter().map(|name| name.to_lowercase()).collect();
        self.user_routines.sort();
        self.user_routines.dedup();
        self.recompute_fingerprint();
        self
    }
    /// Attach column identities and include them in the schema fingerprint.
    pub fn with_column_ids(mut self, ids: BTreeMap<ColumnRef, ColumnId>) -> Snapshot {
        self.column_ids = ids;
        self.recompute_fingerprint();
        self
    }
    /// Attach constraint coverage and include it in the schema fingerprint.
    pub fn with_constraints(mut self, mut constraints: Vec<ConstraintCoverage>) -> Snapshot {
        for constraint in &mut constraints {
            // A paired foreign key keeps its catalog order, which is canonical.
            if !constraint.paired {
                constraint.other.sort();
                constraint.other.dedup();
            }
        }
        constraints.sort();
        constraints.dedup();
        self.constraints = constraints;
        self.recompute_fingerprint();
        self
    }
    /// Constraints covering a fully qualified column.
    pub fn constraints_covering<'a>(
        &'a self,
        column: &'a ColumnRef,
    ) -> impl Iterator<Item = &'a ConstraintCoverage> + 'a {
        self.constraints.iter().filter(move |c| c.covers(column))
    }
    /// Look up the captured identity of a fully qualified column.
    pub fn column_id(&self, c: &ColumnRef) -> Option<&ColumnId> {
        self.column_ids.get(c)
    }
    fn recompute_fingerprint(&mut self) {
        let mut canonical_relations: Vec<_> = self.relations.iter().collect();
        canonical_relations.sort_by_cached_key(|r| {
            serde_json::to_vec(r).expect("schema serialization is infallible")
        });
        let mut canonical_dependents = self.dependents.clone();
        for dependent in &mut canonical_dependents {
            dependent.reads.sort();
        }
        canonical_dependents.sort_by_cached_key(|d| {
            serde_json::to_vec(d).expect("schema serialization is infallible")
        });
        let mut canonical = if self.column_ids.is_empty() {
            serde_json::to_vec(&(
                canonical_relations,
                canonical_dependents,
                &self.user_routines,
            ))
        } else {
            let ids: Vec<_> = self.column_ids.iter().collect();
            serde_json::to_vec(&(
                canonical_relations,
                canonical_dependents,
                &self.user_routines,
                ids,
            ))
        }
        .expect("schema serialization is infallible");
        // Constraint coverage joins the fingerprint only when captured, so
        // snapshots without it keep their earlier fingerprints.
        if !self.constraints.is_empty() {
            canonical.extend(
                serde_json::to_vec(&self.constraints).expect("schema serialization is infallible"),
            );
        }
        self.fingerprint = Sha256::digest(canonical).into();
    }
    /// Resolve a relation by exact stored name, walking the search path when unqualified.
    pub fn resolve_relation(&self, schema: Option<&str>, name: &str) -> Option<&Relation> {
        if let Some(schema) = schema {
            self.relations
                .iter()
                .find(|r| r.schema == schema && r.name == name)
        } else {
            self.search_path.iter().find_map(|schema| {
                self.relations
                    .iter()
                    .find(|r| r.schema == *schema && r.name == name)
            })
        }
    }
    /// Find a column by its fully qualified stored name.
    pub fn column(&self, r: &ColumnRef) -> Option<&Column> {
        self.resolve_relation(Some(&r.schema), &r.table)?
            .columns
            .iter()
            .find(|c| c.name == r.column)
    }
}
/// Name of the dependent object that records a generated column's reads.
pub fn generated_name(schema: &str, table: &str, column: &str) -> String {
    format!("{schema}.{table}.{column}")
}
impl Snapshot {
    /// Columns each generated column reads directly, never including itself.
    ///
    /// A generated column without a matching dependent record (an older
    /// snapshot) reads every other column of its table.
    pub fn generated_reads(&self) -> BTreeMap<ColumnRef, BTreeSet<ColumnRef>> {
        let mut out = BTreeMap::new();
        for relation in &self.relations {
            for column in relation.columns.iter().filter(|c| c.generated.is_some()) {
                let me = ColumnRef {
                    schema: relation.schema.clone(),
                    table: relation.name.clone(),
                    column: column.name.clone(),
                };
                let name = generated_name(&relation.schema, &relation.name, &column.name);
                let mut records = self
                    .dependents
                    .iter()
                    .filter(|d| d.kind == DependentKind::GeneratedColumn && d.name == name)
                    .peekable();
                let reads: BTreeSet<ColumnRef> = if records.peek().is_some() {
                    records.flat_map(|d| d.reads.iter().cloned()).collect()
                } else {
                    relation
                        .columns
                        .iter()
                        .map(|c| ColumnRef {
                            schema: relation.schema.clone(),
                            table: relation.name.clone(),
                            column: c.name.clone(),
                        })
                        .collect()
                };
                out.insert(me.clone(), reads.into_iter().filter(|c| *c != me).collect());
            }
        }
        out
    }
    /// Columns each generated column reads directly or through other generated
    /// columns, never including itself.
    pub fn generated_closure(&self) -> BTreeMap<ColumnRef, BTreeSet<ColumnRef>> {
        let direct = self.generated_reads();
        direct
            .keys()
            .map(|start| {
                let mut seen = BTreeSet::new();
                let mut stack: Vec<&ColumnRef> = direct[start].iter().collect();
                while let Some(column) = stack.pop() {
                    // A cycle back to the start or a visited column ends that branch.
                    if column == start || !seen.insert(column.clone()) {
                        continue;
                    }
                    if let Some(next) = direct.get(column) {
                        stack.extend(next.iter());
                    }
                }
                (start.clone(), seen)
            })
            .collect()
    }
}
/// SHA-256 of canonical table/column names, types and captured identities.
pub fn catalog_fingerprint(snapshot: &Snapshot) -> String {
    let mut rows: Vec<Vec<u8>> = snapshot.relations.iter().map(|r| {
        let mut columns: Vec<_> = r.columns.iter().map(|c| {
            let name = ColumnRef { schema: r.schema.clone(), table: r.name.clone(), column: c.name.clone() };
            serde_json::to_vec(&(&c.name, &c.ty, snapshot.column_id(&name)))
                .expect("schema serialization is infallible")
        }).collect();
        columns.sort();
        serde_json::to_vec(&(&r.schema, &r.name, columns)).expect("schema serialization is infallible")
    }).collect();
    rows.sort();
    data_encoding::HEXLOWER.encode(&Sha256::digest(serde_json::to_vec(&rows).expect("schema serialization is infallible")))
}

#[cfg(test)]
mod tests {
    use super::*;
    fn relation(schema: &str) -> Relation {
        Relation {
            schema: schema.into(),
            name: "items".into(),
            kind: RelationKind::Table,
            columns: vec![],
            view_definition: None,
            primary_key: vec![],
        }
    }
    #[test]
    fn effective_spanner_index_keys_append_only_missing_pk_columns_in_order() {
        let mut table = relation("");
        table.columns = ["a", "b", "c"].into_iter().map(|name| Column {
            name: name.into(), ty: ColumnType::Text, nullable: false,
            generated: None, default: None,
        }).collect();
        table.primary_key = vec!["a".into(), "c".into()];
        let mut snapshot = Snapshot::new(vec![table], vec![], vec!["".into()], 0);
        snapshot.spanner_indexes.push(SpannerIndex {
            schema: "".into(), table: "items".into(), name: "by_b".into(),
            index_type: "INDEX".into(), key_columns: vec!["b".into(), "a".into()], null_filtered: true, enforced_unique: false,
        });
        assert_eq!(snapshot.spanner_index_keys(&snapshot.relations[0], "by_b").unwrap(), ["b", "a", "c"]);
        // Catalogs that already include the implicit suffix must not duplicate it.
        snapshot.spanner_indexes[0].key_columns.push("c".into());
        assert_eq!(snapshot.spanner_index_keys(&snapshot.relations[0], "by_b").unwrap(), ["b", "a", "c"]);
        snapshot.relations[0].primary_key = vec!["missing".into()];
        assert!(snapshot.spanner_index_keys(&snapshot.relations[0], "by_b").is_none());
    }
    #[test]
    fn hint_catalog_preserves_legacy_snapshots_and_fingerprints() {
        let base = Snapshot::new(vec![relation("public")], vec![], vec![], 0);
        let mut value = serde_json::to_value(&base).unwrap();
        assert!(value.get("spanner_indexes").is_none());
        assert!(value.get("spanner_pg").is_none());
        let restored: Snapshot = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(restored, base);
        let mut extended = base.clone();
        extended.spanner_indexes = vec![SpannerIndex { schema: "public".into(), table: "items".into(), name: "by_id".into(), index_type: "INDEX".into(), key_columns: vec!["id".into()], null_filtered: false, enforced_unique: false }];
        extended.spanner_pg = true;
        assert_eq!(extended.clone().with_constraints(vec![]).fingerprint, base.fingerprint);
        assert_eq!(catalog_fingerprint(&extended), catalog_fingerprint(&base));
        assert_eq!(serde_json::from_value::<Snapshot>(serde_json::to_value(&extended).unwrap()).unwrap(), extended);
        value.as_object_mut().unwrap().remove("captured_schemas");
        assert_eq!(serde_json::from_value::<Snapshot>(value).unwrap().fingerprint, base.fingerprint);
    }
    #[test]
    fn captured_schemas_preserve_fingerprint_and_default_for_legacy_snapshots() {
        let base = Snapshot::new(vec![], vec![], vec!["public".into()], 0);
        assert_eq!(base.captured_schemas, None);
        let captured = base.clone().with_captured_schemas(vec![
            "public".into(), "Other".into(), "public".into(),
        ]);
        assert_eq!(captured.captured_schemas, Some(vec!["Other".into(), "public".into()]));
        assert_eq!(captured.fingerprint, base.fingerprint);
        assert_eq!(captured.clone().with_user_routines(vec![]).fingerprint, base.fingerprint);
        assert_eq!(serde_json::from_slice::<Snapshot>(&serde_json::to_vec(&captured).unwrap()).unwrap(), captured);
        let mut legacy = serde_json::to_value(&base).unwrap();
        legacy.as_object_mut().unwrap().remove("captured_schemas");
        let restored: Snapshot = serde_json::from_value(legacy).unwrap();
        assert_eq!(restored.captured_schemas, None);
        assert_eq!(restored, base);
    }
    #[test]
    fn column_identity_fingerprints_and_legacy_json() {
        let base = Snapshot::new(vec![relation("public")], vec![], vec![], 0);
        let names = vec!["Routine".into()];
        let legacy = base.clone().with_user_routines(names.clone());
        assert_eq!(
            base.clone().with_column_ids(BTreeMap::new()).fingerprint,
            base.fingerprint
        );
        assert_eq!(
            legacy.clone().with_column_ids(BTreeMap::new()).fingerprint,
            legacy.fingerprint
        );
        let canonical =
            serde_json::to_vec(&(&legacy.relations, &legacy.dependents, &legacy.user_routines))
                .unwrap();
        assert_eq!(
            legacy.fingerprint,
            <[u8; 32]>::from(Sha256::digest(canonical))
        );
        let c = ColumnRef {
            schema: "public".into(),
            table: "items".into(),
            column: "id".into(),
        };
        let id = ColumnId::Pg {
            relation_oid: 42,
            attnum: 1,
        };
        let ids = BTreeMap::from([(c.clone(), id.clone())]);
        let first = base
            .clone()
            .with_column_ids(ids.clone())
            .with_user_routines(names.clone());
        let second = base.clone().with_user_routines(names).with_column_ids(ids);
        assert_eq!(first.fingerprint, second.fingerprint);
        assert_eq!(first.column_id(&c), Some(&id));
        assert_eq!(base.column_id(&c), None);
        assert_ne!(first.fingerprint, legacy.fingerprint);
        for changed in [
            ColumnId::Pg {
                relation_oid: 43,
                attnum: 1,
            },
            ColumnId::Pg {
                relation_oid: 42,
                attnum: 2,
            },
        ] {
            assert_ne!(
                first.fingerprint,
                legacy
                    .clone()
                    .with_column_ids(BTreeMap::from([(c.clone(), changed)]))
                    .fingerprint
            );
        }
        let mut json = serde_json::to_value(&legacy).unwrap();
        json.as_object_mut().unwrap().remove("column_ids");
        let restored: Snapshot = serde_json::from_value(json).unwrap();
        assert!(restored.column_ids.is_empty());
        assert_eq!(restored, legacy);
    }
    fn generated_table(columns: &[(&str, Option<&[&str]>)], records: bool) -> Snapshot {
        let reference = |column: &str| ColumnRef {
            schema: "public".into(),
            table: "items".into(),
            column: column.into(),
        };
        let mut r = relation("public");
        let mut dependents = vec![];
        for (name, reads) in columns {
            r.columns.push(Column {
                name: (*name).into(),
                ty: ColumnType::Text,
                nullable: true,
                generated: reads.map(|_| "expression".into()),
                default: None,
            });
            if let Some(reads) = reads.filter(|_| records) {
                dependents.push(DependentObject {
                    kind: DependentKind::GeneratedColumn,
                    name: generated_name("public", "items", name),
                    reads: reads.iter().map(|c| reference(c)).collect(),
                    writes_table: None,
                });
            }
        }
        Snapshot::new(vec![r], dependents, vec![], 0)
    }
    fn names(set: &BTreeSet<ColumnRef>) -> Vec<&str> {
        set.iter().map(|c| c.column.as_str()).collect()
    }
    #[test]
    fn generated_reads_close_transitively_and_stop_at_cycles() {
        let s = generated_table(
            &[
                ("secret", None),
                ("other", None),
                ("lower", Some(&["secret", "lower"])),
                ("upper", Some(&["lower"])),
                ("a", Some(&["b", "other"])),
                ("b", Some(&["a"])),
            ],
            true,
        );
        let direct = s.generated_reads();
        assert_eq!(names(&direct[&ColumnRef { schema: "public".into(), table: "items".into(), column: "lower".into() }]), ["secret"]);
        let closure = s.generated_closure();
        let get = |c: &str| {
            names(&closure[&ColumnRef { schema: "public".into(), table: "items".into(), column: c.into() }])
                .into_iter()
                .map(str::to_owned)
                .collect::<Vec<_>>()
        };
        assert_eq!(get("lower"), ["secret"]);
        assert_eq!(get("upper"), ["lower", "secret"]);
        assert_eq!(get("a"), ["b", "other"]);
        assert_eq!(get("b"), ["a", "other"]);
        assert_eq!(closure.len(), 4);
    }
    #[test]
    fn generated_column_without_record_reads_every_other_column() {
        let s = generated_table(&[("secret", None), ("other", None), ("lower", Some(&[]))], false);
        let direct = s.generated_reads();
        assert_eq!(direct.len(), 1);
        assert_eq!(names(direct.values().next().unwrap()), ["other", "secret"]);
    }
    #[test]
    fn constraints_are_canonical_fingerprinted_and_optional_in_json() {
        let base = Snapshot::new(vec![relation("public")], vec![], vec![], 0);
        assert_eq!(base.clone().with_constraints(vec![]).fingerprint, base.fingerprint);
        let key = |name: &str, columns: &[&str]| ConstraintCoverage {
            schema: "public".into(),
            table: "items".into(),
            kind: ConstraintKind::Unique,
            name: name.into(),
            columns: columns.iter().map(|c| (*c).to_owned()).collect(),
            other: vec![],
            inexact: false,
            nulls_equal: false,
            paired: false,
        };
        let a = base.clone().with_constraints(vec![key("b", &["code"]), key("a", &["id"]), key("a", &["id"])]);
        let b = base.clone().with_constraints(vec![key("a", &["id"]), key("b", &["code"])]);
        assert_eq!(a.constraints.len(), 2);
        assert_eq!(a.fingerprint, b.fingerprint);
        assert_ne!(a.fingerprint, base.fingerprint);
        let code = ColumnRef { schema: "public".into(), table: "items".into(), column: "code".into() };
        assert_eq!(a.constraints_covering(&code).map(|c| c.name.as_str()).collect::<Vec<_>>(), ["b"]);
        let mut legacy = serde_json::to_value(&base).unwrap();
        legacy.as_object_mut().unwrap().remove("constraints");
        assert_eq!(serde_json::from_value::<Snapshot>(legacy).unwrap(), base);
        assert_eq!(serde_json::from_slice::<Snapshot>(&serde_json::to_vec(&a).unwrap()).unwrap(), a);
    }
    #[test]
    fn paired_foreign_keys_keep_their_column_order() {
        let base = Snapshot::new(vec![relation("public")], vec![], vec![], 0);
        let parent = |column: &str| ColumnRef { schema: "public".into(), table: "seats".into(), column: column.into() };
        let fk = |paired: bool| ConstraintCoverage {
            schema: "public".into(),
            table: "items".into(),
            kind: ConstraintKind::FkReferencing,
            name: "items_seat_fkey".into(),
            columns: vec!["owner".into(), "code".into()],
            other: vec![parent("owner"), parent("code")],
            inexact: false,
            nulls_equal: false,
            paired,
        };
        let paired = base.clone().with_constraints(vec![fk(true)]);
        assert_eq!(paired.constraints[0].other, [parent("owner"), parent("code")]);
        let unpaired = base.clone().with_constraints(vec![fk(false)]);
        assert_eq!(unpaired.constraints[0].other, [parent("code"), parent("owner")]);
        // An unpaired key serializes as before, so its fingerprint is unchanged.
        assert!(!serde_json::to_string(&unpaired.constraints).unwrap().contains("paired"));
        assert_ne!(paired.fingerprint, unpaired.fingerprint);
        assert_eq!(serde_json::from_slice::<Snapshot>(&serde_json::to_vec(&paired).unwrap()).unwrap(), paired);
    }
    #[test]
    fn user_routines_are_canonical() {
        let base = Snapshot::new(vec![], vec![], vec![], 0);
        let a = base
            .clone()
            .with_user_routines(vec!["Z".into(), "a".into(), "z".into()]);
        let b = base
            .clone()
            .with_user_routines(vec!["a".into(), "z".into()]);
        assert_eq!(a.user_routines, vec!["a", "z"]);
        assert_eq!(a.fingerprint, b.fingerprint);
        assert_eq!(
            a.clone()
                .with_user_routines(a.user_routines.clone())
                .fingerprint,
            a.fingerprint
        );
        assert_ne!(base.fingerprint, a.fingerprint);
        assert_eq!(
            base.clone().with_user_routines(vec![]).fingerprint,
            base.fingerprint
        );
    }
    #[test]
    fn search_path_and_exact_names() {
        let s = Snapshot::new(
            vec![relation("public"), relation("private")],
            vec![],
            vec!["private".into(), "public".into()],
            0,
        );
        assert_eq!(s.resolve_relation(None, "items").unwrap().schema, "private");
        assert_eq!(
            s.resolve_relation(Some("public"), "items").unwrap().schema,
            "public"
        );
        assert!(s.resolve_relation(None, "Items").is_none());
    }
    #[test]
    fn fingerprint_is_canonical_and_sensitive() {
        let a = relation("a");
        let b = relation("b");
        let d = DependentObject {
            kind: DependentKind::View,
            name: "v".into(),
            reads: vec![],
            writes_table: None,
        };
        let e = DependentObject {
            name: "w".into(),
            ..d.clone()
        };
        let s = Snapshot::new(
            vec![a.clone(), b.clone()],
            vec![d.clone(), e.clone()],
            vec![],
            0,
        );
        let t = Snapshot::new(vec![b.clone(), a.clone()], vec![e, d], vec![], 1);
        assert_eq!(s.fingerprint, t.fingerprint);
        let mut c = a;
        c.columns.push(Column {
            name: "id".into(),
            ty: ColumnType::Int8,
            nullable: false,
            generated: None,
            default: None,
        });
        assert_ne!(
            s.fingerprint,
            Snapshot::new(vec![c, b], s.dependents.clone(), vec![], 0).fingerprint
        );
    }
}

