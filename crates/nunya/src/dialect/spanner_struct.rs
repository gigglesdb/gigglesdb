//! Lower structured Spanner requests without retaining their values.
use crate::{
    error::{NyCode, Refusal},
    ir::*,
    value::ColumnType,
    policy::{Policy, Treatment},
    schema::{Column, ColumnRef, Relation, Snapshot},
};
use googleapis_tonic_google_spanner_v1::google::spanner::v1::{KeySet, Mutation, ReadRequest, key_range, mutation};

/// Location of a parameter in its original structured request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ValuePosition {
    /// A primary- or secondary-index key part of a read.
    Key {
        /// Key index.
        key: usize,
        /// Part index.
        part: usize,
    },
    /// A cell in a mutation's values.
    MutationValue {
        /// Row index.
        row: usize,
        /// Column index.
        column: usize,
    },
    /// A primary-key part of a delete.
    DeleteKey {
        /// Key index.
        key: usize,
        /// Part index.
        part: usize,
    },
}
/// Resolved statement and one-based parameter location mapping.
#[derive(Debug, Clone, PartialEq)]
pub struct Lowered {
    /// Policy-checkable statement.
    pub stmt: ResolvedStatement,
    /// Parameter n is at positions[n - 1].
    pub positions: Vec<ValuePosition>,
}
fn refuse() -> Refusal {
    Refusal::new(NyCode::NotAnalysable, "structured request unavailable")
}
fn table<'a>(snapshot: &'a Snapshot, name: &str) -> Result<&'a Relation, Refusal> {
    let (schema, name) = name.split_once('.').unwrap_or(("", name));
    let mut found = snapshot
        .relations
        .iter()
        .filter(|r| r.schema.eq_ignore_ascii_case(schema) && r.name.eq_ignore_ascii_case(name));
    let result = found.next().ok_or_else(refuse)?;
    if found.next().is_some() {
        return Err(refuse());
    }
    Ok(result)
}
fn column<'a>(table: &'a Relation, name: &str) -> Result<&'a Column, Refusal> {
    let mut found = table
        .columns
        .iter()
        .filter(|c| c.name.eq_ignore_ascii_case(name));
    let result = found.next().ok_or_else(refuse)?;
    if found.next().is_some() {
        return Err(refuse());
    }
    Ok(result)
}
fn reference(table: &Relation, column: &Column) -> ColumnRef {
    ColumnRef {
        schema: table.schema.clone(),
        table: table.name.clone(),
        column: column.name.clone(),
    }
}
fn label(policy: &Policy, column: &ColumnRef) -> Label {
    match policy.treatment(column) {
        Some(Treatment::Blind { domain }) => Label::Blind(domain.clone()),
        Some(Treatment::Masked { .. }) => Label::Masked,
        Some(Treatment::Show) => Label::Plain,
        None => Label::Masked,
    }
}
fn empty(kind: StatementKind) -> Lowered {
    Lowered {
        stmt: ResolvedStatement {
            canonical_sql: None,
            kind,
            outputs: vec![],
            uses: vec![],
            writes: vec![],
            deletes_from: None,
            omits: vec![],
            param_count: 0,
            plain_params: vec![],
            source_span: Span { start: 0, end: 0 },
        },
        positions: vec![],
    }
}
impl Lowered {
    fn param(&mut self, position: ValuePosition) -> Result<ValueSource, Refusal> {
        self.stmt.param_count = self.stmt.param_count.checked_add(1).ok_or_else(refuse)?;
        self.positions.push(position);
        Ok(ValueSource::Param(self.stmt.param_count))
    }
}
fn keys(
    out: &mut Lowered,
    set: &KeySet,
    table: &Relation,
    key_names: &[String],
    policy: &Policy,
    delete: bool,
) -> Result<(), Refusal> {
    let pk = key_names
        .iter()
        .map(|name| column(table, name))
        .collect::<Result<Vec<_>, _>>()?;
    for (key, values) in set.keys.iter().enumerate() {
        if values.values.len() > pk.len() {
            return Err(refuse());
        }
        for (part, col) in pk.iter().enumerate().take(values.values.len()) {
            let column = reference(table, col);
            let label = label(policy, &column);
            if label != Label::Plain {
                let position = if delete {
                    ValuePosition::DeleteKey { key, part }
                } else {
                    ValuePosition::Key { key, part }
                };
                let other = out.param(position)?;
                out.stmt.uses.push(ColumnUse {
                    column,
                    label,
                    kind: UseKind::Equality { other },
                    context: Context::Where,
                });
            }
        }
    }
    for range in &set.ranges {
        let start = match &range.start_key_type {
            Some(
                key_range::StartKeyType::StartClosed(v) | key_range::StartKeyType::StartOpen(v),
            ) => v,
            None => return Err(refuse()),
        };
        let end = match &range.end_key_type {
            Some(key_range::EndKeyType::EndClosed(v) | key_range::EndKeyType::EndOpen(v)) => v,
            None => return Err(refuse()),
        };
        for bound in [start, end] {
            if bound.values.len() > pk.len() {
                return Err(refuse());
            }
            for col in pk.iter().take(bound.values.len()) {
                let column = reference(table, col);
                let label = label(policy, &column);
                if label != Label::Plain {
                    out.stmt.uses.push(ColumnUse {
                        column,
                        label,
                        kind: UseKind::Comparison,
                        context: Context::Where,
                    });
                }
            }
        }
    }
    Ok(())
}
/// Lower a Read or StreamingRead for the shared policy checker.
pub fn lower_read(
    req: &ReadRequest,
    snapshot: &Snapshot,
    policy: &Policy,
) -> Result<Lowered, Refusal> {
    if !req.partition_token.is_empty() || req.data_boost_enabled {
        return Err(Refusal::new(
            NyCode::StatementNotAllowed,
            "partitioned read unsupported",
        ));
    }
    let table = table(snapshot, &req.table)?;
    let mut index_keys;
    let key_names = if req.index.is_empty() {
        &table.primary_key
    } else {
        index_keys = snapshot.spanner_index_keys(table, &req.index).ok_or_else(refuse)?;
        // Multiple rows expose index ordering, including implicit PK suffixes.
        // Only an enforced unique index's exact declared key can avoid that.
        if index_keys.iter().any(|key| {
            let reference = ColumnRef {
                schema: table.schema.clone(), table: table.name.clone(), column: key.clone(),
            };
            policy.treatment(&reference) != Some(&Treatment::Show)
                || policy.json_filter(&reference).is_some()
        }) {
            index_keys = protected_index_equality(req, snapshot, table, policy, &index_keys)?;
        }
        &index_keys
    };
    let mut out = empty(StatementKind::Select);
    for name in &req.columns {
        let col = column(table, name)?;
        let column = reference(table, col);
        let label = label(policy, &column);
        if label != Label::Plain {
            out.stmt.uses.push(ColumnUse {
                column: column.clone(),
                label: label.clone(),
                kind: UseKind::Output,
                context: Context::SelectList,
            });
        }
        out.stmt.outputs.push(OutputColumn {
            name: col.name.clone(),
            label,
            source: Some(column),
            ty: Some(col.ty.clone()),
        });
    }
    keys(
        &mut out,
        req.key_set.as_ref().ok_or_else(refuse)?,
        table,
        key_names,
        policy,
        false,
    )?;
    Ok(out)
}
/// Deliberately narrow native exception: scalar text declared keys, one exact
/// non-NULL key, at least one blind component, and shown implicit PK suffixes.
/// Input values still pass through the normal checker and session/domain codec.
fn protected_index_equality(
    req: &ReadRequest,
    snapshot: &Snapshot,
    table: &Relation,
    policy: &Policy,
    effective_keys: &[String],
) -> Result<Vec<String>, Refusal> {
    // spanner_index_keys has already rejected ambiguous names and non-INDEX
    // paths and resolved every declared/effective key without duplicates.
    let index = snapshot.spanner_indexes.iter().find(|index| {
        index.schema.eq_ignore_ascii_case(&table.schema)
            && index.table.eq_ignore_ascii_case(&table.name)
            && index.name.eq_ignore_ascii_case(&req.index)
    }).ok_or_else(refuse)?;
    if !index.enforced_unique { return Err(refuse()); }
    let set = req.key_set.as_ref().ok_or_else(refuse)?;
    if set.all || !set.ranges.is_empty() || set.keys.len() != 1
        || set.keys[0].values.len() != index.key_columns.len()
        || set.keys[0].values.iter().any(|value| !matches!(value.kind,
            Some(prost_types::value::Kind::StringValue(_))))
    {
        return Err(refuse());
    }
    let mut declared = vec![];
    let mut blind = false;
    for name in &index.key_columns {
        let col = column(table, name)?;
        let reference = reference(table, col);
        if col.ty != ColumnType::Text || col.generated.is_some()
            || policy.json_filter(&reference).is_some() { return Err(refuse()); }
        match policy.treatment(&reference) {
            Some(Treatment::Blind { .. }) => blind = true,
            Some(Treatment::Show) => {},
            _ => return Err(refuse()),
        }
        declared.push(col.name.clone());
    }
    if !blind { return Err(refuse()); }
    for key in effective_keys.iter().filter(|key| !declared.contains(key)) {
        let reference = reference(table, column(table, key)?);
        if policy.treatment(&reference) != Some(&Treatment::Show)
            || policy.json_filter(&reference).is_some() { return Err(refuse()); }
    }
    // The SDK contract accepts declared keys only; never append implicit PK
    // values to the request or pretend the physical suffix is caller-addressable.
    Ok(declared)
}
/// Lower a single Commit mutation for the shared policy checker.
pub fn lower_mutation(
    m: &Mutation,
    snapshot: &Snapshot,
    policy: &Policy,
) -> Result<Lowered, Refusal> {
    let (write, kind) = match &m.operation {
        Some(
            mutation::Operation::Insert(w)
            | mutation::Operation::InsertOrUpdate(w)
            | mutation::Operation::Replace(w),
        ) => (w, StatementKind::Insert),
        Some(mutation::Operation::Update(w)) => (w, StatementKind::Update),
        Some(mutation::Operation::Delete(d)) => {
            let table = table(snapshot, &d.table)?;
            let mut out = empty(StatementKind::Delete);
            out.stmt.deletes_from = Some((table.schema.clone(), table.name.clone()));
            keys(
                &mut out,
                d.key_set.as_ref().ok_or_else(refuse)?,
                table,
                &table.primary_key,
                policy,
                true,
            )?;
            return Ok(out);
        }
        None => return Err(refuse()),
    };
    let table = table(snapshot, &write.table)?;
    let columns = write
        .columns
        .iter()
        .map(|name| column(table, name))
        .collect::<Result<Vec<_>, _>>()?;
    let mut out = empty(kind);
    // Insert, InsertOrUpdate and Replace may insert a new row, which fills the
    // columns the mutation leaves out with their defaults.
    if out.stmt.kind == StatementKind::Insert {
        let listed: Vec<ColumnRef> = columns.iter().map(|c| reference(table, c)).collect();
        out.stmt.omits = crate::ir::omitted_columns(table, &listed);
    }
    // Replace deletes the existing row before inserting its new values.
    if matches!(m.operation, Some(mutation::Operation::Replace(_))) {
        out.stmt.deletes_from = Some((table.schema.clone(), table.name.clone()));
    }
    // Every operation but Insert may change an existing row's values, except
    // its key columns, which only identify the row.
    let may_replace = !matches!(m.operation, Some(mutation::Operation::Insert(_)));
    for (row, values) in write.values.iter().enumerate() {
        if values.values.len() != columns.len() {
            return Err(refuse());
        }
        for (column_index, col) in columns.iter().enumerate() {
            let column = reference(table, col);
            let label = label(policy, &column);
            // A NULL cell carries nothing the caller chose and needs no decryption.
            let null = matches!(
                values.values[column_index].kind,
                Some(prost_types::value::Kind::NullValue(_))
            );
            let commit_timestamp = matches!(col.ty, ColumnType::Timestamp | ColumnType::Timestamptz)
                && matches!(&values.values[column_index].kind,
                    Some(prost_types::value::Kind::StringValue(s)) if s == "spanner.commit_timestamp()");
            let value = if null {
                ValueSource::Null
            } else if commit_timestamp {
                ValueSource::Generated
            } else {
                let value = out.param(ValuePosition::MutationValue {
                    row,
                    column: column_index,
                })?;
                if !matches!(label, Label::Blind(_)) {
                    out.stmt.plain_params.push(out.stmt.param_count);
                }
                value
            };
            let replaces = may_replace
                && !table
                    .primary_key
                    .iter()
                    .any(|key| key.eq_ignore_ascii_case(&col.name));
            out.stmt.writes.push(WriteTarget {
                replaces,
                column,
                label,
                value,
            });
        }
    }
    Ok(out)
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ir::check::check,
        policy::{DomainName, ReadLogSink},
        schema::{Column, RelationKind},
        value::ColumnType,
    };
    use prost_types::{ListValue, Value};
    fn fixture() -> (Snapshot, Policy) {
        let mut r = Relation {
            schema: "".into(),
            name: "Users".into(),
            kind: RelationKind::Table,
            columns: ["Email", "Name"]
                .into_iter()
                .map(|n| Column {
                    name: n.into(),
                    ty: ColumnType::Text,
                    nullable: false,
                    generated: None,
                    default: None,
                })
                .collect(),
            view_definition: None,
            primary_key: vec!["Email".into()],
        };
        let mut outbox = r.clone();
        outbox.name = "Outbox".into();
        let col = reference(&r, &r.columns[0]);
        r.primary_key = vec!["Email".into()];
        let mut p = Policy {
            retired_domains: Default::default(),
            json_filters: Default::default(),
            allow_masked_key_writes: Default::default(),
            columns: Default::default(),
            domains: Default::default(),
            snapshot_max_age_ms: 100,
            readlog: ReadLogSink::Stdout,
        };
        p.columns.insert(
            col,
            Treatment::Blind {
                domain: DomainName("email".into()),
            },
        );
        p.columns.insert(
            reference(&outbox, &outbox.columns[0]),
            Treatment::Blind {
                domain: DomainName("email".into()),
            },
        );
        let snapshot = Snapshot::new(vec![r, outbox], vec![], vec!["".into()], 0);
        let p = crate::policy::effective::legacy_policy(p, &snapshot);
        (snapshot, p)
    }
    fn values(n: usize) -> ListValue {
        ListValue {
            values: vec![Value::default(); n],
        }
    }
    fn request() -> ReadRequest {
        ReadRequest {
            table: "uSeRs".into(),
            columns: vec!["email".into(), "NAME".into()],
            key_set: Some(KeySet {
                keys: vec![values(1)],
                ..Default::default()
            }),
            ..Default::default()
        }
    }
    fn index_fixture() -> (Snapshot, Policy, ReadRequest) {
        let (mut snapshot, mut policy) = fixture();
        snapshot.relations[0].primary_key = vec!["Name".into()];
        policy.columns.insert(reference(&snapshot.relations[0], &snapshot.relations[0].columns[1]), Treatment::Show);
        snapshot.spanner_indexes.push(crate::schema::SpannerIndex {
            schema: "".into(), table: "Users".into(), name: "ByName".into(),
            index_type: "INDEX".into(), key_columns: vec!["Name".into()], null_filtered: false, enforced_unique: false,
        });
        let mut req = request();
        req.index = "bYnAmE".into();
        (snapshot, policy, req)
    }
    #[test]
    fn plain_index_reads_allow_equality_prefix_ranges_and_all_with_protected_outputs() {
        let (snapshot, policy, mut req) = index_fixture();
        let sets = [
            KeySet { keys: vec![values(1)], ..Default::default() },
            KeySet { keys: vec![values(0)], ..Default::default() },
            KeySet { all: true, ..Default::default() },
            KeySet { ranges: vec![googleapis_tonic_google_spanner_v1::google::spanner::v1::KeyRange {
                start_key_type: Some(key_range::StartKeyType::StartClosed(values(1))),
                end_key_type: Some(key_range::EndKeyType::EndOpen(values(0))),
            }], ..Default::default() },
        ];
        for set in sets {
            req.key_set = Some(set);
            let lowered = lower_read(&req, &snapshot, &policy).unwrap();
            assert!(lowered.positions.is_empty());
            let plan = check(&lowered.stmt, &policy, &snapshot).unwrap();
            assert!(plan.inputs.is_empty());
            assert!(matches!(lowered.stmt.outputs[0].label, Label::Blind(_)));
        }
    }
    #[test]
    fn index_reads_refuse_protected_implicit_pk_and_default_mask_even_for_full_equality() {
        let (mut snapshot, policy, mut req) = index_fixture();
        snapshot.relations[0].primary_key = vec!["Email".into()];
        assert_eq!(snapshot.spanner_index_keys(&snapshot.relations[0], &req.index).unwrap(), ["Name", "Email"]);
        for set in [
            KeySet { keys: vec![values(2)], ..Default::default() },
            KeySet { keys: vec![values(1)], ..Default::default() },
            KeySet { all: true, ..Default::default() },
            KeySet { ranges: vec![googleapis_tonic_google_spanner_v1::google::spanner::v1::KeyRange {
                start_key_type: Some(key_range::StartKeyType::StartClosed(values(1))),
                end_key_type: Some(key_range::EndKeyType::EndOpen(values(0))),
            }], ..Default::default() },
        ] {
            req.key_set = Some(set);
            assert_eq!(lower_read(&req, &snapshot, &policy).unwrap_err().code, NyCode::NotAnalysable);
        }
        let (snapshot, mut policy, req) = index_fixture();
        policy.columns.remove(&reference(&snapshot.relations[0], &snapshot.relations[0].columns[1]));
        assert!(lower_read(&req, &snapshot, &policy).is_err());
    }
    #[test]
    fn index_reads_refuse_missing_ambiguous_and_nonordinary_metadata() {
        let (snapshot, policy, req) = index_fixture();
        for kind in ["SEARCH", "VECTOR", "UNKNOWN"] {
            let mut s = snapshot.clone();
            s.spanner_indexes[0].index_type = kind.into();
            assert!(lower_read(&req, &s, &policy).is_err());
        }
        for keys in [vec![], vec!["missing".into()], vec!["Name".into(), "NAME".into()]] {
            let mut s = snapshot.clone();
            s.spanner_indexes[0].key_columns = keys;
            assert!(lower_read(&req, &s, &policy).is_err());
        }
        let mut s = snapshot.clone();
        s.spanner_indexes.clear();
        assert!(lower_read(&req, &s, &policy).is_err());
        s = snapshot.clone();
        s.spanner_indexes.push(s.spanner_indexes[0].clone());
        assert!(lower_read(&req, &s, &policy).is_err());
        s = snapshot.clone();
        s.relations[0].primary_key.clear();
        assert!(lower_read(&req, &s, &policy).is_err());
        s = snapshot.clone();
        let duplicate = s.relations[0].columns[1].clone();
        s.relations[0].columns.push(duplicate);
        assert!(lower_read(&req, &s, &policy).is_err());
        let mut req = req;
        req.key_set.as_mut().unwrap().keys = vec![values(2)];
        assert!(lower_read(&req, &snapshot, &policy).is_err());
    }
    #[test]
    fn index_keys_require_show_without_json_filters() {
        let (snapshot, policy, req) = index_fixture();
        let key = reference(&snapshot.relations[0], &snapshot.relations[0].columns[1]);
        for treatment in [
            Treatment::Blind { domain: DomainName("name".into()) },
            Treatment::Masked { placeholder: None },
        ] {
            let mut policy = policy.clone();
            policy.columns.insert(key.clone(), treatment);
            assert!(lower_read(&req, &snapshot, &policy).is_err());
        }
        let mut policy = policy;
        policy.json_filters.insert(key, crate::policy::JsonColumnFilter {
            rules: vec![], mode: crate::json::filter::JsonMode::Show,
        });
        assert!(lower_read(&req, &snapshot, &policy).is_err());
    }
    fn unique_fixture() -> (Snapshot, Policy, ReadRequest) {
        let (mut s, p, mut r) = index_fixture();
        s.spanner_indexes[0].key_columns = vec!["Email".into()];
        s.spanner_indexes[0].enforced_unique = true;
        s.relations[0].columns[0].nullable = true;
        r.key_set.as_mut().unwrap().keys[0].values = vec![Value {
            kind: Some(prost_types::value::Kind::StringValue("opaque-token".into())),
        }];
        (s, p, r)
    }
    #[test]
    fn protected_unique_index_exact_declared_key_uses_normal_checker() {
        let (mut s, p, mut r) = unique_fixture();
        for filtered in [false, true] {
            s.spanner_indexes[0].null_filtered = filtered;
            let lowered = lower_read(&r, &s, &p).unwrap();
            assert_eq!(lowered.positions, [ValuePosition::Key { key: 0, part: 0 }]);
            assert_eq!(check(&lowered.stmt, &p, &s).unwrap().inputs.len(), 1);
        }
        s.spanner_indexes[0].key_columns.insert(0, "Name".into());
        r.key_set.as_mut().unwrap().keys[0].values.insert(0, Value {
            kind: Some(prost_types::value::Kind::StringValue("plain".into())),
        });
        let lowered = lower_read(&r, &s, &p).unwrap();
        assert_eq!(lowered.positions, [ValuePosition::Key { key: 0, part: 1 }]);
        assert_eq!(check(&lowered.stmt, &p, &s).unwrap().inputs.len(), 1);
    }
    #[test]
    fn protected_unique_index_refuses_every_nonexact_or_null_shape() {
        let (s, p, r) = unique_fixture();
        let key = r.key_set.as_ref().unwrap().keys[0].clone();
        let range = googleapis_tonic_google_spanner_v1::google::spanner::v1::KeyRange {
            start_key_type: Some(key_range::StartKeyType::StartClosed(key.clone())),
            end_key_type: Some(key_range::EndKeyType::EndClosed(key.clone())),
        };
        for set in [
            KeySet::default(),
            KeySet { all: true, keys: vec![key.clone()], ..Default::default() },
            KeySet { keys: vec![key.clone(), key.clone()], ..Default::default() },
            KeySet { keys: vec![values(0)], ..Default::default() },
            KeySet { keys: vec![values(2)], ..Default::default() },
            KeySet { keys: vec![ListValue { values: vec![Value { kind: Some(prost_types::value::Kind::NullValue(0)) }] }], ..Default::default() },
            KeySet { keys: vec![key], ranges: vec![range.clone()], ..Default::default() },
            KeySet { ranges: vec![range], ..Default::default() },
        ] {
            let mut req = r.clone(); req.key_set = Some(set);
            assert_eq!(lower_read(&req, &s, &p).unwrap_err().code, NyCode::NotAnalysable);
        }
    }
    #[test]
    fn protected_unique_index_requires_trusted_unique_text_and_shown_suffix() {
        let (s, p, r) = unique_fixture();
        let mut bad = vec![];
        let mut x = s.clone(); x.spanner_indexes[0].enforced_unique = false; bad.push(x);
        let mut x = s.clone(); x.spanner_indexes.push(x.spanner_indexes[0].clone()); bad.push(x);
        let mut x = s.clone(); x.spanner_indexes[0].index_type = "SEARCH".into(); bad.push(x);
        let mut x = s.clone(); x.spanner_indexes[0].key_columns.clear(); bad.push(x);
        let mut x = s.clone(); x.relations[0].columns[0].generated = Some("opaque".into()); bad.push(x);
        let mut x = s.clone(); x.relations[0].columns[0].ty = ColumnType::Int8; bad.push(x);
        for x in bad { assert!(lower_read(&r, &x, &p).is_err()); }
        let suffix = reference(&s.relations[0], &s.relations[0].columns[1]);
        let declared = reference(&s.relations[0], &s.relations[0].columns[0]);
        for key in [suffix, declared] {
            let mut policy = p.clone(); policy.columns.insert(key.clone(), Treatment::Masked { placeholder: None });
            assert!(lower_read(&r, &s, &policy).is_err());
            policy = p.clone(); policy.json_filters.insert(key, crate::policy::JsonColumnFilter { rules: vec![], mode: crate::json::filter::JsonMode::Show });
            assert!(lower_read(&r, &s, &policy).is_err());
        }
    }
    #[test]
    fn mutation_commit_timestamp_is_generated_only_for_timestamp_columns() {
        let (mut snapshot, policy) = fixture();
        let write = mutation::Write {
            table: "Outbox".into(), columns: vec!["Name".into()],
            values: vec![ListValue { values: vec![Value { kind: Some(prost_types::value::Kind::StringValue("spanner.commit_timestamp()".into())) }] }],
        };
        let mutation = Mutation { operation: Some(mutation::Operation::Insert(write)) };
        for ty in [ColumnType::Text, ColumnType::Timestamp, ColumnType::Timestamptz] {
            snapshot.relations[1].columns[1].ty = ty.clone();
            let lowered = lower_mutation(&mutation, &snapshot, &policy).unwrap();
            assert_eq!(lowered.stmt.writes[0].value, if ty == ColumnType::Text { ValueSource::Param(1) } else { ValueSource::Generated });
            assert_eq!(lowered.positions.len(), usize::from(ty == ColumnType::Text));
        }
        snapshot.relations[1].columns[1].ty = ColumnType::Timestamptz;
        let column = reference(&snapshot.relations[1], &snapshot.relations[1].columns[1]);
        let mut protected = policy;
        protected.columns.insert(column, Treatment::Blind { domain: DomainName("timestamp".into()) });
        let lowered = lower_mutation(&mutation, &snapshot, &protected).unwrap();
        assert!(check(&lowered.stmt, &protected, &snapshot).is_err());
    }
    #[test]
    fn blind_key_read_and_delete() {
        let (s, p) = fixture();
        let r = request();
        let lowered = lower_read(&r, &s, &p).unwrap();
        assert_eq!(
            lowered.positions,
            vec![ValuePosition::Key { key: 0, part: 0 }]
        );
        assert!(matches!(
            lowered.stmt.uses[1].kind,
            UseKind::Equality {
                other: ValueSource::Param(1)
            }
        ));
        assert_eq!(
            lowered.stmt.outputs[0].source.as_ref().unwrap().table,
            "Users"
        );
        assert_eq!(check(&lowered.stmt, &p, &s).unwrap().inputs.len(), 1);
        let m = Mutation {
            operation: Some(mutation::Operation::Delete(mutation::Delete {
                table: r.table,
                key_set: r.key_set,
            })),
        };
        let lowered = lower_mutation(&m, &s, &p).unwrap();
        assert_eq!(
            lowered.positions,
            vec![ValuePosition::DeleteKey { key: 0, part: 0 }]
        );
        assert_eq!(check(&lowered.stmt, &p, &s).unwrap().inputs.len(), 1);
    }
    #[test]
    fn ranges_refuse_and_read_features_are_checked() {
        let (s, p) = fixture();
        let mut r = request();
        r.key_set = Some(KeySet {
            all: true,
            ranges: vec![googleapis_tonic_google_spanner_v1::google::spanner::v1::KeyRange {
                start_key_type: Some(key_range::StartKeyType::StartClosed(values(1))),
                end_key_type: Some(key_range::EndKeyType::EndOpen(values(0))),
            }],
            ..Default::default()
        });
        let lowered = lower_read(&r, &s, &p).unwrap();
        assert!(
            lowered
                .stmt
                .uses
                .iter()
                .any(|u| u.kind == UseKind::Comparison)
        );
        assert_eq!(
            check(&lowered.stmt, &p, &s).unwrap_err().code,
            NyCode::BlindOperation
        );
        r.index = "idx".into();
        assert_eq!(
            lower_read(&r, &s, &p).unwrap_err().code,
            NyCode::NotAnalysable
        );
        r.index.clear();
        r.partition_token = vec![1];
        assert_eq!(
            lower_read(&r, &s, &p).unwrap_err().code,
            NyCode::StatementNotAllowed
        );
        r.partition_token.clear();
        r.data_boost_enabled = true;
        assert_eq!(
            lower_read(&r, &s, &p).unwrap_err().code,
            NyCode::StatementNotAllowed
        );
    }
    #[test]
    fn writes_map_each_cell_and_refuse_bad_shapes() {
        let (s, p) = fixture();
        let write = mutation::Write {
            table: "outbox".into(),
            columns: vec!["email".into(), "name".into()],
            values: vec![values(2), values(2)],
        };
        for operation in [
            mutation::Operation::Insert(write.clone()),
            mutation::Operation::Update(write.clone()),
            mutation::Operation::InsertOrUpdate(write.clone()),
            mutation::Operation::Replace(write.clone()),
        ] {
            let lowered = lower_mutation(
                &Mutation {
                    operation: Some(operation),
                },
                &s,
                &p,
            )
            .unwrap();
            assert_eq!(
                lowered.positions,
                vec![
                    ValuePosition::MutationValue { row: 0, column: 0 },
                    ValuePosition::MutationValue { row: 0, column: 1 },
                    ValuePosition::MutationValue { row: 1, column: 0 },
                    ValuePosition::MutationValue { row: 1, column: 1 }
                ]
            );
            assert_eq!(lowered.stmt.plain_params, vec![2, 4]);
            assert_eq!(check(&lowered.stmt, &p, &s).unwrap().inputs.len(), 2);
        }
        let mut bad = write;
        bad.values = vec![values(1)];
        assert_eq!(
            lower_mutation(
                &Mutation {
                    operation: Some(mutation::Operation::Insert(bad))
                },
                &s,
                &p
            )
            .unwrap_err()
            .code,
            NyCode::NotAnalysable
        );
        assert!(lower_mutation(&Mutation::default(), &s, &p).is_err());
        let mut r = request();
        r.columns = vec!["missing".into()];
        assert!(lower_read(&r, &s, &p).is_err());
        r = request();
        r.table = "missing".into();
        assert!(lower_read(&r, &s, &p).is_err());
        r = request();
        r.key_set.as_mut().unwrap().keys = vec![values(3)];
        assert!(lower_read(&r, &s, &p).is_err());
        let plain = Policy {
            retired_domains: Default::default(),
            json_filters: Default::default(),
            allow_masked_key_writes: Default::default(),
            columns: Default::default(),
            ..p
        };
        let plain = crate::policy::effective::legacy_policy(plain, &s);
        let lowered = lower_read(&request(), &s, &plain).unwrap();
        assert_eq!(lowered.stmt.param_count, 0);
        assert!(check(&lowered.stmt, &plain, &s).is_ok());
    }
    #[test]
    fn read_missing_policy_column_is_masked_and_refused() {
        let (snapshot, mut policy) = fixture();
        let missing = ColumnRef {
            schema: "".into(),
            table: "Users".into(),
            column: "Name".into(),
        };
        policy.columns.remove(&missing);
        let lowered = lower_read(&request(), &snapshot, &policy).unwrap();
        assert_eq!(lowered.stmt.outputs[1].label, Label::Masked);
        assert_eq!(
            check(&lowered.stmt, &policy, &snapshot).unwrap_err().code,
            NyCode::NotAnalysable
        );
    }
}
