//! Policy validation against a captured database schema.
use super::{
    DomainName, Policy, PolicyDocument, Treatment,
    bindings::TypeFamily,
    file::{PolicyError, error},
};
use crate::{
    schema::{ColumnRef, DependentKind, RelationKind, Snapshot},
    value::ColumnType,
};
use std::collections::{BTreeMap, HashSet};

fn column_name(column: &ColumnRef) -> String {
    format!("{}.{}.{}", column.schema, column.table, column.column)
}
fn family(ty: &ColumnType) -> ColumnType {
    if ty.is_textual() {
        ColumnType::Text
    } else {
        ty.clone()
    }
}
fn bounds(ty: &ColumnType) -> Option<(i64, i64)> {
    match ty {
        ColumnType::Int2 => Some((i16::MIN.into(), i16::MAX.into())),
        ColumnType::Int4 => Some((i32::MIN.into(), i32::MAX.into())),
        ColumnType::Int8 => Some((i64::MIN, i64::MAX)),
        // Blind temporal domains are limited to Gregorian years 0001..=9999.
        ColumnType::Date => Some((-730_119, 2_921_939)),
        ColumnType::Timestamp | ColumnType::Timestamptz => {
            Some((-730_119 * 86_400_000_000, 2_921_940 * 86_400_000_000 - 1))
        }
        ColumnType::Text
        | ColumnType::Varchar(_)
        | ColumnType::Bpchar(_)
        | ColumnType::Uuid
        | ColumnType::Bool
        | ColumnType::Numeric
        | ColumnType::Bytea
        | ColumnType::Json
        | ColumnType::Jsonb
        | ColumnType::Array(_)
        | ColumnType::Enum(_)
        | ColumnType::Other(_) => None,
    }
}
fn dependent_kind(kind: &DependentKind) -> &'static str {
    match kind {
        DependentKind::Trigger => "trigger",
        DependentKind::Rule => "rule",
        DependentKind::Policy => "policy",
        DependentKind::GeneratedColumn => "generated column",
        DependentKind::Default => "default",
        DependentKind::View => "view",
    }
}

/// Collect policy/schema mismatches and unsafe dependents without exposing values.
pub fn validate(policy: &Policy, snapshot: &Snapshot) -> Result<(), Vec<PolicyError>> {
    let mut errors = vec![];
    for (domain, settings) in &policy.domains {
        if !settings.text_padding.is_valid() {
            error(&mut errors, &format!("domain {}", domain.0), "invalid text padding");
        }
    }
    for column in &policy.allow_masked_key_writes {
        if !policy.allows_masked_key_writes(column) {
            error(&mut errors, &format!("column {}", column_name(column)),
                "allow_masked_key_writes requires explicit masked treatment without json_path");
        }
    }
    let mut families: BTreeMap<&DomainName, Vec<(ColumnType, &ColumnRef)>> = BTreeMap::new();
    for (column, treatment) in &policy.columns {
        if matches!(treatment, Treatment::Show) {
            continue;
        }
        let context = format!("column {}", column_name(column));
        let relation = snapshot.resolve_relation(Some(&column.schema), &column.table);
        match relation {
            None => error(&mut errors, &context, "column does not exist in snapshot"),
            Some(relation) if relation.kind != RelationKind::Table => error(
                &mut errors,
                &context,
                "policy columns must belong to a Table relation",
            ),
            Some(_) => (),
        }
        let Some(schema_column) = snapshot.column(column) else {
            if relation.is_some() {
                error(&mut errors, &context, "column does not exist in snapshot");
            }
            continue;
        };
        match treatment {
            Treatment::Show => (),
            Treatment::Masked { placeholder } => {
                if placeholder.is_some() && !schema_column.ty.is_textual() {
                    error(
                        &mut errors,
                        &context,
                        "non-textual masked column requires a NULL placeholder",
                    );
                }
            }
            Treatment::Blind { domain } => {
                if !policy.domains.contains_key(domain) {
                    error(
                        &mut errors,
                        &context,
                        &format!("domain {} is not declared", domain.0),
                    );
                }
                match &schema_column.ty {
                    ColumnType::Text
                    | ColumnType::Varchar(_)
                    | ColumnType::Bpchar(_)
                    | ColumnType::Int4
                    | ColumnType::Int8
                    | ColumnType::Uuid
                    | ColumnType::Date
                    | ColumnType::Timestamp
                    | ColumnType::Timestamptz => (),
                    ColumnType::Int2 => error(
                        &mut errors,
                        &context,
                        "too few values to encrypt safely; mask it instead",
                    ),
                    ColumnType::Bool | ColumnType::Enum(_) => {
                        error(&mut errors, &context, "mask it instead")
                    }
                    ColumnType::Numeric
                    | ColumnType::Bytea
                    | ColumnType::Json
                    | ColumnType::Jsonb
                    | ColumnType::Array(_)
                    | ColumnType::Other(_) => error(
                        &mut errors,
                        &context,
                        "type not supported for blind columns yet",
                    ),
                }
                families
                    .entry(domain)
                    .or_default()
                    .push((family(&schema_column.ty), column));
            }
        }
    }
    for (domain, columns) in families {
        let context = format!("domain {}", domain.0);
        let types: HashSet<_> = columns.iter().map(|(ty, _)| ty).collect();
        if types.len() > 1 {
            error(
                &mut errors,
                &context,
                "columns must belong to one type family",
            );
        }
        if let Some(range) = policy
            .domains
            .get(domain)
            .and_then(|settings| settings.range.as_ref())
        {
            let size = i128::from(range.max) - i128::from(range.min) + 1;
            if size < (1 << 20) {
                error(
                    &mut errors,
                    &context,
                    "range must contain at least 2^20 values",
                );
            }
            for ty in types {
                match bounds(ty) {
                    Some((min, max)) => {
                        if range.min < min || range.max > max {
                            error(
                                &mut errors,
                                &context,
                                "range exceeds the column type bounds",
                            );
                        }
                    }
                    None => error(
                        &mut errors,
                        &context,
                        "range requires an integer, date or timestamp family",
                    ),
                }
            }
        }
    }
    // Generated columns are checked against the whole document (route default
    // and inheritance) by validate_generated and against the served policy by
    // validate_dependents; a sparse policy alone cannot judge them.
    errors.extend(dependent_errors(policy, snapshot, false));
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors)
    }
}

fn protected(treatment: Option<&Treatment>) -> Option<&'static str> {
    match treatment {
        Some(Treatment::Blind { .. }) => Some("blind"),
        Some(Treatment::Masked { .. }) => Some("masked"),
        Some(Treatment::Show) | None => None,
    }
}

/// One names-only line per offending column, sorted so that each table's lines
/// are together.
fn dependent_errors(policy: &Policy, snapshot: &Snapshot, generated: bool) -> Vec<PolicyError> {
    let mut lines = std::collections::BTreeSet::new();
    for dependent in &snapshot.dependents {
        if matches!(dependent.kind, DependentKind::View | DependentKind::GeneratedColumn | DependentKind::Trigger | DependentKind::Policy) {
            continue;
        }
        for column in &dependent.reads {
            let Some(treatment) = protected(policy.treatment(column)) else {
                continue;
            };
            let kind = dependent_kind(&dependent.kind);
            lines.insert((
                (column.schema.clone(), column.table.clone()),
                format!(
                    "{kind} {} reads {treatment} column {}; Nunya cannot see what it copies: show {} or remove the {kind}",
                    dependent.name, column.column, column.column
                ),
            ));
        }
    }
    if generated {
        // Inheritance makes every unlisted generated column at least as strict
        // as what it reads, so only an explicitly shown one can copy values out.
        for (column, reads) in snapshot.generated_reads() {
            if !matches!(policy.treatment(&column), Some(Treatment::Show)) {
                continue;
            }
            for read in reads {
                let Some(treatment) = protected(policy.treatment(&read)) else {
                    continue;
                };
                lines.insert((
                    (column.schema.clone(), column.table.clone()),
                    format!(
                        "generated column {} reads {treatment} column {} but is shown by rule; remove its show rule so it inherits {treatment}, or show {}",
                        column.column, read.column, read.column
                    ),
                ));
            }
        }
    }
    lines
        .into_iter()
        .map(|((schema, table), line)| PolicyError {
            message: format!("table {schema}.{table}: {line}"),
        })
        .collect()
}

/// Refuse unsafe rules, defaults, change streams and shown generated columns.
/// Triggers and RLS are trusted upstream schema code, reported as advisories.
pub fn validate_dependents(policy: &Policy, snapshot: &Snapshot) -> Result<(), Vec<PolicyError>> {
    let errors = dependent_errors(policy, snapshot, true);
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors)
    }
}

/// Refuse a generated column whose own rule is weaker than the strictest column
/// its expression reads (directly or through other generated columns).
/// Generated columns without a rule inherit instead; see `effective`.
pub fn validate_generated(
    doc: &PolicyDocument,
    snapshot: &Snapshot,
    bindings: &super::bindings::RouteBindings,
) -> Result<(), Vec<PolicyError>> {
    use super::effective::{Strictness, declared_class, generated_sources};
    let mut lines = std::collections::BTreeSet::new();
    for (column, (source, read)) in generated_sources(doc, snapshot, bindings) {
        let Some(own) = declared_class(doc, snapshot, bindings, &column) else {
            continue;
        };
        if own >= source {
            continue;
        }
        let rule = if doc.json_paths.iter().any(|rule| rule.column == column) {
            "json_path rules"
        } else if doc.links.iter().any(|link| link.fields.contains(&column)) {
            "link"
        } else if own == Strictness::Show {
            "show rule"
        } else {
            "blind rule"
        };
        let fix = match own {
            Strictness::Show => format!("show {}", read.column),
            Strictness::Blind | Strictness::Masked => format!("make {} blind", read.column),
        };
        lines.insert((
            (column.schema.clone(), column.table.clone()),
            format!(
                "generated column {} reads {} column {} but is {} by its {rule}; remove its {rule} so it inherits {}, or {fix}",
                column.column,
                source.word(),
                read.column,
                own.word(),
                source.word(),
            ),
        ));
    }
    if lines.is_empty() {
        return Ok(());
    }
    Err(lines
        .into_iter()
        .map(|((schema, table), line)| PolicyError {
            message: format!("table {schema}.{table}: {line}"),
        })
        .collect())
}

/// Compile the policy a route serves and refuse unsafe dependents; `serve`,
/// reloads, draft validation and `nunya policy check` all call this.
pub fn served_dependents(
    doc: &PolicyDocument,
    snapshot: &Snapshot,
    bindings: &super::bindings::RouteBindings,
) -> Result<Policy, Vec<PolicyError>> {
    let policy = super::effective::served_policy(doc, snapshot, bindings);
    validate_dependents(&policy, snapshot)?;
    Ok(policy)
}

/// Validate a route policy as `serve` does when it first starts the route:
/// the declarations, then the dependents of the policy it would serve with
/// freshly allocated bindings.
pub fn check_route(doc: &PolicyDocument, snapshot: &Snapshot) -> Result<Vec<PolicyWarning>, Vec<PolicyError>> {
    let none = super::bindings::RouteBindings::default();
    let mut warnings = validate_document(doc, snapshot, &none)?;
    let policy = served_dependents(doc, snapshot, &super::bindings::project_fresh(doc, snapshot))?;
    warnings.extend(constraint_warnings(&policy, snapshot));
    warnings.extend(dependent_warnings(snapshot));
    Ok(warnings)
}

/// The upstream schema-code trust boundary, once per kind rather than column.
/// Catalog reads cannot prove what trigger bodies or policy routines do.
pub fn dependent_warnings(snapshot: &Snapshot) -> Vec<PolicyWarning> {
    let mut warnings = Vec::new();
    for (kind, boundary) in [
        (DependentKind::Trigger, "triggers are trusted upstream schema code; opaque bodies and side effects cannot be analysed; operators must protect every destination of copied or derived values, including audit tables and external sinks; Nunya enforces configured output treatments, not trigger side effects"),
        (DependentKind::Policy, "RLS policies are trusted upstream authorization; catalog reads cover USING and WITH CHECK expressions, not called routine internals or side effects; upstream row visibility and write acceptance may depend on protected values; Nunya preserves upstream authorization and configured output treatments"),
    ] {
        let names: std::collections::BTreeSet<_> = snapshot.dependents.iter()
            .filter(|d| d.kind == kind).map(|d| d.name.as_str()).collect();
        if !names.is_empty() {
            warnings.push(PolicyWarning {
                message: format!("{boundary} ({})", names.into_iter().collect::<Vec<_>>().join(", ")),
            });
        }
    }
    warnings
}

/// Names-only warnings for masked and blind columns whose writes Nunya
/// restricts because a constraint would compare a written value with stored
/// protected values.
pub fn constraint_warnings(policy: &Policy, snapshot: &Snapshot) -> Vec<PolicyWarning> {
    let mut warnings: Vec<_> = crate::ir::check::restricted_columns(policy, snapshot)
        .into_iter()
        .map(|r| {
            let (treatment, refused) = if r.nulls_refused {
                (
                    "masked",
                    "every write to it is refused, including NULL, DEFAULT and leaving it out, because the constraint treats NULLs as equal",
                )
            } else if r.masked {
                ("masked", "writes other than NULL or DEFAULT are refused")
            } else {
                ("blind", "token writes to it are refused")
            };
            PolicyWarning {
                message: format!(
                    "{treatment} column {} is covered by {} constraint {}; {refused}",
                    column_name(&r.column),
                    r.constraint.kind.word(),
                    r.constraint.name,
                ),
            }
        })
        .collect();
    warnings.extend(policy.allow_masked_key_writes.iter().filter(|c| policy.allows_masked_key_writes(c)).map(|column| PolicyWarning {
        message: format!("masked column {} enables allow_masked_key_writes; uniqueness and constraint outcomes can confirm whether a submitted value exists; other protected columns and permissions still apply", column_name(column)),
    }));
    warnings
}

/// A names-only advisory about a valid identity-anchored declaration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PolicyWarning {
    /// Names-only description of the declaration and its captured name.
    pub message: String,
}

/// Validate declarations, allowing missing Show names only with live identity anchors.
pub fn validate_document(
    doc: &PolicyDocument,
    snapshot: &Snapshot,
    bindings: &super::bindings::RouteBindings,
) -> Result<Vec<PolicyWarning>, Vec<PolicyError>> {
    let mut warnings = vec![];
    let mut errors = vec![];
    let path_columns: HashSet<_> = doc.json_paths.iter().map(|rule| &rule.column).collect();
    for column in &path_columns {
        if snapshot.column(column).is_none() {
            error(&mut errors, &format!("column {}", column_name(column)), "column does not exist in snapshot");
        }
    }
    for (column, treatment) in &doc.policy.columns {
        if *treatment != Treatment::Show || snapshot.column(column).is_some() {
            continue;
        }
        if path_columns.contains(column) {
            continue;
        }
        let renamed = bindings.iter().find_map(|(identity, record)| {
            if record.status != super::bindings::BindingStatus::Active
                || record.show_rule.as_ref() != Some(column)
            {
                return None;
            }
            snapshot.column_ids.iter().find_map(|(name, id)| {
                (id == identity && snapshot.column(name).is_some()).then_some(name)
            })
        });
        if let Some(renamed) = renamed {
            warnings.push(PolicyWarning { message: format!(
                "show rule names {}, renamed to {}", column_name(column), column_name(renamed)
            ) });
        } else {
            error(&mut errors, &format!("column {}", column_name(column)), "column does not exist in snapshot");
        }
    }
    if let Err(other) = validate(&doc.policy, snapshot) { errors.extend(other); }
    if let Err(other) = validate_generated(doc, snapshot, bindings) { errors.extend(other); }
    if let Err(other) = validate_links(doc, snapshot) { errors.extend(other); }
    if errors.is_empty() { Ok(warnings) } else { Err(errors) }
}

/// Validate linked fields and declared domain compatibility against a snapshot.
pub fn validate_links(doc: &PolicyDocument, snapshot: &Snapshot) -> Result<(), Vec<PolicyError>> {
    let mut errors = vec![];
    for link in &doc.links {
        let mut families = HashSet::new();
        for column in &link.fields {
            let context = format!("link column {}", column_name(column));
            if let Some(captured) = snapshot.column(column) {
                if TypeFamily::of(&captured.ty).is_none() {
                    error(&mut errors, &context, "type has no supported codec");
                }
                if !captured.ty.is_textual() {
                    error(&mut errors, &context, "only text fields can be linked");
                }
                families.insert(family(&captured.ty));
            } else {
                error(&mut errors, &context, "column does not exist in snapshot");
            }
            match doc.policy.treatment(column) {
                None => (),
                Some(Treatment::Blind { domain }) if link.domain.as_ref() == Some(domain) => (),
                Some(Treatment::Show | Treatment::Masked { .. } | Treatment::Blind { .. }) => {
                    error(
                        &mut errors,
                        &context,
                        "explicit column treatment conflicts with link",
                    );
                }
            }
            if doc.json_paths.iter().any(|rule| &rule.column == column) {
                error(&mut errors, &context, "json_path conflicts with link");
            }
        }
        if let Some(domain) = &link.domain {
            for (column, treatment) in &doc.policy.columns {
                if matches!(treatment, Treatment::Blind { domain: other } if other == domain)
                    && let Some(captured) = snapshot.column(column)
                {
                    families.insert(family(&captured.ty));
                }
            }
        }
        if families.len() > 1 {
            error(
                &mut errors,
                "link",
                "columns must belong to one type family",
            );
        }
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        policy::{DomainSettings, ReadLogSink, TokenizeSetting, TypeRange},
        schema::{Column, DependentObject, Relation},
    };
    fn fixture(types: &[ColumnType]) -> (Policy, Snapshot) {
        let mut policy = Policy {
            retired_domains: Default::default(),
            json_filters: Default::default(),
            allow_masked_key_writes: Default::default(),
            columns: BTreeMap::new(),
            domains: BTreeMap::new(),
            snapshot_max_age_ms: 60000,
            readlog: ReadLogSink::Stdout,
        };
        let domain = DomainName("email".into());
        policy.domains.insert(
            domain.clone(),
            DomainSettings {
                text_padding: Default::default(),
                tokenize: TokenizeSetting::Off,
                range: None,
            },
        );
        let columns = types
            .iter()
            .enumerate()
            .map(|(i, ty)| {
                let name = format!("c{i}");
                policy.columns.insert(
                    ColumnRef {
                        schema: "public".into(),
                        table: "customers".into(),
                        column: name.clone(),
                    },
                    Treatment::Blind {
                        domain: domain.clone(),
                    },
                );
                Column {
                    name,
                    ty: ty.clone(),
                    nullable: true,
                    generated: None,
                    default: None,
                }
            })
            .collect();
        let snapshot = Snapshot::new(
            vec![Relation {
                schema: "public".into(),
                name: "customers".into(),
                kind: RelationKind::Table,
                columns,
                view_definition: None,
                primary_key: vec![],
            }],
            vec![],
            vec!["public".into()],
            0,
        );
        (policy, snapshot)
    }
    fn has(policy: &Policy, snapshot: &Snapshot, text: &str) -> bool {
        validate(policy, snapshot)
            .unwrap_err()
            .iter()
            .any(|error| error.message.contains(text))
    }
    #[test]
    fn valid_and_textual_family() {
        for types in [
            vec![ColumnType::Text],
            vec![
                ColumnType::Text,
                ColumnType::Varchar(Some(20)),
                ColumnType::Bpchar(None),
            ],
        ] {
            let (policy, snapshot) = fixture(&types);
            assert!(validate(&policy, &snapshot).is_ok());
        }
    }
    #[test]
    fn missing_column_and_non_table_relation() {
        let (policy, mut snapshot) = fixture(&[ColumnType::Text]);
        snapshot.relations[0].columns.clear();
        assert!(has(&policy, &snapshot, "does not exist"));
        let (policy, mut snapshot) = fixture(&[ColumnType::Text]);
        snapshot.relations[0].kind = RelationKind::View;
        assert!(has(&policy, &snapshot, "Table relation"));
    }
    #[test]
    fn rejects_unsafe_types_and_mixed_families() {
        for (ty, message) in [
            (ColumnType::Int2, "too few values"),
            (ColumnType::Bool, "mask it instead"),
            (ColumnType::Enum("private_type".into()), "mask it instead"),
            (ColumnType::Numeric, "type not supported"),
        ] {
            let (policy, snapshot) = fixture(&[ty]);
            assert!(has(&policy, &snapshot, message));
        }
        let (policy, snapshot) = fixture(&[ColumnType::Text, ColumnType::Int8]);
        assert!(has(&policy, &snapshot, "one type family"));
    }
    #[test]
    fn range_size_family_and_bounds() {
        let (mut policy, snapshot) = fixture(&[ColumnType::Int4]);
        let settings = policy.domains.get_mut(&DomainName("email".into())).unwrap();
        settings.range = Some(TypeRange {
            min: 0,
            max: (1 << 20) - 1,
        });
        assert!(validate(&policy, &snapshot).is_ok());
        policy
            .domains
            .get_mut(&DomainName("email".into()))
            .unwrap()
            .range = Some(TypeRange { min: 0, max: 3 });
        assert!(has(&policy, &snapshot, "at least 2^20"));
        policy
            .domains
            .get_mut(&DomainName("email".into()))
            .unwrap()
            .range = Some(TypeRange {
            min: i32::MIN.into(),
            max: i64::from(i32::MAX) + 1,
        });
        assert!(has(&policy, &snapshot, "type bounds"));
        let (mut policy, snapshot) = fixture(&[ColumnType::Text]);
        policy
            .domains
            .get_mut(&DomainName("email".into()))
            .unwrap()
            .range = Some(TypeRange {
            min: 0,
            max: i64::MAX,
        });
        assert!(has(&policy, &snapshot, "range requires"));
        let (mut policy, snapshot) = fixture(&[ColumnType::Int8]);
        policy
            .domains
            .get_mut(&DomainName("email".into()))
            .unwrap()
            .range = Some(TypeRange {
            min: i64::MIN,
            max: i64::MAX,
        });
        assert!(validate(&policy, &snapshot).is_ok());
    }
    #[test]
    fn non_text_placeholder() {
        let (mut policy, snapshot) = fixture(&[ColumnType::Int8]);
        *policy.columns.values_mut().next().unwrap() = Treatment::Masked {
            placeholder: Some("redacted".into()),
        };
        assert!(has(&policy, &snapshot, "NULL placeholder"));
    }
    #[test]
    fn temporal_ranges_accept_finite_bounds_and_reject_outside() {
        for (ty, min, max) in [
            (ColumnType::Date, -730_119, 2_921_939),
            (
                ColumnType::Timestamp,
                -730_119 * 86_400_000_000,
                2_921_940 * 86_400_000_000 - 1,
            ),
            (
                ColumnType::Timestamptz,
                -730_119 * 86_400_000_000,
                2_921_940 * 86_400_000_000 - 1,
            ),
        ] {
            let (mut policy, snapshot) = fixture(&[ty]);
            let domain = DomainName("email".into());
            policy.domains.get_mut(&domain).unwrap().range = Some(TypeRange { min, max });
            assert!(validate(&policy, &snapshot).is_ok());
            policy.domains.get_mut(&domain).unwrap().range = Some(TypeRange { min: min - 1, max });
            assert!(has(&policy, &snapshot, "type bounds"));
            policy.domains.get_mut(&domain).unwrap().range = Some(TypeRange { min, max: max + 1 });
            assert!(has(&policy, &snapshot, "type bounds"));
        }
    }
    #[test]
    fn all_fpe_families_accept_defaults_and_enforce_minimum_range() {
        for ty in [
            ColumnType::Int4,
            ColumnType::Int8,
            ColumnType::Date,
            ColumnType::Timestamp,
            ColumnType::Timestamptz,
        ] {
            let (mut policy, snapshot) = fixture(&[ty]);
            assert!(validate(&policy, &snapshot).is_ok());
            let domain = DomainName("email".into());
            policy.domains.get_mut(&domain).unwrap().range = Some(TypeRange {
                min: 0,
                max: (1 << 20) - 2,
            });
            assert!(has(&policy, &snapshot, "at least 2^20"));
            policy.domains.get_mut(&domain).unwrap().range = Some(TypeRange {
                min: 0,
                max: (1 << 20) - 1,
            });
            assert!(validate(&policy, &snapshot).is_ok());
        }
    }
    #[test]
    fn dependent_rule_is_named_and_view_is_allowed() {
        let (policy, mut snapshot) = fixture(&[ColumnType::Text]);
        snapshot.dependents.push(DependentObject {
            kind: DependentKind::Rule,
            name: "audit_email".into(),
            reads: policy.columns.keys().cloned().collect(),
            writes_table: None,
        });
        assert!(has(
            &policy,
            &snapshot,
            "table public.customers: rule audit_email reads blind column c0; Nunya cannot see what it copies: show c0 or remove the rule"
        ));
        snapshot.dependents[0].kind = DependentKind::View;
        assert!(validate(&policy, &snapshot).is_ok());
    }
    #[test]
    fn unused_domains_are_ignored_and_errors_aggregate() {
        let (mut policy, mut snapshot) = fixture(&[ColumnType::Bool, ColumnType::Int2]);
        policy.domains.insert(
            DomainName("unused".into()),
            DomainSettings {
                text_padding: Default::default(),
                tokenize: TokenizeSetting::Off,
                range: Some(TypeRange { min: 2, max: 1 }),
            },
        );
        let errors = validate(&policy, &snapshot).unwrap_err();
        assert_eq!(errors.len(), 3);
        snapshot.relations[0]
            .columns
            .iter_mut()
            .for_each(|c| c.ty = ColumnType::Text);
        assert!(validate(&policy, &snapshot).is_ok());
    }

    #[test]
    fn show_is_validated_like_an_absent_column() {
        let policy = Policy {
            retired_domains: Default::default(),
            json_filters: Default::default(),
            allow_masked_key_writes: Default::default(),
            columns: [(
                ColumnRef {
                    schema: "missing".into(),
                    table: "missing".into(),
                    column: "missing".into(),
                },
                Treatment::Show,
            )]
            .into(),
            domains: BTreeMap::new(),
            snapshot_max_age_ms: 60000,
            readlog: super::super::ReadLogSink::Stdout,
        };
        assert!(validate(&policy, &Snapshot::new(vec![], vec![], vec![], 0)).is_ok());
    }
    fn linked(types: &[ColumnType], declared: bool) -> (PolicyDocument, Snapshot) {
        let (mut policy, snapshot) = fixture(types);
        let fields = policy.columns.keys().take(2).cloned().collect();
        policy.columns.clear();
        (
            PolicyDocument {
                file_readlog: None,
                file_snapshot_max_age_ms: None,
                policy,
                version: super::super::PolicyVersion::V2,
                route_default: super::super::RouteDefault::Tokenize,
                json_paths: vec![],
                links: vec![super::super::LinkRule {
                    fields,
                    domain: declared.then(|| DomainName("email".into())),
                }],
            },
            snapshot,
        )
    }
    fn link_has(doc: &PolicyDocument, snapshot: &Snapshot, text: &str) -> bool {
        validate_links(doc, snapshot)
            .unwrap_err()
            .iter()
            .any(|error| error.message.starts_with("link") && error.message.contains(text))
    }
    #[test]
    fn missing_json_path_columns_are_errors_once_per_column() {
        let (mut doc, snapshot) = linked(&[ColumnType::Text], false);
        doc.links.clear();
        let column = ColumnRef { schema: "public".into(), table: "customers".into(), column: "doc".into() };
        doc.policy.columns.insert(column.clone(), Treatment::Show);
        for key in ["a", "b"] {
            doc.json_paths.push(super::super::JsonPathRule {
                column: column.clone(),
                path: vec![super::super::PathSegment::Key(key.into())],
                treatment: super::super::JsonPathTreatment::Masked,
            });
        }
        let errors = validate_document(&doc, &snapshot, &super::super::bindings::RouteBindings::default()).unwrap_err();
        assert_eq!(errors.len(), 1);
        assert_eq!(errors[0].message, "column public.customers.doc: column does not exist in snapshot");
    }

    #[test]
    fn links_require_existing_columns() {
        let (doc, mut snapshot) = linked(&[ColumnType::Text, ColumnType::Text], false);
        snapshot.relations[0].columns.pop();
        assert!(link_has(&doc, &snapshot, "does not exist"));
    }
    #[test]
    fn links_require_supported_codecs() {
        for ty in [ColumnType::Bool, ColumnType::Jsonb, ColumnType::Int2] {
            let (doc, snapshot) = linked(&[ty.clone(), ty], false);
            assert!(link_has(&doc, &snapshot, "no supported codec"));
        }
    }
    #[test]
    fn links_refuse_every_fpe_family() {
        for ty in [ColumnType::Int4, ColumnType::Int8, ColumnType::Uuid, ColumnType::Date,
            ColumnType::Timestamp, ColumnType::Timestamptz] {
            let (doc, snapshot) = linked(&[ty.clone(), ty], false);
            assert!(link_has(&doc, &snapshot, "only text fields can be linked"));
        }
    }
    #[test]
    fn links_require_one_family() {
        let (doc, snapshot) = linked(&[ColumnType::Text, ColumnType::Int8], false);
        assert!(link_has(&doc, &snapshot, "one type family"));
    }
    #[test]
    fn links_accept_textual_family_and_unlisted_fields() {
        for declared in [false, true] {
            let (doc, snapshot) =
                linked(&[ColumnType::Varchar(Some(12)), ColumnType::Text], declared);
            assert!(validate_links(&doc, &snapshot).is_ok());
        }
    }
    #[test]
    fn links_refuse_conflicting_explicit_treatments() {
        for treatment in [
            Treatment::Show,
            Treatment::Masked { placeholder: None },
            Treatment::Blind {
                domain: DomainName("other".into()),
            },
        ] {
            let (mut doc, snapshot) = linked(&[ColumnType::Text, ColumnType::Text], true);
            doc.policy
                .columns
                .insert(doc.links[0].fields[0].clone(), treatment);
            assert!(link_has(
                &doc,
                &snapshot,
                "explicit column treatment conflicts"
            ));
        }
    }
    #[test]
    fn links_accept_only_matching_explicit_blind_domain() {
        for declared in [false, true] {
            let (mut doc, snapshot) = linked(&[ColumnType::Text, ColumnType::Text], declared);
            doc.policy.columns.insert(
                doc.links[0].fields[0].clone(),
                Treatment::Blind {
                    domain: DomainName("email".into()),
                },
            );
            assert_eq!(validate_links(&doc, &snapshot).is_ok(), declared);
        }
    }
    #[test]
    fn links_refuse_json_path_on_linked_column() {
        let (mut doc, snapshot) = linked(&[ColumnType::Text, ColumnType::Text], false);
        doc.json_paths.push(super::super::JsonPathRule {
            column: doc.links[0].fields[0].clone(),
            path: vec![],
            treatment: super::super::JsonPathTreatment::Masked,
        });
        assert!(link_has(&doc, &snapshot, "json_path conflicts"));
    }
    #[test]
    fn links_include_other_explicit_domain_columns_in_family_check() {
        for ty in [ColumnType::Int8, ColumnType::Varchar(None)] {
            let (mut doc, snapshot) =
                linked(&[ColumnType::Text, ColumnType::Text, ty.clone()], true);
            doc.policy.columns.insert(
                ColumnRef {
                    schema: "public".into(),
                    table: "customers".into(),
                    column: "c2".into(),
                },
                Treatment::Blind {
                    domain: DomainName("email".into()),
                },
            );
            assert_eq!(validate_links(&doc, &snapshot).is_ok(), ty.is_textual());
        }
    }
}

/// Generated-column inheritance and validation over the loaders' generic schema.
#[cfg(test)]
mod generated_tests {
    use super::*;
    use crate::{
        policy::{
            RouteDefault,
            bindings::{RouteBindings, project_fresh},
            effective::{Effective, Origin, effective_all},
            file::parse_policy_document,
        },
        schema::{Column, DependentObject, pg, spanner_gsql, spanner_pg},
    };
    fn default_doc() -> PolicyDocument {
        parse_policy_document(std::str::from_utf8(crate::first_run::DEFAULT_POLICY).unwrap()).unwrap()
    }
    fn column(schema: &str, table: &str, column: &str) -> ColumnRef {
        ColumnRef { schema: schema.into(), table: table.into(), column: column.into() }
    }
    fn coupons(column: &str) -> ColumnRef {
        self::column("public", "coupons", column)
    }
    fn messages(result: Result<Vec<PolicyWarning>, Vec<PolicyError>>) -> Vec<String> {
        result.unwrap_err().into_iter().map(|e| e.message).collect()
    }
    async fn loaded() -> Vec<Snapshot> {
        vec![
            spanner_gsql::tests::generated_snapshot().await,
            spanner_pg::tests::generated_snapshot().await,
            pg::tests::generated_snapshot(),
        ]
    }

    #[tokio::test]
    async fn default_policy_serves_generated_columns_blind_in_their_own_domains() {
        let doc = default_doc();
        assert_eq!(doc.route_default, RouteDefault::Tokenize);
        for snapshot in loaded().await {
            let schema = snapshot.relations[0].schema.clone();
            assert_eq!(check_route(&doc, &snapshot).unwrap(), vec![]);
            let served = served_dependents(&doc, &snapshot, &project_fresh(&doc, &snapshot)).unwrap();
            for (table, generated, source) in [
                ("coupons", "code_lower", "code"),
                ("events", "kind", "payload"),
                ("people", "full_name", "first_name"),
            ] {
                let generated = column(&schema, table, generated);
                let domain = served.domain_of(&generated).expect("generated column is blind");
                assert_ne!(served.domain_of(&column(&schema, table, source)), Some(domain));
            }
            // An unlisted JSON column has no codec, but its generated text value does.
            assert_eq!(
                served.treatment(&column(&schema, "events", "payload")),
                Some(&Treatment::Masked { placeholder: None })
            );
        }
    }

    #[tokio::test]
    async fn generated_columns_take_the_strictest_class_they_read() {
        let snapshot = pg::tests::generated_snapshot();
        let fresh = |doc: &PolicyDocument| project_fresh(doc, &snapshot);
        // Masked beats blind: code is masked, so code_lower is withheld too.
        let mut doc = default_doc();
        doc.policy.columns.insert(coupons("code"), Treatment::Masked { placeholder: Some("x".into()) });
        let all = effective_all(&doc, &snapshot, &fresh(&doc));
        assert_eq!(all[&coupons("code_lower")], (Effective::Masked { placeholder: None }, Origin::Generated));
        assert!(check_route(&doc, &snapshot).is_ok());
        // Under the show default nothing protected is read, so it stays shown.
        doc.route_default = RouteDefault::Show;
        doc.policy.columns.clear();
        let all = effective_all(&doc, &snapshot, &RouteBindings::default());
        assert_eq!(all[&coupons("code_lower")], (Effective::Show, Origin::RouteDefault));
        // A blind source under the show default: tokenized in its own private
        // domain when one is bound, otherwise withheld.
        let domain = DomainName("codes".into());
        doc.policy.domains.insert(domain.clone(), crate::policy::DomainSettings {
            text_padding: Default::default(),
            tokenize: crate::policy::TokenizeSetting::Off,
            range: None,
        });
        doc.policy.columns.insert(coupons("code"), Treatment::Blind { domain: domain.clone() });
        let all = effective_all(&doc, &snapshot, &RouteBindings::default());
        assert_eq!(all[&coupons("code_lower")], (Effective::Masked { placeholder: None }, Origin::Generated));
        let mut tokenize = doc.clone();
        tokenize.route_default = RouteDefault::Tokenize;
        let bound = fresh(&tokenize);
        let all = effective_all(&doc, &snapshot, &bound);
        assert!(matches!(&all[&coupons("code_lower")],
            (Effective::BlindPrivate { domain: own }, Origin::Generated) if *own != domain));
        assert!(check_route(&doc, &snapshot).is_ok());
    }

    #[test]
    fn inheritance_follows_generated_columns_transitively() {
        let mut snapshot = pg::tests::generated_snapshot();
        snapshot.relations[0].columns.push(Column {
            name: "code_key".into(),
            ty: ColumnType::Text,
            nullable: true,
            generated: Some("upper(code_lower)".into()),
            default: None,
        });
        snapshot.dependents.push(DependentObject {
            kind: DependentKind::GeneratedColumn,
            name: "public.coupons.code_key".into(),
            reads: vec![coupons("code_lower")],
            writes_table: None,
        });
        let mut doc = default_doc();
        doc.route_default = RouteDefault::Show;
        doc.policy.columns.insert(coupons("code"), Treatment::Masked { placeholder: None });
        let all = effective_all(&doc, &snapshot, &RouteBindings::default());
        assert_eq!(all[&coupons("code_key")], (Effective::Masked { placeholder: None }, Origin::Generated));
        // Showing the middle column explicitly is refused, and so is the end.
        doc.policy.columns.insert(coupons("code_key"), Treatment::Show);
        assert_eq!(messages(check_route(&doc, &snapshot)), [
            "table public.coupons: generated column code_key reads masked column code but is shown by its show rule; remove its show rule so it inherits masked, or show code",
        ]);
    }

    #[test]
    fn explicit_rules_weaker_than_a_read_column_are_refused() {
        let snapshot = pg::tests::generated_snapshot();
        let mut doc = default_doc();
        doc.policy.columns.insert(coupons("code_lower"), Treatment::Show);
        let expected = "table public.coupons: generated column code_lower reads blind column code but is shown by its show rule; remove its show rule so it inherits blind, or show code";
        assert_eq!(messages(check_route(&doc, &snapshot)), [expected]);
        // Showing the source too makes the rule safe.
        doc.policy.columns.insert(coupons("code"), Treatment::Show);
        assert!(check_route(&doc, &snapshot).is_ok());
        // A blind rule reading a masked column is weaker as well.
        let domain = DomainName("codes".into());
        doc.policy.domains.insert(domain.clone(), crate::policy::DomainSettings {
            text_padding: Default::default(),
            tokenize: crate::policy::TokenizeSetting::Off,
            range: None,
        });
        doc.policy.columns.insert(coupons("code"), Treatment::Masked { placeholder: None });
        doc.policy.columns.insert(coupons("code_lower"), Treatment::Blind { domain });
        assert_eq!(messages(check_route(&doc, &snapshot)), [
            "table public.coupons: generated column code_lower reads masked column code but is blind by its blind rule; remove its blind rule so it inherits masked, or make code blind",
        ]);
        // A stricter rule than its reads is always accepted.
        doc.policy.columns.insert(coupons("code_lower"), Treatment::Masked { placeholder: None });
        assert!(check_route(&doc, &snapshot).is_ok());
    }

    #[test]
    fn constrained_protected_columns_warn_by_name() {
        use crate::schema::{ConstraintCoverage, ConstraintKind};
        let constraint = |kind, name: &str, columns: &[&str], other: Vec<ColumnRef>| ConstraintCoverage {
            schema: "public".into(),
            table: "coupons".into(),
            kind,
            name: name.into(),
            columns: columns.iter().map(|c| (*c).to_owned()).collect(),
            other,
            inexact: false,
            nulls_equal: false,
            paired: false,
        };
        let snapshot = pg::tests::generated_snapshot().with_constraints(vec![
            constraint(ConstraintKind::PrimaryKey, "coupons_pkey", &["id"], vec![]),
            constraint(ConstraintKind::Unique, "coupons_code_key", &["code"], vec![]),
            constraint(ConstraintKind::FkReferencing, "coupons_owner_fkey", &["code_lower"], vec![column("public", "people", "first_name")]),
        ]);
        let mut doc = default_doc();
        doc.route_default = RouteDefault::Show;
        doc.policy.columns.insert(coupons("code"), Treatment::Masked { placeholder: None });
        let warnings: Vec<_> = check_route(&doc, &snapshot).unwrap().into_iter().map(|w| w.message).collect();
        assert_eq!(warnings, [
            "masked column public.coupons.code is covered by unique constraint coupons_code_key; writes other than NULL or DEFAULT are refused",
            "masked column public.coupons.code_lower is covered by foreign key constraint coupons_owner_fkey; writes other than NULL or DEFAULT are refused",
        ]);
        // The default policy tokenizes each unlisted column in its own domain:
        // a single-column key is a same-domain equality, a foreign key between
        // two private domains is not, and code_lower stands for code, which it reads.
        let warnings: Vec<_> = check_route(&default_doc(), &snapshot).unwrap().into_iter().map(|w| w.message).collect();
        assert_eq!(warnings, [
            "blind column public.coupons.code_lower is covered by foreign key constraint coupons_owner_fkey; token writes to it are refused",
            "blind column public.coupons.code is covered by foreign key constraint coupons_owner_fkey; token writes to it are refused",
        ]);
        // A NULL-equal unique constraint refuses NULL too, and is the one named.
        let mut equal = snapshot.constraints.clone();
        for c in &mut equal {
            c.nulls_equal = c.name == "coupons_code_key";
        }
        equal.push(constraint(ConstraintKind::Check, "coupons_a_check", &["code"], vec![]));
        let snapshot = snapshot.with_constraints(equal);
        let warnings: Vec<_> = check_route(&doc, &snapshot).unwrap().into_iter().map(|w| w.message).collect();
        assert_eq!(warnings[0], "masked column public.coupons.code is covered by unique constraint coupons_code_key; every write to it is refused, including NULL, DEFAULT and leaving it out, because the constraint treats NULLs as equal");
        assert_eq!(warnings.len(), 2);
        // A key mixing a plain column with a blind one accepts tokens, so it
        // does not warn; a check over the blind column still does.
        let mixed = pg::tests::generated_snapshot().with_constraints(vec![
            constraint(ConstraintKind::PrimaryKey, "coupons_pkey", &["id", "code"], vec![]),
        ]);
        let domain = crate::policy::DomainName("codes".into());
        let mut doc = default_doc();
        doc.route_default = RouteDefault::Show;
        doc.policy.domains.insert(domain.clone(), crate::policy::DomainSettings {
            text_padding: Default::default(),
            tokenize: crate::policy::TokenizeSetting::Off,
            range: None,
        });
        doc.policy.columns.insert(coupons("code"), Treatment::Blind { domain });
        assert!(check_route(&doc, &mixed).unwrap().is_empty());
        let mut checked = mixed.constraints.clone();
        checked.push(constraint(ConstraintKind::Check, "coupons_code_check", &["code"], vec![]));
        let warnings: Vec<_> = check_route(&doc, &mixed.with_constraints(checked)).unwrap().into_iter().map(|w| w.message).collect();
        assert_eq!(warnings, [
            "blind column public.coupons.code is covered by check constraint coupons_code_check; token writes to it are refused",
        ]);
    }

    #[test]
    fn default_trigger_and_rls_are_advisory_and_keep_every_column_protected() {
        let mut snapshot = pg::tests::generated_snapshot();
        for kind in [DependentKind::Trigger, DependentKind::Policy] {
            snapshot.dependents.push(DependentObject {
                kind, name: "public.coupons.audit_or_filter".into(),
                reads: vec![coupons("code")], writes_table: None,
            });
        }
        let doc = default_doc();
        let warnings = check_route(&doc, &snapshot).unwrap();
        assert_eq!(warnings.len(), 2);
        assert!(warnings[0].message.contains("opaque bodies and side effects cannot be analysed"));
        assert!(warnings[1].message.contains("upstream row visibility and write acceptance may depend on protected values"));
        let served = served_dependents(&doc, &snapshot, &project_fresh(&doc, &snapshot)).unwrap();
        assert!(snapshot.relations.iter().flat_map(|r| r.columns.iter().map(|c|
            column(&r.schema, &r.name, &c.name))).all(|c|
            matches!(served.treatment(&c), Some(Treatment::Blind { .. } | Treatment::Masked { .. }))));
        snapshot.dependents.push(DependentObject {
            kind: DependentKind::Rule, name: "unsafe_rewrite".into(),
            reads: vec![coupons("code")], writes_table: None,
        });
        assert!(messages(check_route(&doc, &snapshot))[0].contains("rule unsafe_rewrite reads blind column code"));
    }

    #[test]
    fn dependents_errors_are_one_line_per_column_grouped_by_table() {
        let mut snapshot = pg::tests::generated_snapshot();
        for (table, read) in [("people", "last_name"), ("coupons", "code"), ("people", "first_name")] {
            snapshot.dependents.push(DependentObject {
                kind: DependentKind::Rule,
                name: format!("audit_{table}"),
                reads: vec![column("public", table, read)],
                writes_table: None,
            });
        }
        let errors = messages(check_route(&default_doc(), &snapshot));
        assert_eq!(errors, [
            "table public.coupons: rule audit_coupons reads blind column code; Nunya cannot see what it copies: show code or remove the rule",
            "table public.people: rule audit_people reads blind column first_name; Nunya cannot see what it copies: show first_name or remove the rule",
            "table public.people: rule audit_people reads blind column last_name; Nunya cannot see what it copies: show last_name or remove the rule",
        ]);
        assert!(errors.iter().all(|e| !e.contains('\n')));
    }
}
