//! Pure fail-closed policy checks.
use super::*;
use crate::{
    error::Refusal,
    policy::{Policy, TokenizeSetting, Treatment},
    schema::{ConstraintCoverage, Snapshot},
};
use std::collections::{BTreeMap, BTreeSet};
fn refusal(code: NyCode) -> Refusal {
    Refusal::new(code, "resolved statement violates policy")
}
fn ty(snapshot: &Snapshot, col: &ColumnRef) -> Result<ColumnType, Refusal> {
    snapshot
        .column(col)
        .map(|c| c.ty.clone())
        .ok_or_else(|| refusal(NyCode::NotAnalysable))
}
fn source(value: &ValueSource, snapshot: &Snapshot) -> Result<(), Refusal> {
    match value {
        ValueSource::Column {
            column,
            label: Label::Blind(_) | Label::Masked,
        } => {
            ty(snapshot, column)?;
        }
        ValueSource::Column {
            label: Label::Plain | Label::Tainted,
            ..
        }
        | ValueSource::Param(_)
        | ValueSource::ArrayParam(_)
        | ValueSource::Literal { .. }
        | ValueSource::NonTokenText
        | ValueSource::Null
        | ValueSource::JsonLeaf(_)
        | ValueSource::Computed(_)
        | ValueSource::Generated => {}
    }
    Ok(())
}
fn blind(
    value: &ValueSource,
    domain: &DomainName,
    ty: ColumnType,
    inputs: &mut Vec<InputRewrite>,
) -> Result<(), Refusal> {
    match value {
        ValueSource::Param(index) => inputs.push(InputRewrite::DecryptParam {
            index: *index,
            domain: domain.clone(),
            ty,
        }),
        ValueSource::ArrayParam(index) => inputs.push(InputRewrite::DecryptParam {
            index: *index,
            domain: domain.clone(),
            ty: ColumnType::Array(Box::new(ty)),
        }),
        ValueSource::Literal { span, .. } => {
            // These permutations have no token marker: a pasted plaintext UUID
            // or date would silently decode as another value. Require a token
            // bind parameter, including when a literal has an explicit cast.
            if matches!(
                ty,
                ColumnType::Uuid | ColumnType::Date | ColumnType::Timestamp | ColumnType::Timestamptz
            ) {
                return Err(refusal(NyCode::BlindOperation));
            }
            inputs.push(InputRewrite::DecryptLiteral {
                span: span.clone(),
                domain: domain.clone(),
                ty,
            });
        }
        ValueSource::JsonLeaf(other) | ValueSource::Column {
            label: Label::Blind(other),
            ..
        } => {
            if domain != other {
                return Err(refusal(NyCode::TokenOutsideDomain));
            }
        }
        ValueSource::NonTokenText if ty.is_textual() => {
            return Err(refusal(NyCode::TokenNotValid));
        }
        ValueSource::NonTokenText | ValueSource::Column {
            label: Label::Plain | Label::Masked | Label::Tainted,
            ..
        }
        | ValueSource::Computed(_)
        | ValueSource::Generated
        | ValueSource::Null => return Err(refusal(NyCode::BlindOperation)),
    }
    Ok(())
}
/// What a write stores in its column, as far as constraint checks are concerned.
enum Written {
    /// NULL, or DEFAULT (lowered as NULL): nothing the caller chose.
    Nothing,
    /// A token (or same-domain blind value) of the column's domain.
    Token,
    /// A bare server-side generator: never NULL, and not a value the caller
    /// chose.
    Generated,
    /// Any other value, including every computed expression.
    Chosen,
}
fn written(write: &WriteTarget) -> Written {
    match (&write.label, &write.value) {
        (_, ValueSource::Null) => Written::Nothing,
        (_, ValueSource::Generated) => Written::Generated,
        (Label::Blind(_), ValueSource::Param(_) | ValueSource::Literal { .. }) => Written::Token,
        (
            Label::Blind(domain),
            ValueSource::Column {
                label: Label::Blind(other),
                ..
            }
            | ValueSource::JsonLeaf(other),
        ) if domain == other => Written::Token,
        _ => Written::Chosen,
    }
}
/// Protection for constraint checks only; unlisted is masked. An explicit
/// opt-in accepts disclosure for this column alone. All involved columns,
/// including generated sources and both FK sides, still participate.
#[derive(Clone, PartialEq)]
enum Protection<'a> {
    Plain,
    Blind(&'a DomainName),
    Masked,
}
fn protection<'a>(policy: &'a Policy, column: &ColumnRef) -> Protection<'a> {
    if policy.json_filter(column).is_some() {
        return Protection::Masked;
    }
    if policy.allows_masked_key_writes(column) {
        return Protection::Plain;
    }
    match policy.treatment(column) {
        Some(Treatment::Show) => Protection::Plain,
        Some(Treatment::Blind { domain }) => Protection::Blind(domain),
        Some(Treatment::Masked { .. }) | None => Protection::Masked,
    }
}
fn column_name(c: &ColumnRef) -> String {
    format!("{}.{}", c.table, c.column)
}
/// A constraint as the guards judge it: every generated column it involves
/// stands for the columns that column reads, transitively (or every column of
/// its table when its reads are unknown), so writing a source column counts
/// as writing into the constraint.
struct Coverage<'a> {
    constraint: &'a ConstraintCoverage,
    /// The constraint's own columns, then the sources of its generated ones.
    columns: Vec<ColumnRef>,
    /// The other side of a foreign key, expanded the same way.
    other: Vec<ColumnRef>,
    /// For a column covered only through a generated column, that column.
    via: BTreeMap<ColumnRef, ColumnRef>,
    /// One group per column of the constraint's own side: the column, with
    /// the columns it reads when it is generated.
    keys: Vec<Vec<ColumnRef>>,
    /// For a foreign key whose column pairing is known, one group per pair:
    /// the column on this side and the one it is compared with, each with
    /// the columns it reads when it is generated.
    pairs: Option<Vec<Vec<ColumnRef>>>,
}
impl Coverage<'_> {
    fn covers(&self, column: &ColumnRef) -> bool {
        self.columns.contains(column)
    }
    fn involved(&self) -> impl Iterator<Item = &ColumnRef> {
        self.columns.iter().chain(&self.other)
    }
    /// The written column as messages name it, with the generated column
    /// through which the constraint covers it.
    fn subject(&self, column: &ColumnRef) -> String {
        match self.via.get(column) {
            Some(generated) => format!(
                "{} (read by generated column {})",
                column_name(column),
                column_name(generated)
            ),
            None => column_name(column),
        }
    }
}
/// Every constraint of the snapshot with its generated columns expanded.
fn coverages(snapshot: &Snapshot) -> Vec<Coverage<'_>> {
    let any_generated = snapshot
        .relations
        .iter()
        .any(|r| r.columns.iter().any(|c| c.generated.is_some()));
    let closure = if any_generated {
        snapshot.generated_closure()
    } else {
        BTreeMap::new()
    };
    let expand = |columns: Vec<ColumnRef>, via: &mut BTreeMap<ColumnRef, ColumnRef>| {
        let mut seen: BTreeSet<ColumnRef> = columns.iter().cloned().collect();
        let mut out = columns.clone();
        for column in &columns {
            for source in closure.get(column).into_iter().flatten() {
                if seen.insert(source.clone()) {
                    out.push(source.clone());
                    via.insert(source.clone(), column.clone());
                }
            }
        }
        out
    };
    let reads = |column: &ColumnRef| -> Vec<ColumnRef> {
        std::iter::once(column.clone())
            .chain(closure.get(column).into_iter().flatten().cloned())
            .collect()
    };
    snapshot
        .constraints
        .iter()
        .map(|constraint| {
            let own: Vec<ColumnRef> = constraint.column_refs().collect();
            // A single-column key pairs its two columns whatever the loader knows.
            let pairs = (constraint.kind.is_foreign_key()
                && !own.is_empty()
                && own.len() == constraint.other.len()
                && (constraint.paired || own.len() == 1))
                .then(|| {
                    own.iter()
                        .zip(&constraint.other)
                        .map(|(this, that)| {
                            let mut group = reads(this);
                            group.extend(reads(that));
                            group
                        })
                        .collect()
                });
            let keys = own.iter().map(&reads).collect();
            let mut via = BTreeMap::new();
            let columns = expand(own, &mut via);
            let other = expand(constraint.other.clone(), &mut BTreeMap::new());
            Coverage {
                constraint,
                columns,
                other,
                via,
                keys,
                pairs,
            }
        })
        .collect()
}
fn masked_refusal(write: &ColumnRef, coverage: &Coverage, masked: Option<&ColumnRef>) -> Refusal {
    let constraint = coverage.constraint;
    let over = match masked {
        Some(masked) => format!("over masked column {}", column_name(masked)),
        None => "whose referenced columns are unknown".into(),
    };
    Refusal::with_detail(
        NyCode::MaskedExpression,
        "constraint guess oracle",
        format!(
            "column {} is covered by {} constraint {} {over}; a chosen value would confirm guesses of stored values",
            coverage.subject(write),
            constraint.kind.word(),
            constraint.name,
        ),
    )
}
/// Whether a primary key or unique constraint compares NULLs as equal values,
/// so a stored NULL conflicts with a written one.
fn null_equal(constraint: &ConstraintCoverage) -> bool {
    constraint.nulls_equal
        && matches!(
            constraint.kind,
            crate::schema::ConstraintKind::PrimaryKey | crate::schema::ConstraintKind::Unique
        )
}
/// Refuse NULL, DEFAULT or an omitted value in a column of a NULL-equal key
/// or unique constraint over a masked column: whether it conflicts confirms
/// which stored masked values are NULL, which masking otherwise hides.
fn null_guard(column: &ColumnRef, coverage: &Coverage, policy: &Policy) -> Result<(), Refusal> {
    let constraint = coverage.constraint;
    if !null_equal(constraint) {
        return Ok(());
    }
    let Some(masked) = coverage
        .columns
        .iter()
        .find(|c| protection(policy, c) == Protection::Masked)
    else {
        return Ok(());
    };
    Err(Refusal::with_detail(
        NyCode::MaskedExpression,
        "constraint guess oracle",
        format!(
            "column {} is covered by {} constraint {} over masked column {}, which treats NULLs as equal; a NULL, DEFAULT or omitted value would confirm guesses of stored values",
            coverage.subject(column),
            constraint.kind.word(),
            constraint.name,
            column_name(masked),
        ),
    ))
}
/// Whether a constraint over no masked column lacking opt-in, whose columns
/// are known on both sides, may compare written values with stored ones: either it
/// involves only plain columns, or it is an exact equality in which every
/// comparison is one a reader could already make.
///
/// A plain column in a key adds only plain equality, which reads already
/// allow, and a blind column compared with a column blind in the same domain
/// compares plaintexts the caller could already match by token equality. So a
/// primary key or unique constraint accepts plain values with any blind
/// columns alongside, and tokens (`token`) when its blind columns share one
/// domain and each generated column in it reads only columns of its own
/// treatment; a foreign key accepts both when each referencing column and the
/// column it references are both plain or both blind in one domain (with the
/// columns a generated column reads judged with it), or, when the pairing is
/// unknown, when every column on both sides is blind in one domain. Check,
/// exclusion, expression and partial index constraints over a blind column
/// never do.
fn equality_allowed(coverage: &Coverage, policy: &Policy, token: bool) -> bool {
    use crate::schema::ConstraintKind;
    let constraint = coverage.constraint;
    let protections: Vec<_> = coverage.involved().map(|c| protection(policy, c)).collect();
    if protections.contains(&Protection::Masked) {
        return false;
    }
    if protections.iter().all(|p| *p == Protection::Plain) {
        return true;
    }
    if constraint.inexact {
        return false;
    }
    // Whether every entry is plain, or every one blind in one domain.
    let uniform = |group: &[Protection]| group.first().is_some_and(|first| group.iter().all(|p| p == first));
    let uniform_columns =
        |group: &[ColumnRef]| uniform(&group.iter().map(|c| protection(policy, c)).collect::<Vec<_>>());
    match constraint.kind {
        ConstraintKind::PrimaryKey | ConstraintKind::Unique => {
            let blind: Vec<_> = protections
                .iter()
                .filter(|p| matches!(p, Protection::Blind(_)))
                .cloned()
                .collect();
            !token || (uniform(&blind) && coverage.keys.iter().all(|group| uniform_columns(group)))
        }
        ConstraintKind::FkReferencing | ConstraintKind::FkReferenced => match &coverage.pairs {
            Some(pairs) => pairs.iter().all(|group| uniform_columns(group)),
            None => uniform(&protections),
        },
        ConstraintKind::Check | ConstraintKind::Exclusion => false,
    }
}
fn blind_refusal(write: &ColumnRef, coverage: &Coverage) -> Refusal {
    let constraint = coverage.constraint;
    Refusal::with_detail(
        NyCode::TokenOutsideDomain,
        "constraint guess oracle",
        format!(
            "column {} is covered by {} constraint {}, which is not an equality over columns of one blind domain; a written value would confirm guesses of stored values",
            coverage.subject(write),
            constraint.kind.word(),
            constraint.name,
        ),
    )
}
/// Refuse deleting or rekeying a row that a foreign key references, unless
/// the key involves no masked column and each referencing column and the
/// column it references are both plain or both blind in one domain (see
/// [`equality_allowed`]).
///
/// The referential action (a NO ACTION or RESTRICT error, a CASCADE or SET
/// NULL change in child rows) confirms whether a child value equals the
/// removed key, so it is an oracle whenever either side is protected. The
/// snapshot does not record the action, so every action is treated alike.
fn referenced_guard(coverage: &Coverage, table: &str, policy: &Policy) -> Result<(), Refusal> {
    let constraint = coverage.constraint;
    let involved: Vec<&ColumnRef> = coverage.involved().collect();
    let protections: Vec<_> = involved.iter().map(|c| protection(policy, c)).collect();
    let unresolved = constraint.other.is_empty();
    // A column's opt-in cannot acknowledge an unknown opposite side. Preserve
    // the existing plain-only case, but never waive an unresolved masked FK.
    let unresolved_opt_in = unresolved && involved.iter().any(|c| policy.allows_masked_key_writes(c));
    if !unresolved_opt_in && protections.iter().all(|p| *p == Protection::Plain) {
        return Ok(());
    }
    if !unresolved && equality_allowed(coverage, policy, false) {
        return Ok(());
    }
    // Name a masked referencing column before a masked referenced one.
    let masked = involved
        .iter()
        .zip(&protections)
        .rev()
        .find(|(_, p)| **p == Protection::Masked)
        .map(|(c, _)| *c);
    let name = &constraint.name;
    let effect = "deleting or rekeying a referenced row would confirm guesses of stored values";
    Err(match masked {
        Some(masked) => Refusal::with_detail(
            NyCode::MaskedExpression,
            "constraint guess oracle",
            format!(
                "table {table} is referenced by foreign key constraint {name} over masked column {}; {effect}",
                column_name(masked)
            ),
        ),
        None if unresolved => Refusal::with_detail(
            NyCode::MaskedExpression,
            "constraint guess oracle",
            format!(
                "table {table} may be referenced by foreign key constraint {name} whose columns are unknown; {effect}"
            ),
        ),
        None => Refusal::with_detail(
            NyCode::TokenOutsideDomain,
            "constraint guess oracle",
            format!(
                "table {table} is referenced by foreign key constraint {name}, which is not an equality over columns of one blind domain; {effect}"
            ),
        ),
    })
}
/// Refuse a statement that deletes rows from a table referenced by a foreign
/// key with a protected side. A foreign key whose referenced table could not
/// be resolved may reference any table, so its protected referencing columns
/// refuse every delete.
fn delete_guard(stmt: &ResolvedStatement, policy: &Policy, coverages: &[Coverage]) -> Result<(), Refusal> {
    let Some((schema, table)) = &stmt.deletes_from else {
        return Ok(());
    };
    for coverage in coverages {
        let constraint = coverage.constraint;
        let referenced = constraint.kind == crate::schema::ConstraintKind::FkReferenced
            && constraint.schema == *schema
            && constraint.table == *table;
        let unresolved =
            constraint.kind == crate::schema::ConstraintKind::FkReferencing && constraint.other.is_empty();
        if referenced || unresolved {
            referenced_guard(coverage, table, policy)?;
        }
    }
    Ok(())
}
/// Refuse writes whose constraint checks would compare a caller-influenced
/// value with stored protected values (a membership oracle).
///
/// No value but NULL or DEFAULT may reach any column of a constraint that
/// involves a masked column without its own explicit opt-in (or a foreign
/// key whose other side is unknown). Opt-in affects only the constraint view;
/// ordinary information-flow checks continue to use the masked label.
/// Otherwise a plain value or a token may reach a constraint only as
/// [`equality_allowed`] says: plain values and same-domain tokens into exact
/// keys and unique constraints whose blind columns share one domain (plain
/// values also when they do not), and into foreign keys whose column pairs
/// are each plain on both sides or blind in one domain on both sides; never
/// into a check, exclusion, expression or partial index over a blind column.
/// NULL, DEFAULT and omitted values are allowed, except in a primary key or
/// unique constraint over a masked column that treats NULLs as equal. A bare
/// server-side generator ([`ValueSource::Generated`]) is allowed like DEFAULT,
/// and is never NULL. The referenced side of a foreign key counts only for
/// writes that change an existing row, whatever the new value.
fn constraint_guard(
    stmt: &ResolvedStatement,
    policy: &Policy,
    snapshot: &Snapshot,
) -> Result<(), Refusal> {
    if stmt.writes.is_empty() && stmt.omits.is_empty() && stmt.deletes_from.is_none() {
        return Ok(());
    }
    let coverages = coverages(snapshot);
    delete_guard(stmt, policy, &coverages)?;
    for write in &stmt.writes {
        let written = written(write);
        let token = matches!(written, Written::Token);
        for coverage in coverages.iter().filter(|c| c.covers(&write.column)) {
            let constraint = coverage.constraint;
            if constraint.kind == crate::schema::ConstraintKind::FkReferenced {
                // A referenced key is checked against its children only when
                // an existing row's value changes, never when a new row is
                // inserted; the old value is checked whatever replaces it.
                if !write.replaces {
                    continue;
                }
                referenced_guard(coverage, &write.column.table, policy)?;
            }
            match written {
                Written::Nothing => {
                    null_guard(&write.column, coverage, policy)?;
                    continue;
                }
                // Like DEFAULT, but never NULL, so no NULL-equal rule applies.
                Written::Generated => continue,
                Written::Token | Written::Chosen => {}
            }
            let unresolved = constraint.kind.is_foreign_key() && constraint.other.is_empty();
            let masked = coverage
                .involved()
                .find(|c| protection(policy, c) == Protection::Masked);
            if masked.is_some() || unresolved {
                return Err(masked_refusal(&write.column, coverage, masked));
            }
            if !equality_allowed(coverage, policy, token) {
                return Err(blind_refusal(&write.column, coverage));
            }
        }
    }
    for column in &stmt.omits {
        for coverage in coverages.iter().filter(|c| c.covers(column)) {
            null_guard(column, coverage, policy)?;
        }
    }
    Ok(())
}
/// A masked or blind column whose writes the constraint guard restricts.
pub(crate) struct RestrictedColumn<'a> {
    /// The protected column.
    pub column: ColumnRef,
    /// Whether the column is masked (otherwise blind).
    pub masked: bool,
    /// The first constraint that restricts it, preferring one that also
    /// refuses NULL.
    pub constraint: &'a ConstraintCoverage,
    /// Whether NULL, DEFAULT and omitted values are refused too (a masked
    /// column in a primary key or unique constraint that treats NULLs as equal).
    pub nulls_refused: bool,
}
/// Masked and blind columns whose writes the constraint guard restricts: a
/// masked column covered by any constraint accepts only NULL or DEFAULT (and
/// nothing, not even an omitted value, when that constraint is a key or
/// unique constraint that treats NULLs as equal), and a blind column accepts
/// no token unless every constraint covering it lets tokens in (see
/// [`equality_allowed`]).
pub(crate) fn restricted_columns<'a>(
    policy: &Policy,
    snapshot: &'a Snapshot,
) -> Vec<RestrictedColumn<'a>> {
    let mut seen = BTreeMap::new();
    let mut out: Vec<RestrictedColumn<'a>> = vec![];
    for coverage in coverages(snapshot) {
        let constraint = coverage.constraint;
        let unresolved = constraint.kind.is_foreign_key() && constraint.other.is_empty();
        for column in coverage.columns.iter().cloned() {
            let restricted = match protection(policy, &column) {
                Protection::Plain if policy.allows_masked_key_writes(&column) => {
                    let allowed = !unresolved && equality_allowed(&coverage, policy, false);
                    (!allowed).then_some(true)
                }
                Protection::Plain => None,
                Protection::Masked => Some(true),
                Protection::Blind(_) => {
                    let allowed = !unresolved && equality_allowed(&coverage, policy, true);
                    (!allowed).then_some(false)
                }
            };
            let Some(masked) = restricted else {
                continue;
            };
            let nulls_refused = masked && null_equal(constraint)
                && coverage.columns.iter().any(|c| protection(policy, c) == Protection::Masked);
            match seen.get(&column) {
                None => {
                    seen.insert(column.clone(), out.len());
                    out.push(RestrictedColumn {
                        column,
                        masked,
                        constraint,
                        nulls_refused,
                    });
                }
                Some(&index) if nulls_refused && !out[index].nulls_refused => {
                    out[index].constraint = constraint;
                    out[index].nulls_refused = true;
                }
                Some(_) => {}
            }
        }
    }
    out
}
/// Check resolved information flows and build a deterministic rewrite plan.
pub fn check(
    stmt: &ResolvedStatement,
    policy: &Policy,
    snapshot: &Snapshot,
) -> Result<RewritePlan, Refusal> {
    let mut plan = RewritePlan {
        outputs: vec![],
        inputs: vec![],
        tokenize: None,
    };
    match &stmt.kind {
        StatementKind::Refused(code) => return Err(refusal(*code)),
        StatementKind::Begin
        | StatementKind::Commit
        | StatementKind::Rollback
        | StatementKind::Savepoint
        | StatementKind::ReleaseSavepoint
        | StatementKind::RollbackToSavepoint
        | StatementKind::SessionNoop { .. }
        | StatementKind::Deallocate { .. }
        | StatementKind::DiscardAll => {
            if !stmt.uses.is_empty() || !stmt.writes.is_empty() || !stmt.outputs.is_empty() {
                return Err(refusal(NyCode::NotAnalysable));
            }
            return Ok(plan);
        }
        StatementKind::Tokenize { domain, arg } => {
            match policy.domains.get(domain).map(|s| &s.tokenize) {
                Some(TokenizeSetting::On { .. }) => {}
                Some(TokenizeSetting::Off) | None => {
                    return Err(refusal(NyCode::StatementNotAllowed));
                }
            }
            match arg {
                ValueSource::Param(_) | ValueSource::Literal { .. } => {}
                ValueSource::ArrayParam(_)
                | ValueSource::JsonLeaf(_)
                | ValueSource::Column { .. }
                | ValueSource::NonTokenText
                | ValueSource::Null
                | ValueSource::Computed(_)
                | ValueSource::Generated => {
                    return Err(refusal(NyCode::NotAnalysable));
                }
            }
            if !stmt.uses.is_empty() || !stmt.writes.is_empty() || !stmt.outputs.is_empty() {
                return Err(refusal(NyCode::NotAnalysable));
            }
            plan.tokenize = Some((domain.clone(), arg.clone()));
            return Ok(plan);
        }
        StatementKind::JsonSelect { .. }
        | StatementKind::Select
        | StatementKind::Insert
        | StatementKind::Update
        | StatementKind::Delete => {}
    }
    for usage in &stmt.uses {
        if let UseKind::JsonLeaf { kind } = &usage.kind {
            if !matches!(stmt.kind, StatementKind::Select | StatementKind::JsonSelect { .. }) {
                return Err(refusal(NyCode::MaskedExpression));
            }
            let Label::Blind(domain) = &usage.label else { return Err(refusal(NyCode::MaskedExpression)); };
            match (kind.as_ref(), &usage.context) {
                (UseKind::Equality { other }, Context::Where | Context::JoinOn) => {
                    source(other, snapshot)?;
                    blind(other, domain, ColumnType::Text, &mut plan.inputs)?;
                }
                (UseKind::IsNull, Context::Where | Context::JoinOn) => {},
                _ => return Err(refusal(NyCode::MaskedExpression)),
            }
            continue;
        }
        match &usage.label {
            Label::Plain => continue,
            Label::Tainted => return Err(refusal(NyCode::BlindOperation)),
            Label::Masked => {
                ty(snapshot, &usage.column)?;
                let allowed = matches!((&usage.kind, &usage.context), (UseKind::Output, Context::SelectList))
                    || (policy.json_filter(&usage.column).is_none()
                        && matches!((&usage.kind, &usage.context), (UseKind::Output, Context::Returning)));
                if !allowed {
                    return Err(refusal(NyCode::MaskedExpression));
                }
            }
            Label::Blind(domain) => {
                let column_ty = ty(snapshot, &usage.column)?;
                match &usage.kind {
                    UseKind::Output => {
                        if !matches!(usage.context, Context::SelectList | Context::Returning) {
                            return Err(refusal(NyCode::BlindOperation));
                        }
                    }
                    UseKind::Equality { other } => {
                        if !matches!(
                            usage.context,
                            Context::Where | Context::JoinOn | Context::Having
                        ) {
                            return Err(refusal(NyCode::BlindOperation));
                        }
                        source(other, snapshot)?;
                        blind(other, domain, column_ty, &mut plan.inputs)?;
                    }
                    UseKind::GroupBy => {
                        if usage.context != Context::GroupBy {
                            return Err(refusal(NyCode::BlindOperation));
                        }
                    }
                    UseKind::Count | UseKind::CountDistinct => {
                        if !matches!(
                            usage.context,
                            Context::SelectList | Context::Having | Context::Returning
                        ) {
                            return Err(refusal(NyCode::BlindOperation));
                        }
                    }
                    UseKind::IsNull => {
                        if matches!(usage.context, Context::SetClause | Context::Values) {
                            return Err(refusal(NyCode::BlindOperation));
                        }
                    }
                    UseKind::JsonLeaf { .. } => return Err(refusal(NyCode::MaskedExpression)),
                    UseKind::Comparison
                    | UseKind::Pattern
                    | UseKind::Order
                    | UseKind::Function { .. }
                    | UseKind::Cast
                    | UseKind::Aggregate { .. }
                    | UseKind::Other { .. } => return Err(refusal(NyCode::BlindOperation)),
                }
            }
        }
    }
    for write in &stmt.writes {
        if matches!(write.value, ValueSource::JsonLeaf(_)) {
            return Err(refusal(NyCode::MaskedExpression));
        }
        if policy.json_filter(&write.column).is_some() {
            return Err(refusal(NyCode::MaskedExpression));
        }
        match &write.label {
            Label::Tainted => return Err(refusal(NyCode::NotAnalysable)),
            Label::Blind(domain) => {
                let column_ty = ty(snapshot, &write.column)?;
                source(&write.value, snapshot)?;
                if write.value != ValueSource::Null {
                    blind(&write.value, domain, column_ty, &mut plan.inputs)?;
                }
            }
            Label::Masked | Label::Plain => {
                if write.label == Label::Masked {
                    ty(snapshot, &write.column)?;
                }
                source(&write.value, snapshot)?;
                match &write.value {
                    ValueSource::Param(_)
                    | ValueSource::Literal { .. }
                    | ValueSource::NonTokenText
                    | ValueSource::Null
                    | ValueSource::Column {
                        label: Label::Plain,
                        ..
                    }
                    | ValueSource::Computed(Label::Plain)
                    | ValueSource::Generated => {}
                    ValueSource::ArrayParam(_) => return Err(refusal(NyCode::NotAnalysable)),
                    ValueSource::JsonLeaf(_) => return Err(refusal(NyCode::MaskedExpression)),
                    ValueSource::Column { label, .. } | ValueSource::Computed(label) => {
                        let code = if write.label == Label::Masked {
                            NyCode::MaskedExpression
                        } else {
                            match label {
                                Label::Blind(_) => NyCode::TokenOutsideDomain,
                                Label::Masked => NyCode::MaskedExpression,
                                Label::Tainted => NyCode::BlindOperation,
                                Label::Plain => return Err(refusal(NyCode::NotAnalysable)),
                            }
                        };
                        return Err(refusal(code));
                    }
                }
            }
        }
    }
    constraint_guard(stmt, policy, snapshot)?;
    let mut params: BTreeMap<u32, (DomainName, ColumnType)> = BTreeMap::new();
    let mut literals = vec![];
    for input in plan.inputs {
        match input {
            InputRewrite::DecryptParam { index, domain, ty } => {
                if let Some((previous_domain, previous_ty)) = params.get(&index) {
                    if previous_domain != &domain {
                        return Err(refusal(NyCode::TokenOutsideDomain));
                    }
                    if previous_ty != &ty {
                        return Err(refusal(NyCode::NotAnalysable));
                    }
                }
                params.insert(index, (domain, ty));
            }
            InputRewrite::DecryptLiteral { span, domain, ty } => literals.push((span, domain, ty)),
            InputRewrite::ReplaceSpan { .. } => return Err(refusal(NyCode::NotAnalysable)),
        }
    }
    for index in params.keys() {
        if stmt.plain_params.contains(index) {
            return Err(refusal(NyCode::BlindOperation));
        }
        if *index == 0 || *index > stmt.param_count {
            return Err(refusal(NyCode::NotAnalysable));
        }
    }
    literals.sort_by_key(|(span, _, _)| (span.start, span.end));
    let mut end = None;
    for (span, _, _) in &literals {
        if span.start >= span.end || end.is_some_and(|end| span.start < end) {
            return Err(refusal(NyCode::NotAnalysable));
        }
        end = Some(span.end);
    }
    plan.inputs = params
        .into_iter()
        .map(|(index, (domain, ty))| InputRewrite::DecryptParam { index, domain, ty })
        .collect();
    plan.inputs.extend(
        literals
            .into_iter()
            .map(|(span, domain, ty)| InputRewrite::DecryptLiteral { span, domain, ty }),
    );
    for (ordinal, output) in stmt.outputs.iter().enumerate() {
        if let StatementKind::JsonSelect { outputs, .. } = &stmt.kind
            && let Some((_, action)) = outputs.iter().find(|(i, _)| *i == ordinal)
        {
            if output.source.is_some() || output.label != Label::Masked {
                return Err(refusal(NyCode::MaskedExpression));
            }
            plan.outputs.push(action.clone());
            continue;
        }
        plan.outputs.push(match &output.label {
            Label::Plain => OutputRewrite::Pass,
            Label::Tainted => return Err(refusal(NyCode::BlindOperation)),
            Label::Blind(domain) => {
                let source = output
                    .source
                    .as_ref()
                    .ok_or_else(|| refusal(NyCode::BlindOperation))?;
                let ty = ty(snapshot, source)?;
                if policy.domain_of(source) != Some(domain) {
                    return Err(refusal(NyCode::NotAnalysable));
                }
                OutputRewrite::Tokenize {
                    domain: domain.clone(),
                    ty,
                }
            }
            Label::Masked => {
                let source = output
                    .source
                    .as_ref()
                    .ok_or_else(|| refusal(NyCode::MaskedExpression))?;
                let column_ty = ty(snapshot, source)?;
                if let Some(filter) = policy.json_filter(source) {
                    if !matches!(column_ty, ColumnType::Json | ColumnType::Jsonb) {
                        return Err(refusal(NyCode::NotAnalysable));
                    }
                    plan.outputs.push(OutputRewrite::JsonFilter { filter: filter.clone(), ty: column_ty });
                    continue;
                }
                match policy.treatment(source) {
                    Some(Treatment::Masked { placeholder }) => OutputRewrite::Mask {
                        placeholder: placeholder.clone(),
                    },
                    Some(Treatment::Blind { .. }) | Some(Treatment::Show) | None => {
                        return Err(refusal(NyCode::NotAnalysable));
                    }
                }
            }
        });
    }
    if let StatementKind::JsonSelect { inputs, .. } = &stmt.kind {
        plan.inputs.extend(inputs.clone());
    }
    Ok(plan)
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        policy::{DomainSettings, ReadLogSink},
        schema::{Column, Relation, RelationKind},
    };
    #[test]
    fn extracted_outputs_are_explicit_and_never_claim_column_passthrough() {
        let (policy, snapshot) = fixture();
        let mut statement = stmt();
        statement.outputs.push(OutputColumn { name: "?column?".into(), label: Label::Masked, source: None, ty: Some(ColumnType::Text) });
        let action = OutputRewrite::Mask { placeholder: None };
        let input = InputRewrite::ReplaceSpan { span: Span { start: 0, end: 1 }, text: "NULL".into() };
        statement.kind = StatementKind::JsonSelect { outputs: vec![(0, action.clone())], inputs: vec![input.clone()] };
        let plan = check(&statement, &policy, &snapshot).unwrap();
        assert_eq!(plan.outputs, vec![action]);
        assert_eq!(plan.inputs, vec![input]);
        statement.outputs[0].source = Some(col("customers", "email"));
        assert_eq!(check(&statement, &policy, &snapshot).unwrap_err().code, NyCode::MaskedExpression);
    }

    #[test]
    fn json_filter_only_allows_direct_select_and_never_writes() {
        use crate::policy::JsonColumnFilter;
        let (mut policy, mut snapshot) = fixture();
        let c = col("customers", "email");
        snapshot.relations[0].columns.iter_mut().for_each(|column| {
            if column.name == "email" {
                column.ty = ColumnType::Jsonb;
            }
        });
        policy
            .columns
            .insert(c.clone(), Treatment::Masked { placeholder: None });
        let filter = JsonColumnFilter {
            rules: vec![],
            mode: crate::json::filter::JsonMode::Tokenize,
        };
        policy.json_filters.insert(c.clone(), filter.clone());
        let mut direct = stmt();
        direct.uses.push(ColumnUse {
            column: c.clone(),
            label: Label::Masked,
            kind: UseKind::Output,
            context: Context::SelectList,
        });
        direct.outputs.push(OutputColumn {
            name: "document".into(),
            label: Label::Masked,
            source: Some(c.clone()),
            ty: Some(ColumnType::Jsonb),
        });
        assert_eq!(
            check(&direct, &policy, &snapshot).unwrap().outputs,
            vec![OutputRewrite::JsonFilter {
                filter,
                ty: ColumnType::Jsonb
            }]
        );
        for (kind, context) in [
            (UseKind::Output, Context::Returning),
            (
                UseKind::Equality {
                    other: literal(0, 1),
                },
                Context::Where,
            ),
            (UseKind::Function { name: "f".into() }, Context::SelectList),
            (UseKind::Cast, Context::SelectList),
            (UseKind::Order, Context::OrderBy),
        ] {
            let mut s = direct.clone();
            s.uses[0].kind = kind;
            s.uses[0].context = context;
            let err = check(&s, &policy, &snapshot).unwrap_err();
            assert_eq!(err.code, NyCode::MaskedExpression);
            assert!(!format!("{err:?}").contains("secret-document"));
        }
        for value in [
            ValueSource::Null,
            ValueSource::Param(1),
            ValueSource::Literal {
                span: Span { start: 0, end: 1 },
                text: "secret-document".into(),
            },
        ] {
            let mut s = stmt();
            s.kind = StatementKind::Update;
            s.writes.push(WriteTarget {
                replaces: false,
                column: c.clone(),
                label: Label::Masked,
                value,
            });
            let err = check(&s, &policy, &snapshot).unwrap_err();
            assert_eq!(err.code, NyCode::MaskedExpression);
            assert!(!format!("{err:?}").contains("secret-document"));
        }
        let mut copy = stmt();
        copy.kind = StatementKind::Insert;
        copy.writes.push(WriteTarget {
            replaces: false,
            column: col("notes", "body"),
            label: Label::Plain,
            value: ValueSource::Column {
                column: c.clone(),
                label: Label::Masked,
            },
        });
        assert_eq!(
            check(&copy, &policy, &snapshot).unwrap_err().code,
            NyCode::MaskedExpression
        );
        // Exercise the real analyzer, including INSERT..SELECT propagation.
        use crate::dialect::{Lowering, pg::PgLowering};
        let direct_sql = PgLowering
            .lower("SELECT email FROM customers", &snapshot, &policy, &[])
            .unwrap();
        assert!(matches!(
            check(&direct_sql[0], &policy, &snapshot).unwrap().outputs[0],
            OutputRewrite::JsonFilter { .. }
        ));
        for sql in [
            "UPDATE customers SET country = 'x' RETURNING email",
            "SELECT country FROM customers WHERE email = '{}'",
            "SELECT length(email) FROM customers",
            "SELECT email::text FROM customers",
            "SELECT country FROM customers ORDER BY email",
            "UPDATE customers SET email = '{}'",
            "UPDATE customers SET email = $1",
            "UPDATE customers SET email = NULL",
            "INSERT INTO notes (body) SELECT email FROM customers",
        ] {
            let result = PgLowering
                .lower(sql, &snapshot, &policy, &[])
                .and_then(|statements| check(&statements[0], &policy, &snapshot));
            let err = result.unwrap_err();
            assert_eq!(err.code, NyCode::MaskedExpression, "{sql}");
            assert!(!format!("{err:?}").contains("secret-document"));
        }
        snapshot.relations[0].columns.iter_mut().for_each(|column| {
            if column.name == "email" {
                column.ty = ColumnType::Text;
            }
        });
        assert_eq!(
            check(&direct, &policy, &snapshot).unwrap_err().code,
            NyCode::NotAnalysable
        );
    }

    #[test]
    fn persisted_links_allow_join_and_write_only_while_linked() {
        use crate::{
            policy::{
                bindings,
                effective::{Effective, effective_all},
                file::parse_policy_document,
            },
            schema::ColumnId,
            state::{model::RouteId, store::RedbStore},
            token::{self, ScopeKeys, StandardCodec, TokenCodec, keys::RootKey},
            value::SqlValue,
        };
        let path = std::path::PathBuf::from(std::env::var_os("TEMP").unwrap()).join(format!(
            "ir-links-{}",
            bindings::generate_domain_name().unwrap().0
        ));
        std::fs::create_dir_all(&path).unwrap();
        let store = RedbStore::open(&path, &RootKey::from_hex(&"01".repeat(32)).unwrap()).unwrap();
        let route = RouteId::new("ir-links").unwrap();
        let (_, snapshot) = fixture();
        let email = col("customers", "email");
        let address = col("outbox", "to_address");
        let snapshot = snapshot.with_column_ids(BTreeMap::from([
            (
                email.clone(),
                ColumnId::Pg {
                    relation_oid: 1,
                    attnum: 1,
                },
            ),
            (
                address.clone(),
                ColumnId::Pg {
                    relation_oid: 2,
                    attnum: 1,
                },
            ),
        ]));
        let plain_doc = "version = 2\ndefault = 'tokenize'\n";
        let linked_doc = format!(
            "{plain_doc}[[link]]\nfields = ['public.customers.email', 'public.outbox.to_address']\n"
        );
        let keys = ScopeKeys::new([1; 32]);
        let mut old_token = None;
        for (phase, source) in [plain_doc, linked_doc.as_str(), plain_doc]
            .into_iter()
            .enumerate()
        {
            let doc = parse_policy_document(source).unwrap();
            let (records, _) =
                bindings::refresh_membership(&store, &route, &doc, &snapshot).unwrap();
            let labels: BTreeMap<_, _> = effective_all(&doc, &snapshot, &records)
                .into_iter()
                .map(|(column, (effective, _))| {
                    let label = match effective {
                        Effective::Blind { domain }
                        | Effective::BlindPrivate { domain }
                        | Effective::BlindLinked { domain } => Label::Blind(domain),
                        Effective::Show => Label::Plain,
                        Effective::Masked { .. } => Label::Masked,
                    };
                    (column, label)
                })
                .collect();
            let mut join = stmt();
            join.uses.push(ColumnUse {
                column: email.clone(),
                label: labels[&email].clone(),
                context: Context::JoinOn,
                kind: UseKind::Equality {
                    other: column("outbox", "to_address", labels[&address].clone()),
                },
            });
            let mut write = stmt();
            write.kind = StatementKind::Insert;
            write.writes.push(WriteTarget {
                replaces: false,
                column: address.clone(),
                label: labels[&address].clone(),
                value: column("customers", "email", labels[&email].clone()),
            });
            for statement in [join, write] {
                let result = check(&statement, &doc.policy, &snapshot);
                if phase == 1 {
                    assert!(result.is_ok());
                } else {
                    assert_eq!(result.unwrap_err().code, NyCode::TokenOutsideDomain);
                }
            }
            if phase == 1 {
                let Label::Blind(shared) = &labels[&email] else {
                    panic!("expected blind label")
                };
                let SqlValue::Text(token) = StandardCodec
                    .encode(
                        &keys,
                        shared,
                        &ColumnType::Text,
                        None,
                        &SqlValue::Text("example".into()),
                    )
                    .unwrap()
                else {
                    panic!("expected text token")
                };
                old_token = Some(token);
            }
        }
        let retired = bindings::load_retired(&store, &route).unwrap();
        assert_eq!(
            token::check_not_retired(&retired, old_token.as_ref().unwrap())
                .unwrap_err()
                .code,
            NyCode::TokenOutsideDomain
        );
        drop(store);
        std::fs::remove_dir_all(path).unwrap();
    }

    fn domain(name: &str) -> DomainName {
        DomainName(name.into())
    }
    fn col(table: &str, column: &str) -> ColumnRef {
        ColumnRef {
            schema: "public".into(),
            table: table.into(),
            column: column.into(),
        }
    }
    fn label(name: &str) -> Label {
        Label::Blind(domain(name))
    }
    fn fixture() -> (Policy, Snapshot) {
        let mut columns = BTreeMap::new();
        columns.insert(
            col("customers", "email"),
            Treatment::Blind {
                domain: domain("email"),
            },
        );
        columns.insert(
            col("customers", "phone"),
            Treatment::Blind {
                domain: domain("phone"),
            },
        );
        columns.insert(
            col("customers", "country"),
            Treatment::Masked {
                placeholder: Some("hidden".into()),
            },
        );
        columns.insert(
            col("outbox", "to_address"),
            Treatment::Blind {
                domain: domain("email"),
            },
        );
        let policy = Policy {
            retired_domains: Default::default(),
            json_filters: Default::default(),
            allow_masked_key_writes: Default::default(),
            columns,
            domains: ["email", "phone"]
                .into_iter()
                .map(|name| {
                    (
                        domain(name),
                        DomainSettings {
                            text_padding: Default::default(),
                            tokenize: TokenizeSetting::On {
                                limit_per_session: 0,
                                limit_per_principal: 1,
                                principal_window: std::time::Duration::from_secs(86400),
                            },
                            range: None,
                        },
                    )
                })
                .collect(),
            snapshot_max_age_ms: 100,
            readlog: ReadLogSink::Stdout,
        };
        let relations = [
            (
                "customers",
                vec![
                    ("id", ColumnType::Int4),
                    ("email", ColumnType::Text),
                    ("country", ColumnType::Text),
                    ("phone", ColumnType::Text),
                ],
            ),
            (
                "outbox",
                vec![
                    ("to_address", ColumnType::Text),
                    ("template", ColumnType::Text),
                ],
            ),
            (
                "notes",
                vec![("id", ColumnType::Int4), ("body", ColumnType::Text)],
            ),
        ]
        .into_iter()
        .map(|(name, columns)| Relation {
            schema: "public".into(),
            name: name.into(),
            kind: RelationKind::Table,
            columns: columns
                .into_iter()
                .map(|(name, ty)| Column {
                    name: name.into(),
                    ty,
                    nullable: true,
                    generated: None,
                    default: None,
                })
                .collect(),
            view_definition: None,
            primary_key: vec![],
        })
        .collect();
        let snapshot = Snapshot::new(relations, vec![], vec!["public".into()], 0);
        let policy = crate::policy::effective::legacy_policy(policy, &snapshot);
        (policy, snapshot)
    }
    fn stmt() -> ResolvedStatement {
        ResolvedStatement {
            canonical_sql: None,
            kind: StatementKind::Select,
            outputs: vec![],
            uses: vec![],
            writes: vec![],
            deletes_from: None,
            omits: vec![],
            param_count: 5,
            plain_params: vec![],
            source_span: Span { start: 0, end: 100 },
        }
    }
    fn usage(kind: UseKind, context: Context) -> ColumnUse {
        ColumnUse {
            column: col("customers", "email"),
            label: label("email"),
            kind,
            context,
        }
    }
    fn literal(start: usize, end: usize) -> ValueSource {
        ValueSource::Literal {
            span: Span { start, end },
            text: "token".into(),
        }
    }
    fn column(table: &str, name: &str, label: Label) -> ValueSource {
        ValueSource::Column {
            column: col(table, name),
            label,
        }
    }
    fn run(s: &ResolvedStatement) -> Result<RewritePlan, Refusal> {
        let (p, snap) = fixture();
        check(s, &p, &snap)
    }
    fn denied(s: &ResolvedStatement, code: NyCode) {
        assert_eq!(run(s).unwrap_err().code, code);
    }
    fn contexts() -> Vec<Context> {
        vec![
            Context::SelectList,
            Context::Where,
            Context::JoinOn,
            Context::Having,
            Context::GroupBy,
            Context::OrderBy,
            Context::Returning,
            Context::Values,
            Context::SetClause,
            Context::Other,
        ]
    }
    #[test]
    fn statement_kinds_and_transactions() {
        for kind in [
            StatementKind::Select,
            StatementKind::Insert,
            StatementKind::Update,
            StatementKind::Delete,
        ] {
            let mut s = stmt();
            s.kind = kind;
            assert!(run(&s).is_ok());
        }
        for kind in [
            StatementKind::Begin,
            StatementKind::Commit,
            StatementKind::Rollback,
            StatementKind::Savepoint,
            StatementKind::ReleaseSavepoint,
            StatementKind::RollbackToSavepoint,
            StatementKind::SessionNoop { tag: "SET" },
            StatementKind::Deallocate {
                name: Some("s1".into()),
            },
            StatementKind::Deallocate { name: None },
            StatementKind::DiscardAll,
        ] {
            let mut s = stmt();
            s.kind = kind;
            assert_eq!(
                run(&s).unwrap(),
                RewritePlan {
                    inputs: vec![],
                    outputs: vec![],
                    tokenize: None
                }
            );
            s.uses.push(usage(UseKind::IsNull, Context::Where));
            denied(&s, NyCode::NotAnalysable);
            s.uses.clear();
            s.writes.push(WriteTarget {
                replaces: false,
                column: col("notes", "body"),
                label: Label::Plain,
                value: ValueSource::Null,
            });
            denied(&s, NyCode::NotAnalysable);
            s.writes.clear();
            s.outputs.push(OutputColumn {
                name: "x".into(),
                label: Label::Plain,
                source: None,
                ty: None,
            });
            denied(&s, NyCode::NotAnalysable);
        }
        for code in NyCode::ALL {
            let mut s = stmt();
            s.kind = StatementKind::Refused(code);
            denied(&s, code);
        }
    }
    #[test]
    fn tokenize_on_off_missing_and_argument_rules() {
        let (mut p, snap) = fixture();
        for arg in [ValueSource::Param(1), literal(0, 3)] {
            let mut s = stmt();
            s.kind = StatementKind::Tokenize {
                domain: domain("email"),
                arg: arg.clone(),
            };
            assert_eq!(
                check(&s, &p, &snap).unwrap().tokenize,
                Some((domain("email"), arg))
            );
            s.outputs.push(OutputColumn {
                name: "x".into(),
                label: Label::Plain,
                source: None,
                ty: None,
            });
            assert_eq!(
                check(&s, &p, &snap).unwrap_err().code,
                NyCode::NotAnalysable
            );
        }
        for arg in [
            ValueSource::Null,
            ValueSource::Computed(Label::Plain),
            column("notes", "body", Label::Plain),
        ] {
            let mut s = stmt();
            s.kind = StatementKind::Tokenize {
                domain: domain("email"),
                arg,
            };
            assert_eq!(
                check(&s, &p, &snap).unwrap_err().code,
                NyCode::NotAnalysable
            );
        }
        let mut s = stmt();
        s.kind = StatementKind::Tokenize {
            domain: domain("email"),
            arg: ValueSource::Param(1),
        };
        p.domains.get_mut(&domain("email")).unwrap().tokenize = TokenizeSetting::Off;
        assert_eq!(
            check(&s, &p, &snap).unwrap_err().code,
            NyCode::StatementNotAllowed
        );
        p.domains.clear();
        assert_eq!(
            check(&s, &p, &snap).unwrap_err().code,
            NyCode::StatementNotAllowed
        );
    }
    #[test]
    fn blind_use_context_matrix() {
        for context in contexts() {
            for (kind, allowed) in [
                (
                    UseKind::Output,
                    matches!(context, Context::SelectList | Context::Returning),
                ),
                (
                    UseKind::Equality {
                        other: ValueSource::Param(1),
                    },
                    matches!(context, Context::Where | Context::JoinOn | Context::Having),
                ),
                (UseKind::GroupBy, context == Context::GroupBy),
                (
                    UseKind::Count,
                    matches!(
                        context,
                        Context::SelectList | Context::Having | Context::Returning
                    ),
                ),
                (
                    UseKind::CountDistinct,
                    matches!(
                        context,
                        Context::SelectList | Context::Having | Context::Returning
                    ),
                ),
                (
                    UseKind::IsNull,
                    !matches!(context, Context::SetClause | Context::Values),
                ),
            ] {
                let mut s = stmt();
                s.uses.push(usage(kind, context.clone()));
                if allowed {
                    assert!(run(&s).is_ok());
                } else {
                    denied(&s, NyCode::BlindOperation);
                }
            }
        }
    }
    #[test]
    fn blind_forbidden_operations() {
        for kind in [
            UseKind::Comparison,
            UseKind::Pattern,
            UseKind::Order,
            UseKind::Function { name: "f".into() },
            UseKind::Cast,
            UseKind::Aggregate { name: "sum".into() },
            UseKind::Other { what: "unknown" },
        ] {
            for context in contexts() {
                let mut s = stmt();
                s.uses.push(usage(kind.clone(), context));
                denied(&s, NyCode::BlindOperation);
            }
        }
    }
    #[test]
    fn equality_counterpart_matrix() {
        for other in [
            ValueSource::Param(1),
            literal(4, 8),
            column("outbox", "to_address", label("email")),
        ] {
            let mut s = stmt();
            s.uses
                .push(usage(UseKind::Equality { other }, Context::JoinOn));
            assert!(run(&s).is_ok());
        }
        for other in [
            column("customers", "phone", label("phone")),
            column("notes", "body", Label::Plain),
            column("customers", "country", Label::Masked),
            column("notes", "body", Label::Tainted),
            ValueSource::Computed(Label::Plain),
            ValueSource::Computed(label("email")),
            ValueSource::Computed(Label::Masked),
            ValueSource::Computed(Label::Tainted),
            ValueSource::Null,
        ] {
            let code = if matches!(
                &other,
                ValueSource::Column {
                    label: Label::Blind(_),
                    ..
                }
            ) {
                NyCode::TokenOutsideDomain
            } else {
                NyCode::BlindOperation
            };
            let mut s = stmt();
            s.uses
                .push(usage(UseKind::Equality { other }, Context::Where));
            denied(&s, code);
        }
    }
    #[test]
    fn non_token_text_literal_in_text_blind_equality_is_invalid() {
        let mut s = stmt();
        s.uses.push(usage(
            UseKind::Equality { other: ValueSource::NonTokenText },
            Context::Where,
        ));
        denied(&s, NyCode::TokenNotValid);
    }
    #[test]
    fn plain_tainted_and_masked_uses() {
        let mut s = stmt();
        let mut u = usage(UseKind::Pattern, Context::Where);
        u.label = Label::Plain;
        s.uses.push(u.clone());
        assert!(run(&s).is_ok());
        u.label = Label::Tainted;
        s.uses = vec![u];
        denied(&s, NyCode::BlindOperation);
        for context in contexts() {
            for kind in [
                UseKind::Output,
                UseKind::IsNull,
                UseKind::Equality {
                    other: ValueSource::Param(1),
                },
            ] {
                let allowed = kind == UseKind::Output
                    && matches!(context, Context::SelectList | Context::Returning);
                s.uses = vec![ColumnUse {
                    column: col("customers", "country"),
                    label: Label::Masked,
                    kind,
                    context: context.clone(),
                }];
                if allowed {
                    assert!(run(&s).is_ok());
                } else {
                    denied(&s, NyCode::MaskedExpression);
                }
            }
        }
    }
    #[test]
    fn blind_write_matrix() {
        for value in [
            ValueSource::Param(1),
            literal(2, 8),
            ValueSource::Null,
            column("customers", "email", label("email")),
        ] {
            let mut s = stmt();
            s.kind = StatementKind::Insert;
            s.writes.push(WriteTarget {
                replaces: false,
                column: col("outbox", "to_address"),
                label: label("email"),
                value,
            });
            assert!(run(&s).is_ok());
        }
        for value in [
            column("customers", "phone", label("phone")),
            column("notes", "body", Label::Plain),
            column("customers", "country", Label::Masked),
            column("notes", "body", Label::Tainted),
            ValueSource::Computed(Label::Plain),
            ValueSource::Computed(label("email")),
            ValueSource::Computed(Label::Masked),
            ValueSource::Computed(Label::Tainted),
        ] {
            let code = if matches!(
                &value,
                ValueSource::Column {
                    label: Label::Blind(_),
                    ..
                }
            ) {
                NyCode::TokenOutsideDomain
            } else {
                NyCode::BlindOperation
            };
            let mut s = stmt();
            s.writes.push(WriteTarget {
                replaces: false,
                column: col("outbox", "to_address"),
                label: label("email"),
                value,
            });
            denied(&s, code);
        }
    }
    #[test]
    fn plain_masked_and_tainted_write_matrix() {
        for target in [Label::Plain, Label::Masked] {
            let target_col = if target == Label::Plain {
                col("notes", "body")
            } else {
                col("customers", "country")
            };
            for value in [
                ValueSource::Param(1),
                literal(0, 2),
                ValueSource::Null,
                column("notes", "body", Label::Plain),
                ValueSource::Computed(Label::Plain),
            ] {
                let mut s = stmt();
                s.writes.push(WriteTarget {
                    replaces: false,
                    column: target_col.clone(),
                    label: target.clone(),
                    value,
                });
                assert!(run(&s).is_ok());
            }
            for value_label in [label("email"), Label::Masked, Label::Tainted] {
                let source_col = if value_label == Label::Masked {
                    col("customers", "country")
                } else {
                    col("customers", "email")
                };
                for value in [
                    ValueSource::Column {
                        column: source_col,
                        label: value_label.clone(),
                    },
                    ValueSource::Computed(value_label.clone()),
                ] {
                    let code = if target == Label::Masked || value_label == Label::Masked {
                        NyCode::MaskedExpression
                    } else if value_label == Label::Tainted {
                        NyCode::BlindOperation
                    } else {
                        NyCode::TokenOutsideDomain
                    };
                    let mut s = stmt();
                    s.writes.push(WriteTarget {
                        replaces: false,
                        column: target_col.clone(),
                        label: target.clone(),
                        value,
                    });
                    denied(&s, code);
                }
            }
        }
        let mut s = stmt();
        s.writes.push(WriteTarget {
            replaces: false,
            column: col("notes", "body"),
            label: Label::Tainted,
            value: ValueSource::Null,
        });
        denied(&s, NyCode::NotAnalysable);
    }
    #[test]
    fn parameters_deduplicated_sorted_and_conflicts_refused() {
        let mut s = stmt();
        for index in [3, 1, 3, 2] {
            s.uses.push(usage(
                UseKind::Equality {
                    other: ValueSource::Param(index),
                },
                Context::Where,
            ));
        }
        assert_eq!(
            run(&s).unwrap().inputs,
            [1, 2, 3].map(|index| InputRewrite::DecryptParam {
                index,
                domain: domain("email"),
                ty: ColumnType::Text
            })
        );
        s.plain_params.push(1);
        denied(&s, NyCode::BlindOperation);
        s.plain_params.clear();
        for index in [0, 6] {
            let mut invalid = stmt();
            invalid.uses.push(usage(
                UseKind::Equality {
                    other: ValueSource::Param(index),
                },
                Context::Where,
            ));
            denied(&invalid, NyCode::NotAnalysable);
        }
        s.uses.push(ColumnUse {
            column: col("customers", "phone"),
            label: label("phone"),
            kind: UseKind::Equality {
                other: ValueSource::Param(1),
            },
            context: Context::Where,
        });
        denied(&s, NyCode::TokenOutsideDomain);
        s.uses.pop();
        let (p, mut snap) = fixture();
        snap.relations[1].columns[0].ty = ColumnType::Int4;
        s.writes.push(WriteTarget {
            replaces: false,
            column: col("outbox", "to_address"),
            label: label("email"),
            value: ValueSource::Param(1),
        });
        assert_eq!(
            check(&s, &p, &snap).unwrap_err().code,
            NyCode::NotAnalysable
        );
    }
    #[test]
    fn literals_sorted_after_params_and_overlap_refused() {
        let mut s = stmt();
        for value in [
            literal(20, 25),
            ValueSource::Param(2),
            literal(3, 8),
            ValueSource::Param(1),
        ] {
            s.uses
                .push(usage(UseKind::Equality { other: value }, Context::Where));
        }
        assert_eq!(
            run(&s).unwrap().inputs,
            vec![
                InputRewrite::DecryptParam {
                    index: 1,
                    domain: domain("email"),
                    ty: ColumnType::Text
                },
                InputRewrite::DecryptParam {
                    index: 2,
                    domain: domain("email"),
                    ty: ColumnType::Text
                },
                InputRewrite::DecryptLiteral {
                    span: Span { start: 3, end: 8 },
                    domain: domain("email"),
                    ty: ColumnType::Text
                },
                InputRewrite::DecryptLiteral {
                    span: Span { start: 20, end: 25 },
                    domain: domain("email"),
                    ty: ColumnType::Text
                }
            ]
        );
        for (a, b) in [(7, 9), (3, 8), (5, 5), (9, 2)] {
            let mut bad = s.clone();
            bad.uses.push(usage(
                UseKind::Equality {
                    other: literal(a, b),
                },
                Context::Where,
            ));
            denied(&bad, NyCode::NotAnalysable);
        }
    }
    #[test]
    fn output_rewrites_and_missing_sources() {
        let mut s = stmt();
        s.uses.push(usage(UseKind::Output, Context::SelectList));
        s.outputs = vec![
            OutputColumn {
                name: "id".into(),
                label: Label::Plain,
                source: None,
                ty: None,
            },
            OutputColumn {
                name: "email".into(),
                label: label("email"),
                source: Some(col("customers", "email")),
                ty: Some(ColumnType::Int4),
            },
            OutputColumn {
                name: "country".into(),
                label: Label::Masked,
                source: Some(col("customers", "country")),
                ty: None,
            },
        ];
        assert_eq!(
            run(&s).unwrap().outputs,
            vec![
                OutputRewrite::Pass,
                OutputRewrite::Tokenize {
                    domain: domain("email"),
                    ty: ColumnType::Text
                },
                OutputRewrite::Mask {
                    placeholder: Some("hidden".into())
                }
            ]
        );
        let (mut p, snap) = fixture();
        p.columns.insert(
            col("customers", "country"),
            Treatment::Masked { placeholder: None },
        );
        assert_eq!(
            check(&s, &p, &snap).unwrap().outputs[2],
            OutputRewrite::Mask { placeholder: None }
        );
        for (label, source, code) in [
            (Label::Tainted, None, NyCode::BlindOperation),
            (label("email"), None, NyCode::BlindOperation),
            (Label::Masked, None, NyCode::MaskedExpression),
            (
                label("phone"),
                Some(col("customers", "email")),
                NyCode::NotAnalysable,
            ),
            (
                Label::Masked,
                Some(col("customers", "email")),
                NyCode::NotAnalysable,
            ),
            (
                Label::Masked,
                Some(col("notes", "body")),
                NyCode::NotAnalysable,
            ),
        ] {
            s.outputs = vec![OutputColumn {
                name: "x".into(),
                label,
                source,
                ty: None,
            }];
            denied(&s, code);
        }
    }
    #[test]
    fn every_blind_and_masked_column_must_exist() {
        let (p, mut snap) = fixture();
        snap.relations.clear();
        for label in [label("email"), Label::Masked] {
            for kind in [
                UseKind::Output,
                UseKind::Count,
                UseKind::GroupBy,
                UseKind::IsNull,
            ] {
                let mut s = stmt();
                s.uses.push(ColumnUse {
                    column: col("customers", "email"),
                    label: label.clone(),
                    kind,
                    context: Context::SelectList,
                });
                assert_eq!(
                    check(&s, &p, &snap).unwrap_err().code,
                    NyCode::NotAnalysable
                );
            }
            let mut s = stmt();
            s.writes.push(WriteTarget {
                replaces: false,
                column: col("customers", "email"),
                label: label.clone(),
                value: ValueSource::Null,
            });
            assert_eq!(
                check(&s, &p, &snap).unwrap_err().code,
                NyCode::NotAnalysable
            );
            s.writes.clear();
            s.outputs.push(OutputColumn {
                name: "x".into(),
                label,
                source: Some(col("customers", "email")),
                ty: None,
            });
            assert_eq!(
                check(&s, &p, &snap).unwrap_err().code,
                NyCode::NotAnalysable
            );
        }
        let mut s = stmt();
        s.uses.push(usage(
            UseKind::Equality {
                other: column("missing", "x", label("email")),
            },
            Context::Where,
        ));
        denied(&s, NyCode::NotAnalysable);
    }
    #[test]
    fn extracted_blind_uses_own_domain_and_text_type() {
        let (p, mut snapshot) = fixture();
        snapshot.relations[0].columns.iter_mut().find(|c| c.name == "email").unwrap().ty = ColumnType::Jsonb;
        let mut s = stmt();
        let mut u = usage(UseKind::JsonLeaf { kind: Box::new(UseKind::Equality { other: ValueSource::Param(1) }) }, Context::Where);
        u.label = label("leaf-domain");
        s.uses.push(u);
        assert_eq!(check(&s, &p, &snapshot).unwrap().inputs, vec![InputRewrite::DecryptParam { index: 1, domain: domain("leaf-domain"), ty: ColumnType::Text }]);
    }

}
