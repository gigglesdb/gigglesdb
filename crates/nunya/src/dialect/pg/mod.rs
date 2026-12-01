//! Fail-closed PostgreSQL statement lowering.
use crate::{
    dialect::Lowering,
    error::{NyCode, Refusal},
    ir::*,
    policy::{Policy, Treatment},
    schema::{ColumnRef, RelationKind, Snapshot},
    value::ColumnType,
};
use pg_query::{NodeEnum, protobuf as p};
use std::collections::{BTreeMap, BTreeSet};
mod dml;
mod expr;
mod functions;
mod lexer;
mod json_extract;
mod scope;
mod select;
pub(crate) mod psql;
#[cfg(test)]
mod tests;
/// PostgreSQL lowering entry point.
pub struct PgLowering;
/// Configured PostgreSQL lowering entry point.
pub struct DiscoveryPgLowering {
    /// Permit the closed names-only catalog subset.
    pub schema_discovery: bool,
}
type Result<T> = std::result::Result<T, Refusal>;
fn refuse() -> Refusal {
    Refusal::new(NyCode::NotAnalysable, "unsupported PostgreSQL syntax")
}
fn node(n: &p::Node) -> Result<&NodeEnum> {
    n.node.as_ref().ok_or_else(refuse)
}
fn strings(ns: &[p::Node]) -> Result<Vec<String>> {
    ns.iter()
        .map(|n| match node(n)? {
            NodeEnum::String(s) => Ok(s.sval.clone()),
            _ => Err(refuse()),
        })
        .collect()
}
fn empty(span: Span) -> ResolvedStatement {
    ResolvedStatement {
        canonical_sql: None,
        kind: StatementKind::Select,
        outputs: vec![],
        uses: vec![],
        writes: vec![],
        deletes_from: None,
        omits: vec![],
        param_count: 0,
        plain_params: vec![],
        source_span: span,
    }
}

// Only a whole, table-free metadata statement may bypass expression lowering.
fn metadata_select(s: &p::SelectStmt) -> Option<(OutputColumn, &'static str)> {
    if s.target_list.len() != 1
        || !s.distinct_clause.is_empty() || s.into_clause.is_some()
        || !s.from_clause.is_empty() || s.where_clause.is_some()
        || !s.group_clause.is_empty() || s.group_distinct || s.having_clause.is_some()
        || !s.window_clause.is_empty() || !s.values_lists.is_empty()
        || !s.sort_clause.is_empty() || s.limit_offset.is_some() || s.limit_count.is_some()
        || s.limit_option != p::LimitOption::Default as i32
        || !s.locking_clause.is_empty() || s.with_clause.is_some()
        || s.op != p::SetOperation::SetopNone as i32 || s.all
        || s.larg.is_some() || s.rarg.is_some()
    {
        return None;
    }
    let target = match s.target_list[0].node.as_ref()? {
        NodeEnum::ResTarget(t) if t.name.is_empty() && t.indirection.is_empty() => t,
        _ => return None,
    };
    let name = match target.val.as_deref()?.node.as_ref()? {
        NodeEnum::FuncCall(f) if f.args.is_empty() && f.agg_order.is_empty()
            && f.agg_filter.is_none() && f.over.is_none() && !f.agg_within_group
            && !f.agg_star && !f.agg_distinct && !f.func_variadic => {
            let names = strings(&f.funcname).ok()?;
            match names.iter().map(String::as_str).collect::<Vec<_>>().as_slice() {
                ["current_schema"] => "current_schema",
                ["current_database"] => "current_database",
                _ => return None,
            }
        }
        NodeEnum::SqlvalueFunction(f)
            if f.op == p::SqlValueFunctionOp::SvfopCurrentCatalog as i32 => "current_catalog",
        _ => return None,
    };
    let canonical = match name {
        "current_schema" => "SELECT pg_catalog.current_schema()",
        "current_database" => "SELECT pg_catalog.current_database()",
        "current_catalog" => "SELECT current_catalog",
        _ => return None,
    };
    Some((metadata_output(name), canonical))
}
fn metadata_output(name: &str) -> OutputColumn {
    OutputColumn { name: name.into(), label: Label::Plain, source: None, ty: Some(ColumnType::Text) }
}

fn setting_string(n: &p::Node) -> Option<&str> {
    match n.node.as_ref()? {
        NodeEnum::AConst(c) if !c.isnull => match c.val.as_ref()? {
            p::a_const::Val::Sval(s) => Some(&s.sval),
            _ => None,
        },
        _ => None,
    }
}
fn setting_integer(n: &p::Node) -> Option<i32> {
    match n.node.as_ref()? {
        NodeEnum::AConst(c) if !c.isnull => match c.val.as_ref()? {
            p::a_const::Val::Ival(i) => Some(i.ival),
            _ => None,
        },
        _ => None,
    }
}
fn session_setting(s: &p::VariableSetStmt) -> StatementKind {
    use p::VariableSetKind::{VarReset, VarResetAll, VarSetMulti, VarSetValue};

    let denied = StatementKind::Refused(NyCode::StatementNotAllowed);
    let kind = s.kind();
    if kind == VarResetAll {
        return StatementKind::SessionNoop { tag: "RESET" };
    }
    let name = s.name.to_ascii_lowercase();
    if kind == VarSetMulti && name == "transaction" {
        let valid = !s.args.is_empty()
            && s.args.iter().all(|n| match n.node.as_ref() {
                Some(NodeEnum::DefElem(d)) => match (d.defname.as_str(), d.arg.as_deref()) {
                    ("transaction_isolation", Some(arg)) => matches!(
                        setting_string(arg),
                        Some(
                            "serializable"
                                | "repeatable read"
                                | "read committed"
                                | "read uncommitted"
                        )
                    ),
                    ("transaction_read_only", Some(arg)) => {
                        matches!(setting_integer(arg), Some(0 | 1))
                    }
                    _ => false,
                },
                _ => false,
            });
        // Reuse the non-recovery transaction path without Begin's status transition.
        return if valid {
            StatementKind::Savepoint
        } else {
            denied
        };
    }
    if !matches!(kind, VarSetValue | VarReset) {
        return denied;
    }
    let values = s
        .args
        .iter()
        .map(setting_string)
        .collect::<Option<Vec<_>>>();
    let normalized = values.as_ref().map(|v| {
        v.iter()
            .map(|s| s.trim().to_ascii_lowercase())
            .collect::<Vec<_>>()
    });
    let one = normalized.as_ref().and_then(|v| {
        if v.len() == 1 {
            Some(v[0].as_str())
        } else {
            None
        }
    });
    let allowed = match name.as_str() {
        "extra_float_digits" => {
            one == Some("3") || (s.args.len() == 1 && setting_integer(&s.args[0]) == Some(3))
        }
        "application_name" => matches!(values.as_deref(), Some([value]) if value.len() <= 64),
        "client_encoding" => matches!(one, Some("utf8" | "utf-8" | "unicode")),
        "timezone" => matches!(one, Some("utc" | "etc/utc")),
        "datestyle" => {
            matches!(one, Some("iso, mdy" | "iso"))
                || matches!(normalized.as_deref(), Some([a, b]) if a == "iso" && b == "mdy")
        }
        "intervalstyle" => one == Some("postgres"),
        "standard_conforming_strings" => one == Some("on"),
        _ => return denied,
    };
    match kind {
        VarReset => StatementKind::SessionNoop { tag: "RESET" },
        VarSetValue if allowed => StatementKind::SessionNoop { tag: "SET" },
        _ => denied,
    }
}

struct State<'a> {
    hints: crate::dialect::spanner_hints::Hints,
    sql: String,
    snapshot: &'a Snapshot,
    policy: &'a Policy,
    statement: ResolvedStatement,
    plain: BTreeSet<u32>,
    ctes: BTreeMap<String, Vec<scope::Output>>,
    outers: Vec<scope::Scope>,
    depth: usize,
    view_depth: usize,
    view_body: bool,
    extract_allowed: bool,
    extracts: Vec<(usize, OutputRewrite)>,
    replacements: Vec<InputRewrite>,
}
impl State<'_> {
    fn label(&self, col: &ColumnRef) -> Label {
        if self.policy.json_filter(col).is_some() {
            return Label::Masked;
        }
        match self.policy.treatment(col) {
            Some(Treatment::Blind { domain }) => Label::Blind(domain.clone()),
            Some(Treatment::Masked { .. }) => Label::Masked,
            Some(Treatment::Show) => Label::Plain,
            None => Label::Masked,
        }
    }
    fn root(
        &mut self,
        n: &p::Node,
        scope: &scope::Scope,
        context: Context,
        kind: UseKind,
    ) -> Result<expr::Expr> {
        let e = self.expression(n, scope, &context)?;
        if e.bare || e.source.is_some() || matches!(kind, UseKind::Order | UseKind::GroupBy) {
            self.record(&e, kind, &context);
        }
        self.plain.extend(e.params.iter().copied());
        Ok(e)
    }
    fn record(&mut self, e: &expr::Expr, kind: UseKind, context: &Context) {
        if matches!(e.value, ValueSource::JsonLeaf(_))
            && !matches!(kind, UseKind::Equality { .. } | UseKind::IsNull) {
            self.statement.uses.push(ColumnUse { column: e.inputs[0].0.clone(), label: Label::Masked, kind, context: context.clone() });
            return;
        }
        for (column, label) in &e.inputs {
            self.statement.uses.push(ColumnUse {
                column: column.clone(),
                label: if e.label == Label::Tainted {
                    Label::Tainted
                } else {
                    label.clone()
                },
                kind: if matches!(e.value, ValueSource::JsonLeaf(_)) {
                    UseKind::JsonLeaf { kind: Box::new(kind.clone()) }
                } else { kind.clone() },
                context: context.clone(),
            });
        }
    }
}
impl Lowering for PgLowering {
    fn lower(&self, sql: &str, snapshot: &Snapshot, policy: &Policy, types: &[Option<ColumnType>]) -> Result<Vec<ResolvedStatement>> {
        DiscoveryPgLowering { schema_discovery: false }.lower(sql, snapshot, policy, types)
    }
}
impl Lowering for DiscoveryPgLowering {
    fn lower(
        &self,
        sql: &str,
        snapshot: &Snapshot,
        policy: &Policy,
        _param_types: &[Option<ColumnType>],
    ) -> Result<Vec<ResolvedStatement>> {
        if self.schema_discovery && !snapshot.spanner_pg
            && let Some(result) = psql::query(sql, snapshot)
        {
            return Ok(vec![result.statement(sql)]);
        }
        if let Some(statement) = crate::dialect::discovery::pg(sql, self.schema_discovery, snapshot.spanner_pg)? {
            return Ok(vec![statement]);
        }
        let hints = crate::dialect::spanner_hints::Hints::pg(sql, snapshot.spanner_pg)?;
        let parsed = pg_query::parse(sql, 0).map_err(|_| refuse())?;
        if !hints.is_empty() && parsed.protobuf.stmts.len() != 1 { return Err(refuse()); }
        let mut statements = Vec::new();
        for raw in parsed.protobuf.stmts {
            let start = usize::try_from(raw.stmt_location).map_err(|_| refuse())?;
            let end = if raw.stmt_len == 0 {
                sql.len()
            } else {
                start
                    .checked_add(usize::try_from(raw.stmt_len).map_err(|_| refuse())?)
                    .ok_or_else(refuse)?
            };
            if end > sql.len() || start > end {
                return Err(refuse());
            }
            let mut state = State {
                hints: hints.clone(),
                sql: sql.into(),
                snapshot,
                policy,
                statement: empty(Span { start, end }),
                plain: BTreeSet::new(),
                ctes: BTreeMap::new(),
                outers: vec![],
                depth: 0,
                view_depth: 0,
                view_body: false,
                extract_allowed: false,
                extracts: vec![],
                replacements: vec![],
            };
            match node(raw.stmt.as_deref().ok_or_else(refuse)?)? {
                NodeEnum::SelectStmt(s) => {
                    if let Some((output, canonical)) = metadata_select(s) {
                        state.statement.canonical_sql = Some(canonical);
                        state.statement.outputs = vec![output];
                    } else if s.into_clause.is_some() {
                        state.statement.kind = StatementKind::Refused(NyCode::StatementNotAllowed);
                    } else if !state.tokenize(s)? {
                        match state.select(s) {
                            Ok(outputs) => {
                                state.statement.outputs =
                                    outputs.into_iter().map(scope::Output::into_ir).collect()
                            }
                            Err(e) if e.code == NyCode::StatementNotAllowed => {
                                state.plain.clear();
                                state.statement = empty(state.statement.source_span.clone());
                                state.statement.kind =
                                    StatementKind::Refused(NyCode::StatementNotAllowed);
                            }
                            Err(e) => return Err(e),
                        }
                    }
                }
                NodeEnum::VariableShowStmt(s) => match s.name.as_str() {
                    "transaction_isolation" => state.statement.outputs = vec![metadata_output("transaction_isolation")],
                    _ => state.statement.kind = StatementKind::Refused(NyCode::StatementNotAllowed),
                },
                NodeEnum::VariableSetStmt(s) => state.statement.kind = session_setting(s),
                NodeEnum::DeallocateStmt(s) => {
                    state.statement.kind = StatementKind::Deallocate {
                        name: (!s.isall).then(|| s.name.clone()),
                    };
                }
                NodeEnum::DiscardStmt(s) => {
                    state.statement.kind = match s.target() {
                        p::DiscardMode::DiscardAll => {
                            state.statement.canonical_sql = Some("DEALLOCATE ALL");
                            StatementKind::DiscardAll
                        }
                        p::DiscardMode::DiscardPlans => StatementKind::SessionNoop {
                            tag: "DISCARD PLANS",
                        },
                        _ => StatementKind::Refused(NyCode::StatementNotAllowed),
                    };
                }
                NodeEnum::TransactionStmt(t) => {
                    state.statement.kind = match p::TransactionStmtKind::try_from(t.kind)
                        .map_err(|_| refuse())?
                    {
                        p::TransactionStmtKind::TransStmtBegin
                        | p::TransactionStmtKind::TransStmtStart => StatementKind::Begin,
                        p::TransactionStmtKind::TransStmtCommit => StatementKind::Commit,
                        p::TransactionStmtKind::TransStmtRollback => StatementKind::Rollback,
                        p::TransactionStmtKind::TransStmtSavepoint => StatementKind::Savepoint,
                        p::TransactionStmtKind::TransStmtRelease => StatementKind::ReleaseSavepoint,
                        p::TransactionStmtKind::TransStmtRollbackTo => {
                            StatementKind::RollbackToSavepoint
                        }
                        _ => StatementKind::Refused(NyCode::StatementNotAllowed),
                    };
                }
                n @ (NodeEnum::InsertStmt(_)
                | NodeEnum::UpdateStmt(_)
                | NodeEnum::DeleteStmt(_)) => match state.lower_dml(n) {
                    Ok(()) => {}
                    Err(e) if e.code == NyCode::StatementNotAllowed => {
                        state.plain.clear();
                        state.statement = empty(state.statement.source_span.clone());
                        state.statement.kind = StatementKind::Refused(NyCode::StatementNotAllowed);
                    }
                    Err(e) => return Err(e),
                },
                _ => state.statement.kind = StatementKind::Refused(NyCode::StatementNotAllowed),
            }
            if !state.hints.is_empty() && !matches!(state.statement.kind, StatementKind::Select | StatementKind::Insert | StatementKind::Update | StatementKind::Delete) { return Err(refuse()); }
            state.hints.finish(&state.replacements)?;
            if state.statement.canonical_sql.is_some() && !state.hints.is_empty() { return Err(refuse()); }
            if !state.extracts.is_empty() || !state.replacements.is_empty() {
                if state.statement.kind != StatementKind::Select { return Err(json_extract::refusal()); }
                state.statement.kind = StatementKind::JsonSelect { outputs: state.extracts, inputs: state.replacements };
            }
            state.statement.plain_params = state.plain.into_iter().collect();
            statements.push(state.statement);
        }
        Ok(statements)
    }
}
