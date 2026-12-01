//! Fail-closed GoogleSQL lowering. Literals are never decrypted: use named parameters for tokens.
use crate::{
    dialect::Lowering,
    error::{NyCode, Refusal},
    ir::*,
    policy::{Policy, Treatment},
    schema::{ColumnRef, RelationKind, Snapshot},
    value::ColumnType,
};
use sqlparser::{
    ast as a,
    dialect::BigQueryDialect,
    keywords::Keyword,
    parser::Parser,
    tokenizer::{Token, TokenWithSpan, Tokenizer, Word},
};
use std::collections::{BTreeMap, BTreeSet};
pub(crate) mod catalog;
mod expr;
mod json_extract;
mod query;
#[cfg(test)]
mod tests;
/// GoogleSQL lowering entry point.
pub struct GoogleSqlLowering;
type Result<T> = std::result::Result<T, Refusal>;
fn refuse() -> Refusal {
    Refusal::new(NyCode::NotAnalysable, "unsupported GoogleSQL syntax")
}
#[derive(Clone)]
struct Output {
    base: bool,
    ir: OutputColumn,
    inputs: Vec<(ColumnRef, Label)>,
}
#[derive(Clone)]
struct Bound {
    schema: String,
    table: String,
    output: Output,
    visible: bool,
    qualified: bool,
    ordinal: usize,
}
type Scope = Vec<Bound>;
struct State<'a> {
    sql: &'a str,
    hints: crate::dialect::spanner_hints::Hints,
    catalog_read: bool,
    schema_discovery: bool,
    user_read: bool,
    json_outputs: Vec<(usize, OutputRewrite)>,
    json_inputs: Vec<InputRewrite>,
    snapshot: &'a Snapshot,
    policy: &'a Policy,
    stmt: ResolvedStatement,
    names: Vec<String>,
    plain: BTreeSet<u32>,
    ctes: BTreeMap<String, Vec<Output>>,
    outers: Vec<Scope>,
    depth: usize,
    view_depth: usize,
    sql_has_backslash: bool,
    sequence_calls: BTreeSet<(u64, u64)>,
}
// sqlparser understands RETURNING. Adapt Spanner's clause for analysis only;
// the proxy still forwards the original SQL and its original parameter names.
fn parse_then_return(located: &[TokenWithSpan]) -> Option<Vec<a::Statement>> {
    let tokens = located.iter().map(|t| t.token.clone()).collect::<Vec<_>>();
    let Token::Word(first) = tokens.first()? else {
        return None;
    };
    if !matches!(first.keyword, Keyword::INSERT | Keyword::UPDATE | Keyword::DELETE) {
        return None;
    }
    let mut nesting = 0usize;
    let mut clause = None;
    for (index, pair) in tokens.windows(2).enumerate() {
        match &pair[0] {
            Token::LParen | Token::LBracket | Token::Word(Word { keyword: Keyword::CASE, .. }) => {
                nesting += 1;
            }
            Token::RParen | Token::RBracket | Token::Word(Word { keyword: Keyword::END, .. }) => {
                nesting = nesting.checked_sub(1)?;
            }
            _ => {}
        }
        if nesting == 0
            && matches!(
                pair,
                [
                    Token::Word(Word { keyword: Keyword::THEN, .. }),
                    Token::Word(Word { keyword: Keyword::RETURN, .. }),
                ]
            )
        {
            if clause.is_some() {
                return None;
            }
            clause = Some(index);
        }
    }
    let index = clause?;
    if matches!(tokens.get(index + 2), Some(Token::Word(w)) if w.keyword == Keyword::WITH) {
        return None;
    }
    let mut normalized = located.to_vec();
    normalized.splice(index..index + 2, [TokenWithSpan { token: Token::make_keyword("RETURNING"), span: located[index].span }]);
    Parser::new(&BigQueryDialect {})
        .with_tokens_with_locations(normalized)
        .parse_statements()
        .ok()
}

fn has_returning(statement: &a::Statement) -> bool {
    match statement {
        a::Statement::Insert(i) => i.returning.is_some(),
        a::Statement::Update { returning, .. } => returning.is_some(),
        a::Statement::Delete(d) => d.returning.is_some(),
        _ => false,
    }
}

// Remove only SEQUENCE in an exact built-in call, retaining byte offsets for
// JSON rewrites. This analysis copy is never forwarded to Spanner.
fn normalize_sequences(sql: &str) -> Result<(String, BTreeSet<(u64, u64)>)> {
    let tokens = Tokenizer::new(&BigQueryDialect {}, sql)
        .tokenize_with_location().map_err(|_| refuse())?
        .into_iter().filter(|t| !matches!(t.token, Token::Whitespace(_))).collect::<Vec<_>>();
    let mut normalized = sql.to_owned();
    let mut calls = BTreeSet::new();
    for (i, token) in tokens.iter().enumerate() {
        if !matches!(&token.token, Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("get_next_sequence_value"))
            || i > 0 && matches!(tokens[i-1].token, Token::Period)
            || !matches!(tokens.get(i+1).map(|t| &t.token), Some(Token::LParen))
            || !matches!(tokens.get(i+2).map(|t| &t.token), Some(Token::Word(w)) if w.keyword == Keyword::SEQUENCE)
        { continue; }
        let mut j = i + 3;
        loop {
            if !matches!(tokens.get(j).map(|t| &t.token), Some(Token::Word(w)) if w.quote_style.is_some() || w.keyword == Keyword::NoKeyword) {
                return Err(refuse());
            }
            j += 1;
            if !matches!(tokens.get(j).map(|t| &t.token), Some(Token::Period)) { break; }
            j += 1;
        }
        if !matches!(tokens.get(j).map(|t| &t.token), Some(Token::RParen)) { return Err(refuse()); }
        let start = json_extract::offset(sql, tokens[i+2].span.start)?;
        let end = json_extract::offset(sql, tokens[i+2].span.end)?;
        normalized.replace_range(start..end, &" ".repeat(end-start));
        calls.insert((token.span.start.line, token.span.start.column));
    }
    Ok((normalized, calls))
}

/// Lower exactly one GoogleSQL statement, returning parameter names in textual occurrence order.
pub fn lower_gsql(
    sql: &str,
    snapshot: &Snapshot,
    policy: &Policy,
) -> Result<(ResolvedStatement, Vec<String>)> {
    lower_gsql_with_discovery(sql, snapshot, policy, false)
}
/// Lower with explicit permission for the closed names-only catalog subset.
pub fn lower_gsql_with_discovery(sql: &str, snapshot: &Snapshot, policy: &Policy, schema_discovery: bool) -> Result<(ResolvedStatement, Vec<String>)> {
    let (hints, blanked_sql) = crate::dialect::spanner_hints::Hints::gsql(sql)?;
    // Both analysis passes retain byte offsets and line/column locations in sql.
    let (analysis_sql, sequence_calls) = normalize_sequences(&blanked_sql)?;
    let catalog_grammar = crate::dialect::discovery::gsql(&analysis_sql, schema_discovery)?;
    let (parsed, then_return) = match Parser::parse_sql(&BigQueryDialect {}, &analysis_sql) {
        Ok(parsed) => (parsed, false),
        Err(_) => {
            let mut tokens = Tokenizer::new(&BigQueryDialect {}, &analysis_sql)
                .tokenize_with_location()
                .map_err(|_| refuse())?;
            tokens.retain(|token| !matches!(token.token, Token::Whitespace(_)));
            while matches!(tokens.last().map(|t| &t.token), Some(Token::SemiColon)) {
                tokens.pop();
            }
            if tokens.iter().any(|token| matches!(token.token, Token::SemiColon)) {
                return Err(refuse());
            }
            if let Some(parsed) = parse_then_return(&tokens) {
                (parsed, true)
            } else {
                // Classifying unparsable Spanner DDL/DCL as refused never accepts input.
                match tokens.first().map(|t| &t.token) {
                    Some(Token::Word(word))
                        if matches!(
                            word.keyword,
                            Keyword::CREATE
                                | Keyword::ALTER
                                | Keyword::DROP
                                | Keyword::GRANT
                                | Keyword::REVOKE
                                | Keyword::RENAME
                                | Keyword::TRUNCATE
                                | Keyword::ANALYZE
                        ) =>
                    {
                        return Ok((
                            ResolvedStatement {
                                canonical_sql: None,
                                kind: StatementKind::Refused(NyCode::StatementNotAllowed),
                                outputs: vec![],
                                uses: vec![],
                                writes: vec![],
                                deletes_from: None,
                                omits: vec![],
                                param_count: 0,
                                plain_params: vec![],
                                source_span: Span {
                                    start: 0,
                                    end: sql.len(),
                                },
                            },
                            vec![],
                        ));
                    }
                    _ => return Err(refuse()),
                }
            }
        }
    };
    if parsed.len() != 1 || has_returning(&parsed[0]) != then_return {
        return Err(refuse());
    }
    let tokens = Tokenizer::new(&BigQueryDialect {}, &analysis_sql)
        .tokenize()
        .map_err(|_| refuse())?;
    let mut names = vec![];
    let mut ts = tokens
        .iter()
        .filter(|t| !matches!(t, Token::Whitespace(_)))
        .peekable();
    while let Some(t) = ts.next() {
        if matches!(t, Token::AtSign) {
            match ts.next() {
                Some(Token::Word(w)) => {
                    if !names.contains(&w.value) {
                        names.push(w.value.clone())
                    }
                }
                _ => return Err(refuse()),
            }
        }
    }
    let mut s = State {
        sql, hints, schema_discovery, catalog_read: false, user_read: false, json_outputs: vec![], json_inputs: vec![],
        snapshot,
        policy,
        stmt: ResolvedStatement {
            canonical_sql: None,
            kind: StatementKind::Select,
            outputs: vec![],
            uses: vec![],
            writes: vec![],
            deletes_from: None,
            omits: vec![],
            param_count: u32::try_from(names.len()).map_err(|_| refuse())?,
            plain_params: vec![],
            source_span: Span {
                start: 0,
                end: sql.len(),
            },
        },
        names,
        plain: BTreeSet::new(),
        ctes: BTreeMap::new(),
        outers: vec![],
        depth: 0,
        view_depth: 0,
        sql_has_backslash: sql.contains('\\'),
        sequence_calls,
    };
    s.statement(&parsed[0])?;
    if s.catalog_read && (!catalog_grammar || s.user_read || s.stmt.kind != StatementKind::Select) { return Err(refuse()); }
    s.hints.finish(&s.json_inputs)?;
    if !s.json_outputs.is_empty() || !s.json_inputs.is_empty() {
        if s.stmt.kind != StatementKind::Select { return Err(refuse()); }
        s.stmt.kind = StatementKind::JsonSelect { outputs: s.json_outputs, inputs: s.json_inputs };
    }
    s.stmt.plain_params = s.plain.into_iter().collect();
    Ok((s.stmt, s.names))
}
impl Lowering for GoogleSqlLowering {
    fn lower(
        &self,
        sql: &str,
        snapshot: &Snapshot,
        policy: &Policy,
        _param_types: &[Option<ColumnType>],
    ) -> Result<Vec<ResolvedStatement>> {
        Ok(vec![lower_gsql(sql, snapshot, policy)?.0])
    }
}
impl State<'_> {
    fn label(&self, c: &ColumnRef) -> Label {
        if self.policy.json_filter(c).is_some() {
            return Label::Masked;
        }
        match self.policy.treatment(c) {
            Some(Treatment::Blind { domain }) => Label::Blind(domain.clone()),
            Some(Treatment::Masked { .. }) => Label::Masked,
            Some(Treatment::Show) => Label::Plain,
            None => Label::Masked,
        }
    }
    fn record(&mut self, e: &expr::Expr, kind: UseKind, context: &Context) {
        if matches!(e.value, ValueSource::JsonLeaf(_)) && !matches!(kind, UseKind::Equality { .. } | UseKind::IsNull) {
            for (column, _) in &e.inputs { self.stmt.uses.push(ColumnUse { column: column.clone(), label: Label::Masked, kind: kind.clone(), context: context.clone() }); }
            return;
        }
        for (c, l) in &e.inputs {
            self.stmt.uses.push(ColumnUse {
                column: c.clone(),
                label: if e.label == Label::Tainted {
                    Label::Tainted
                } else {
                    l.clone()
                },
                kind: if matches!(e.value, ValueSource::JsonLeaf(_)) { UseKind::JsonLeaf { kind: Box::new(kind.clone()) } } else { kind.clone() },
                context: context.clone(),
            })
        }
    }
    fn root(
        &mut self,
        n: &a::Expr,
        scope: &Scope,
        context: Context,
        kind: UseKind,
    ) -> Result<expr::Expr> {
        let e = self.expression(n, scope, &context)?;
        if e.bare || e.source.is_some() || matches!(kind, UseKind::Order | UseKind::GroupBy) {
            self.record(&e, kind, &context)
        }
        self.plain.extend(&e.params);
        Ok(e)
    }
    fn resolve(&self, names: &[a::Ident], scope: &Scope) -> Result<Output> {
        for scope in std::iter::once(scope).chain(self.outers.iter().rev()) {
            let mut found = scope.iter().filter(|b| match names {
                [c] => b.visible && b.output.ir.name.to_lowercase() == c.value.to_lowercase(),
                [t, c] => {
                    b.qualified
                        && b.table.to_lowercase() == t.value.to_lowercase()
                        && b.output.ir.name.to_lowercase() == c.value.to_lowercase()
                }
                [s, t, c] => {
                    b.qualified
                        && b.schema.to_lowercase() == s.value.to_lowercase()
                        && b.table.to_lowercase() == t.value.to_lowercase()
                        && b.output.ir.name.to_lowercase() == c.value.to_lowercase()
                }
                _ => false,
            });
            if let Some(b) = found.next() {
                if found.next().is_some() {
                    return Err(refuse());
                }
                return Ok(b.output.clone());
            }
            if names.len() > 1
                && scope
                    .iter()
                    .any(|b| b.table.to_lowercase() == names[names.len() - 2].value.to_lowercase())
            {
                return Err(if self.catalog_read { Refusal::new(NyCode::MaskedExpression, "metadata column is not exposed") } else { refuse() });
            }
        }
        Err(if self.catalog_read { Refusal::new(NyCode::MaskedExpression, "metadata column is not exposed") } else { refuse() })
    }
    fn relation(&mut self, name: &a::ObjectName) -> Result<crate::schema::Relation> {
        let (schema, table) = match name.0.as_slice() {
            [t] => t.value.split_once('.').filter(|(schema,_)| catalog::is_schema(schema) || catalog::is_system(schema)).unwrap_or(("",t.value.as_str())),
            [s, t] => (s.value.as_str(), t.value.as_str()),
            _ => return Err(refuse()),
        };
        if catalog::is_system(schema) { return Err(refuse()); }
        if catalog::is_schema(schema) {
            if !self.schema_discovery { return Err(refuse()); }
            if self.user_read { return Err(refuse()); }
            self.catalog_read = true;
            return catalog::relation(table).ok_or_else(refuse);
        }
        if self.catalog_read { return Err(refuse()); }
        self.user_read = true;
        let mut rs = self.snapshot.relations.iter().filter(|r| {
            r.schema.to_lowercase() == schema.to_lowercase()
                && r.name.to_lowercase() == table.to_lowercase()
        });
        let r = rs.next().ok_or_else(refuse)?;
        if rs.next().is_some() {
            return Err(refuse());
        }
        Ok(r.clone())
    }
    fn bind(
        outputs: Vec<Output>,
        schema: String,
        table: String,
        alias: Option<&a::TableAlias>,
    ) -> Result<Scope> {
        let mut outputs = outputs;
        if let Some(al) = alias {
            if al.columns.len() > outputs.len() || al.columns.iter().any(|c| c.data_type.is_some())
            {
                return Err(refuse());
            }
            for (o, n) in outputs.iter_mut().zip(&al.columns) {
                o.ir.name = n.name.value.clone()
            }
        }
        Ok(outputs
            .into_iter()
            .enumerate()
            .map(|(ordinal, output)| Bound {
                schema: if alias.is_some() {
                    String::new()
                } else {
                    schema.clone()
                },
                table: alias.map_or_else(|| table.clone(), |a| a.name.value.clone()),
                output,
                visible: true,
                qualified: true,
                ordinal,
            })
            .collect())
    }
    fn table_outputs(&self, r: &crate::schema::Relation) -> Vec<Output> {
        r.columns
            .iter()
            .map(|c| {
                let col = ColumnRef {
                    schema: r.schema.clone(),
                    table: r.name.clone(),
                    column: c.name.clone(),
                };
                let metadata = catalog::is_schema(&r.schema);
                let label = if metadata { Label::Plain } else { self.label(&col) };
                Output {
                    base: r.kind == RelationKind::Table,
                    inputs: if label == Label::Plain {
                        vec![]
                    } else {
                        vec![(col.clone(), label.clone())]
                    },
                    ir: OutputColumn {
                        name: c.name.clone(),
                        label,
                        source: if metadata { None } else { Some(col) },
                        ty: Some(c.ty.clone()),
                    },
                }
            })
            .collect()
    }
}
