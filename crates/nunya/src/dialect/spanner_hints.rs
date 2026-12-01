//! Spanner hints are checked before analysis and preserved in forwarded SQL.
use crate::{
    error::{NyCode, Refusal},
    ir::{InputRewrite, Span},
    policy::{Policy, Treatment},
    schema::{ColumnRef, Relation, RelationKind, Snapshot},
};
use sqlparser::{
    dialect::BigQueryDialect,
    tokenizer::{Location, Token, Tokenizer, Whitespace},
};
use std::collections::BTreeSet;

type Result<T> = std::result::Result<T, Refusal>;
fn refuse() -> Refusal {
    Refusal::new(NyCode::NotAnalysable, "unsupported Spanner hint")
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Position {
    Statement,
    Join,
    Table,
}
#[derive(Clone)]
struct Group {
    span: Span,
    previous_end: Option<usize>,
    position: Position,
    entries: Vec<(String, String)>,
    checked: bool,
}

#[derive(Clone, Default)]
pub(crate) struct Hints {
    groups: Vec<Group>,
}

/// Convert tokenizer character locations to original UTF-8 byte offsets.
pub(crate) fn offset(sql: &str, location: Location) -> Result<usize> {
    let mut line = 1;
    let mut column = 1;
    for (i, c) in sql.char_indices() {
        if line == location.line && column == location.column {
            return Ok(i);
        }
        if c == '\n' {
            line += 1;
            column = 1;
        } else {
            column += 1;
        }
    }
    if line == location.line && column == location.column {
        Ok(sql.len())
    } else {
        Err(refuse())
    }
}
fn space(t: &Token) -> bool {
    matches!(
        t,
        Token::Whitespace(Whitespace::Space | Whitespace::Tab | Whitespace::Newline)
    )
}
fn word(t: &Token) -> Result<String> {
    match t {
        Token::Word(w) if w.quote_style.is_none() && w.value.is_ascii() => Ok(w.value.clone()),
        _ => Err(refuse()),
    }
}
fn entries(tokens: &[Token]) -> Result<Vec<(String, String)>> {
    let ts: Vec<_> = tokens.iter().filter(|t| !space(t)).collect();
    let mut out = vec![];
    let mut keys = BTreeSet::new();
    let mut i = 0;
    loop {
        let key = word(ts.get(i).ok_or_else(refuse)?)?.to_ascii_uppercase();
        if !keys.insert(key.clone()) || ts.get(i + 1) != Some(&&Token::Eq) {
            return Err(refuse());
        }
        let value = match ts.get(i + 2).ok_or_else(refuse)? {
            Token::Number(n, false) if n.bytes().all(|b| b.is_ascii_digit()) => n.clone(),
            t => word(t)?,
        };
        out.push((key, value));
        i += 3;
        if i == ts.len() {
            return Ok(out);
        }
        if ts.get(i) != Some(&&Token::Comma) {
            return Err(refuse());
        }
        i += 1;
    }
}
fn valid(key: &str, value: &str, position: Position) -> bool {
    let v = value.to_ascii_uppercase();
    let boolean = matches!(v.as_str(), "TRUE" | "FALSE");
    match (position, key) {
        (Position::Table, "FORCE_INDEX") => true, // Resolved against the base table below.
        (Position::Table, "GROUPBY_SCAN_OPTIMIZATION") => v == "FALSE",
        (Position::Statement | Position::Table, "SCAN_METHOD") => {
            matches!(v.as_str(), "BATCH" | "ROW" | "COLUMNAR" | "NO_COLUMNAR")
        }
        (Position::Join, "JOIN_METHOD" | "JOIN_TYPE") => matches!(
            v.as_str(),
            "HASH_JOIN" | "APPLY_JOIN" | "PUSH_BROADCAST_HASH_JOIN"
        ),
        (Position::Join, "HASH_JOIN_BUILD_SIDE") => {
            matches!(v.as_str(), "BUILD_LEFT" | "BUILD_RIGHT")
        }
        (Position::Join, "HASH_JOIN_EXECUTION") => matches!(v.as_str(), "ONE_PASS" | "MULTI_PASS"),
        (Position::Join, "BATCH_MODE")
        | (Position::Statement | Position::Join, "FORCE_JOIN_ORDER") => boolean,
        (
            Position::Statement,
            "USE_ADDITIONAL_PARALLELISM"
            | "ALLOW_DISTRIBUTED_MERGE"
            | "ALLOW_TIMESTAMP_PREDICATE_PUSHDOWN",
        ) => boolean,
        (Position::Statement, "LOCK_SCANNED_RANGES") => {
            matches!(v.as_str(), "EXCLUSIVE" | "SHARED")
        }
        (Position::Statement, "EXECUTION_METHOD") => matches!(v.as_str(), "BATCH" | "ROW"),
        (Position::Statement, "OPTIMIZER_VERSION") => {
            v == "LATEST_VERSION" || value.parse::<u64>().is_ok_and(|n| n > 0)
        }
        (Position::Statement, "OPTIMIZER_STATISTICS_PACKAGE") => value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_'),
        _ => false,
    }
}
impl Hints {
    fn add(
        &mut self,
        span: Span,
        previous: Option<(usize, bool)>,
        entries: Vec<(String, String)>,
    ) -> Result<()> {
        let position = match previous {
            None => Position::Statement,
            Some((_, true)) => Position::Join,
            _ => Position::Table,
        };
        if entries.iter().any(|(k, v)| !valid(k, v, position)) {
            return Err(refuse());
        }
        self.groups.push(Group {
            span,
            previous_end: previous.map(|p| p.0),
            position,
            entries,
            checked: position == Position::Statement,
        });
        Ok(())
    }
    /// Tokenize once, remove only real hint groups, and verify the blanked token stream.
    pub(crate) fn gsql(sql: &str) -> Result<(Self, String)> {
        let tokens = Tokenizer::new(&BigQueryDialect {}, sql)
            .tokenize_with_location()
            .map_err(|_| refuse())?;
        let mut hints = Self::default();
        let mut expected = vec![];
        let mut previous = None;
        let mut bytes = sql.as_bytes().to_vec();
        let mut i = 0;
        while i < tokens.len() {
            let token = &tokens[i];
            if token.token == Token::AtSign {
                let mut j = i + 1;
                while tokens.get(j).is_some_and(|t| space(&t.token)) {
                    j += 1;
                }
                if tokens.get(j).is_some_and(|t| t.token == Token::LBrace) {
                    let body = j + 1;
                    while tokens.get(j).is_some_and(|t| t.token != Token::RBrace) {
                        j += 1;
                    }
                    let end = tokens.get(j).ok_or_else(refuse)?;
                    let span = Span {
                        start: offset(sql, token.span.start)?,
                        end: offset(sql, end.span.end)?,
                    };
                    let raw = &sql[span.start..span.end];
                    if !raw.is_ascii() {
                        return Err(refuse());
                    }
                    let values = tokens[body..j]
                        .iter()
                        .map(|t| t.token.clone())
                        .collect::<Vec<_>>();
                    if let Some((end, _)) = previous
                        && !sql[end..span.start]
                            .bytes()
                            .all(|b| b.is_ascii_whitespace())
                    {
                        return Err(refuse());
                    }
                    hints.add(span.clone(), previous, entries(&values)?)?;
                    for b in &mut bytes[span.start..span.end] {
                        if !matches!(*b, b'\n' | b'\r') {
                            *b = b' ';
                        }
                    }
                    i = j + 1;
                    // A second consecutive group cannot reuse the first group's anchor.
                    previous = Some((span.end, false));
                    continue;
                }
            }
            if !matches!(token.token, Token::Whitespace(_)) {
                expected.push(token.token.clone());
                previous = Some((
                    offset(sql, token.span.end)?,
                    matches!(&token.token, Token::Word(w) if w.keyword == sqlparser::keywords::Keyword::JOIN),
                ));
            }
            i += 1;
        }
        let blanked = String::from_utf8(bytes).map_err(|_| refuse())?;
        let mut actual = Tokenizer::new(&BigQueryDialect {}, &blanked)
            .tokenize()
            .map_err(|_| refuse())?;
        actual.retain(|t| !matches!(t, Token::Whitespace(_)));
        if actual != expected {
            return Err(refuse());
        }
        Ok((hints, blanked))
    }
    /// PostgreSQL's scanner owns literal and nested-comment boundaries.
    pub(crate) fn pg(sql: &str, spanner_pg: bool) -> Result<Self> {
        use pg_query::protobuf::Token as P;
        let tokens = pg_query::scan(sql).map_err(|_| refuse())?.tokens;
        let mut hints = Self::default();
        let mut previous = None;
        for t in tokens {
            let start = usize::try_from(t.start).map_err(|_| refuse())?;
            let end = usize::try_from(t.end).map_err(|_| refuse())?;
            let raw = sql.get(start..end).ok_or_else(refuse)?;
            if t.token() == P::CComment {
                let body = raw
                    .strip_prefix("/*")
                    .and_then(|s| s.strip_suffix("*/"))
                    .ok_or_else(refuse)?;
                if spanner_pg && body.contains("/*") {
                    return Err(refuse());
                }
                // PostgreSQL extensions can interpret optimizer comments too.
                // Scan every route, including nested comments, without treating
                // literal contents or ordinary PostgreSQL comments as hints.
                if raw.contains("/*+")
                    || (!spanner_pg && body.split("/*").any(|part| part.trim_start().starts_with('@')))
                {
                    return Err(refuse());
                }
                if let Some(body) = body.trim_start().strip_prefix('@') {
                    if !spanner_pg || !raw.is_ascii() {
                        return Err(refuse());
                    }
                    let values = Tokenizer::new(&BigQueryDialect {}, body)
                        .tokenize()
                        .map_err(|_| refuse())?;
                    if let Some((end, _)) = previous
                        && !sql[end..start].bytes().all(|b| b.is_ascii_whitespace())
                    {
                        return Err(refuse());
                    }
                    hints.add(Span { start, end }, previous, entries(&values)?)?;
                    previous = Some((end, false));
                }
            } else if t.token() != P::SqlComment {
                previous = Some((end, t.token() == P::Join));
            }
        }
        Ok(hints)
    }
    pub(crate) fn requires_write(&self) -> bool {
        self.groups
            .iter()
            .any(|g| g.entries.iter().any(|(k, _)| k == "LOCK_SCANNED_RANGES"))
    }
    pub(crate) fn is_empty(&self) -> bool {
        self.groups.is_empty()
    }
    /// Bind a join group to the actual right-hand named relation in the AST.
    pub(crate) fn join(&mut self, sql: &str, start: usize) {
        for group in &mut self.groups {
            if group.position == Position::Join && group.span.end <= start
                && sql[group.span.end..start].bytes().all(|b| b.is_ascii_whitespace()) {
                group.checked = true;
            }
        }
    }
    pub(crate) fn table(
        &mut self,
        end: usize,
        r: &Relation,
        snapshot: &Snapshot,
        policy: &Policy,
    ) -> Result<()> {
        for group in &mut self.groups {
            if group.position != Position::Table || group.previous_end != Some(end) {
                continue;
            }
            if r.kind != RelationKind::Table {
                return Err(refuse());
            }
            for (key, value) in &group.entries {
                if key == "FORCE_INDEX" && !value.eq_ignore_ascii_case("_BASE_TABLE") {
                    for key in snapshot.spanner_index_keys(r, value).ok_or_else(refuse)? {
                        let column = ColumnRef {
                            schema: r.schema.clone(),
                            table: r.name.clone(),
                            column: key,
                        };
                        if policy.treatment(&column) != Some(&Treatment::Show)
                            || policy.json_filter(&column).is_some()
                        {
                            return Err(refuse());
                        }
                    }
                }
            }
            group.checked = true;
        }
        Ok(())
    }
    pub(crate) fn pg_table(
        &mut self,
        sql: &str,
        location: i32,
        r: &Relation,
        snapshot: &Snapshot,
        policy: &Policy,
    ) -> Result<()> {
        let start = usize::try_from(location).map_err(|_| refuse())?;
        let tokens = pg_query::scan(sql).map_err(|_| refuse())?.tokens;
        let mut iter = tokens.iter().filter(|t| t.start >= location);
        let mut end = usize::try_from(iter.next().ok_or_else(refuse)?.end).map_err(|_| refuse())?;
        if start > end {
            return Err(refuse());
        }
        while let Some(dot) = iter.next() {
            if dot.token() != pg_query::protobuf::Token::Ascii46 {
                break;
            }
            end = usize::try_from(iter.next().ok_or_else(refuse)?.end).map_err(|_| refuse())?;
        }
        self.table(end, r, snapshot, policy)
    }
    pub(crate) fn finish(&self, inputs: &[InputRewrite]) -> Result<()> {
        if self.groups.iter().any(|g| !g.checked) {
            return Err(refuse());
        }
        self.check_spans(inputs)
    }
    pub(crate) fn check_spans(&self, inputs: &[InputRewrite]) -> Result<()> {
        if inputs.iter().any(|i| match i {
            InputRewrite::ReplaceSpan { span, .. } => self.intersects(span),
            _ => false,
        }) {
            return Err(refuse());
        }
        Ok(())
    }
    pub(crate) fn intersects(&self, span: &Span) -> bool {
        self.groups
            .iter()
            .any(|g| span.start < g.span.end && g.span.start < span.end)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        dialect::{Lowering, googlesql::lower_gsql, pg::PgLowering},
        ir::check::check,
        policy::{DomainName, ReadLogSink},
        schema::{Column, SpannerIndex},
        value::ColumnType,
    };
    use std::collections::BTreeMap;

    fn fixture() -> (Snapshot, Policy) {
        let relation = Relation {
            schema: "".into(),
            name: "records".into(),
            kind: RelationKind::Table,
            columns: ["id", "secret", "hidden", "payload"]
                .into_iter()
                .map(|name| Column {
                    name: name.into(),
                    ty: ColumnType::Text,
                    nullable: true,
                    generated: None,
                    default: None,
                })
                .collect(),
            primary_key: vec!["id".into()],
            view_definition: None,
        };
        let mut snapshot = Snapshot::new(vec![relation], vec![], vec!["".into()], 0);
        for (name, key, kind) in [
            ("by_id", "id", "INDEX"),
            ("by_secret", "secret", "INDEX"),
            ("by_hidden", "hidden", "INDEX"),
            ("by_unknown", "missing", "INDEX"),
            ("search_id", "id", "SEARCH"),
            ("vector_id", "id", "VECTOR"),
        ] {
            snapshot.spanner_indexes.push(SpannerIndex {
                schema: "".into(),
                table: "records".into(),
                name: name.into(),
                index_type: kind.into(),
                key_columns: vec![key.into()],
                null_filtered: false, enforced_unique: false,
            });
        }
        let mut policy = Policy {
            retired_domains: Default::default(),
            allow_masked_key_writes: Default::default(),
            json_filters: BTreeMap::new(),
            columns: BTreeMap::new(),
            domains: BTreeMap::new(),
            snapshot_max_age_ms: 0,
            readlog: ReadLogSink::Stdout,
        };
        for (name, treatment) in [
            ("id", Treatment::Show),
            ("payload", Treatment::Show),
            (
                "secret",
                Treatment::Blind {
                    domain: DomainName("secret".into()),
                },
            ),
            ("hidden", Treatment::Masked { placeholder: None }),
        ] {
            policy.columns.insert(
                ColumnRef {
                    schema: "".into(),
                    table: "records".into(),
                    column: name.into(),
                },
                treatment,
            );
        }
        (snapshot, policy)
    }
    #[test]
    fn allowed_gsql_hints_preserve_original_bytes_and_parameters() {
        let (s, p) = fixture();
        for sql in [
            "@{OPTIMIZER_VERSION=7,OPTIMIZER_STATISTICS_PACKAGE=latest,FORCE_JOIN_ORDER=TRUE} SELECT id FROM records",
            "@{USE_ADDITIONAL_PARALLELISM=FALSE,ALLOW_DISTRIBUTED_MERGE=TRUE,SCAN_METHOD=ROW,EXECUTION_METHOD=BATCH,ALLOW_TIMESTAMP_PREDICATE_PUSHDOWN=TRUE} SELECT id FROM records",
            "SELECT id FROM records@{FORCE_INDEX=BY_ID,GROUPBY_SCAN_OPTIMIZATION=FALSE,SCAN_METHOD=BATCH} r WHERE id=@value",
            "SELECT id FROM records @{FORCE_INDEX=_BASE_TABLE}",
            "SELECT l.id FROM records l JOIN @{JOIN_METHOD=HASH_JOIN,HASH_JOIN_BUILD_SIDE=BUILD_LEFT,HASH_JOIN_EXECUTION=ONE_PASS,FORCE_JOIN_ORDER=TRUE} records r ON l.id=r.id",
            "SELECT l.id FROM records l JOIN @{JOIN_METHOD=APPLY_JOIN,BATCH_MODE=FALSE} records r ON l.id=r.id",
            "SELECT l.id FROM records l JOIN @{JOIN_TYPE=PUSH_BROADCAST_HASH_JOIN} records r ON l.id=r.id",
            "SELECT id FROM (SELECT id FROM records@{FORCE_INDEX=by_id}) r",
            "INSERT INTO records (id) SELECT id FROM records@{FORCE_INDEX=by_id}",
            "@{OPTIMIZER_VERSION=latest_version} UPDATE records SET id='x' THEN RETURN id",
            "SELECT '?' AS note,id FROM records\n@{\nFORCE_INDEX=by_id\n}",
        ] {
            let (statement, names) =
                lower_gsql(sql, &s, &p).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
            let plan = check(&statement, &p, &s).unwrap();
            assert!(plan.inputs.is_empty());
            assert_eq!(
                crate::ir::rewrite::splice(sql, &[]).unwrap().as_bytes(),
                sql.as_bytes()
            );
            assert_eq!(
                names,
                if sql.contains("@value") {
                    vec!["value".to_owned()]
                } else {
                    vec![]
                }
            );
            assert!(statement.canonical_sql.is_none());
        }
    }
    #[test]
    fn unsafe_gsql_hints_refuse_ny004() {
        let (s, p) = fixture();
        for sql in [
            "SELECT id FROM records@{FORCE_INDEX=by_secret}",
            "SELECT id FROM records@{FORCE_INDEX=by_hidden}",
            "SELECT id FROM records@{FORCE_INDEX=by_unknown}",
            "SELECT id FROM records@{FORCE_INDEX=missing}",
            "SELECT id FROM records@{FORCE_INDEX=search_id}",
            "SELECT id FROM records@{FORCE_INDEX=vector_id}",
            "SELECT id FROM records@{GROUPBY_SCAN_OPTIMIZATION=TRUE}",
            "SELECT id FROM records@{INDEX_STRATEGY=FORCE_INDEX_UNION}",
            "SELECT id FROM records@{SCAN_METHOD=FAST}",
            "SELECT id FROM records@{FORCE_INDEX='by_id'}",
            "SELECT id FROM records@{FORCE_INDEX=`by_id`}",
            "SELECT id FROM records@{FORCE_INDEX=@index}",
            "SELECT id FROM records@{FORCE_INDEX=by_id,force_index=by_id}",
            "SELECT id FROM records@{FORCE_INDEX={by_id}}",
            "SELECT id FROM records@{FORCE_INDEX=by_id /* comment */}",
            "SELECT id FROM records@{FORCE_INDEX=by_é}",
            "SELECT id FROM records@{FORCE_INDEX=by_id,}",
            "SELECT id FROM records@{}",
            "SELECT id FROM records r@{FORCE_INDEX=by_id}",
            "SELECT 1 AS join@{JOIN_METHOD=HASH_JOIN}",
            "SELECT id FROM records WHERE @{SCAN_METHOD=ROW} id='x'",
            "@{FORCE_INDEX=by_id} SELECT id FROM records",
            "SELECT id FROM records@{OPTIMIZER_VERSION=1}",
            "SELECT l.id FROM records l JOIN@{JOIN_METHOD=MERGE_JOIN} records r ON l.id=r.id",
            "SELECT l.id FROM records l JOIN@{JOIN_METHOD=FAST} records r ON l.id=r.id",
            "SELECT id FROM records GROUP@{GROUP_METHOD=STREAM_GROUP} BY id",
            "WITH c AS (SELECT id FROM records) SELECT id FROM c@{FORCE_INDEX=_BASE_TABLE}",
            "UPDATE records@{FORCE_INDEX=by_id} SET id='x'",
            "DELETE FROM records@{FORCE_INDEX=by_id}",
            "INSERT INTO records@{FORCE_INDEX=by_id} (id) VALUES ('x')",
            "SELECT id FROM records@{LOCK_SCANNED_RANGES=EXCLUSIVE}",
            "@{OPTIMIZER_VERSION=latest_version+1} SELECT id FROM records",
            "@{USE_ADDITIONAL_PARALLELISM=1} SELECT id FROM records",
        ] {
            assert_eq!(
                lower_gsql(sql, &s, &p).unwrap_err().code,
                NyCode::NotAnalysable,
                "{sql}"
            );
        }
    }
    #[test]
    fn unique_index_proof_does_not_relax_sql_force_index() {
        let (mut s, p) = fixture();
        for index in &mut s.spanner_indexes { index.enforced_unique = true; }
        assert_eq!(lower_gsql("SELECT secret FROM records@{FORCE_INDEX=by_secret} WHERE secret=@value", &s, &p).unwrap_err().code, NyCode::NotAnalysable);
    }
    #[test]
    fn index_ambiguity_json_rules_and_unknown_policy_refuse() {
        let (mut s, mut p) = fixture();
        let sql = "SELECT id FROM records@{FORCE_INDEX=by_id}";
        s.spanner_indexes.push(s.spanner_indexes[0].clone());
        assert!(lower_gsql(sql, &s, &p).is_err());
        s.spanner_indexes.pop();
        p.json_filters.insert(
            ColumnRef {
                schema: "".into(),
                table: "records".into(),
                column: "id".into(),
            },
            crate::policy::JsonColumnFilter {
                rules: vec![],
                mode: crate::json::filter::JsonMode::Show,
            },
        );
        assert!(lower_gsql(sql, &s, &p).is_err());
        p.json_filters.clear();
        p.columns.remove(&ColumnRef {
            schema: "".into(),
            table: "records".into(),
            column: "id".into(),
        });
        assert!(lower_gsql(sql, &s, &p).is_err());
        s.relations[0].kind = RelationKind::View;
        s.relations[0].view_definition = Some("SELECT 'x' AS id".into());
        assert!(lower_gsql("SELECT id FROM records@{FORCE_INDEX=_BASE_TABLE}", &s, &p).is_err());
    }
    #[test]
    fn forced_index_checks_implicit_primary_key_suffix() {
        let (mut s, mut p) = fixture();
        let sql = "SELECT id FROM records@{FORCE_INDEX=by_id}";
        lower_gsql(sql, &s, &p).unwrap();
        s.relations[0].primary_key = vec!["secret".into()];
        assert!(lower_gsql(sql, &s, &p).is_err());
        p.columns.insert(ColumnRef { schema: "".into(), table: "records".into(), column: "secret".into() }, Treatment::Show);
        lower_gsql(sql, &s, &p).unwrap();
        s.relations[0].primary_key.clear();
        assert!(lower_gsql(sql, &s, &p).is_err());
    }
    #[test]
    fn literals_and_comments_are_not_google_sql_hints() {
        let (s, p) = fixture();
        for sql in [
            "SELECT '@{UNSAFE=TRUE}'",
            "SELECT 1 -- @{UNSAFE=TRUE}\n",
            "SELECT 1 # @{UNSAFE=TRUE}\n",
            "SELECT 1 /* @{UNSAFE=TRUE} */",
        ] {
            assert!(Hints::gsql(sql).unwrap().0.is_empty());
            lower_gsql(sql, &s, &p).unwrap();
        }
    }
    #[test]
    fn comments_between_google_sql_hint_delimiters_refuse() {
        let (s, p) = fixture();
        for sql in [
            "SELECT id FROM records @/*x*/{FORCE_INDEX=_BASE_TABLE}",
            "SELECT id FROM records @ --x\n{FORCE_INDEX=_BASE_TABLE}",
            "SELECT id FROM records @/*x*/{FORCE_INDEX=by_secret}",
            "SELECT id FROM records @ --x\n{FORCE_INDEX=by_secret}",
        ] {
            assert_eq!(lower_gsql(sql, &s, &p).unwrap_err().code, NyCode::NotAnalysable, "{sql}");
        }
    }
    #[test]
    fn plain_postgres_refuses_spanner_hints_without_loader_metadata() {
        let (s, p) = fixture();
        assert!(!s.spanner_pg);
        for sql in [
            "/*@ OPTIMIZER_VERSION=latest_version */ SELECT id FROM records",
            "SELECT id FROM records /*@ FORCE_INDEX=by_id */",
            "SELECT id FROM records /*@ FORCE_INDEX=by_secret */",
            "SELECT id FROM records /*@ FORCE_INDEX=_BASE_TABLE */",
            "SELECT 1 /* plain /*@ SCAN_METHOD=ROW */ */",
        ] {
            assert_eq!(PgLowering.lower(sql, &s, &p, &[]).unwrap_err().code, NyCode::NotAnalysable, "{sql}");
        }
    }
    #[test]
    fn postgres_optimizer_comments_refuse_on_every_route_and_position() {
        let (mut s, p) = fixture();
        for spanner_pg in [false, true] {
            s.spanner_pg = spanner_pg;
            for sql in [
                "/*+ IndexScan(records by_secret) */ SELECT id FROM records LIMIT 1",
                "SELECT /*+ IndexScan(records by_secret) */ id FROM records LIMIT 1",
                "SELECT id FROM records /*+ IndexScan(records by_secret) */ LIMIT 1",
                "SELECT id FROM records LIMIT 1 /*+ IndexScan(records by_secret) */",
                "SELECT 1; /*+ IndexScan(records by_secret) */ SELECT id FROM records",
                "SELECT 1 /* plain /*+ IndexScan(records by_secret) */ */",
            ] {
                assert_eq!(PgLowering.lower(sql, &s, &p, &[]).unwrap_err().code, NyCode::NotAnalysable, "{spanner_pg}: {sql}");
            }
            for sql in [
                "SELECT '/*+ IndexScan(records by_secret) */'",
                "SELECT $$/*+ IndexScan(records by_secret) */$$",
                "SELECT '/*@ FORCE_INDEX=by_secret */'",
                "SELECT 1 /* plain comment */",
                "SELECT 1 /* + ordinary comment */",
                "SELECT 1 -- /*+ IndexScan(records by_secret) */\n",
            ] {
                let stmts = PgLowering.lower(sql, &s, &p, &[]).unwrap_or_else(|e| panic!("{spanner_pg}: {sql}: {e:?}"));
                check(&stmts[0], &p, &s).unwrap();
                assert!(stmts[0].canonical_sql.is_none());
            }
            assert!(Hints::pg("SELECT E'/*+ IndexScan(records by_secret) */'", spanner_pg).unwrap().is_empty());
        }
    }
    #[test]
    fn pg_comment_hints_use_the_same_guard_and_preserve_literals() {
        let (mut s, p) = fixture();
        s.spanner_pg = true;
        for sql in [
            "/*@ OPTIMIZER_VERSION=latest_version */ SELECT id FROM records",
            "SELECT id FROM records /*@ FORCE_INDEX=by_id */ r",
            "SELECT l.id FROM records l JOIN /*@ JOIN_METHOD=HASH_JOIN */ records r ON l.id=r.id",
            "SELECT $$/*@ UNSAFE=TRUE */$$",
            "SELECT '/*@ UNSAFE=TRUE */'",
        ] {
            let statements = PgLowering
                .lower(sql, &s, &p, &[])
                .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
            assert!(statements[0].canonical_sql.is_none());
            assert!(check(&statements[0], &p, &s).unwrap().inputs.is_empty());
            assert_eq!(crate::ir::rewrite::splice(sql, &[]).unwrap(), sql);
        }
        for sql in [
            "/*@ UNSAFE=TRUE */ SELECT id FROM records",
            "SELECT id FROM records /*@ FORCE_INDEX=by_secret */",
            "SELECT id FROM records r /*@ FORCE_INDEX=by_id */",
            "SELECT l.id FROM records l JOIN /*@ JOIN_METHOD=MERGE_JOIN */ records r ON l.id=r.id",
            "SELECT 1 /* plain /* nested */ */",
            "SELECT 1 /* plain /*@ UNSAFE=TRUE */ */",
            "SELECT id FROM records /*@ FORCE_INDEX='by_id' */",
            "WITH c AS (SELECT id FROM records) SELECT id FROM c /*@ FORCE_INDEX=_BASE_TABLE */",
            "UPDATE records /*@ FORCE_INDEX=by_id */ SET id='x'",
            "SELECT 1; /*@ SCAN_METHOD=ROW */ SELECT 2",
        ] {
            assert_eq!(
                PgLowering.lower(sql, &s, &p, &[]).unwrap_err().code,
                NyCode::NotAnalysable,
                "{sql}"
            );
        }
        assert!(Hints::pg("SELECT E'/*@ UNSAFE=TRUE */'", true).unwrap().is_empty());
        s.spanner_pg = false;
        PgLowering
            .lower(
                "/* plain */ SELECT 1 /* plain /* nested */ */",
                &s,
                &p,
                &[],
            )
            .unwrap();
    }
    #[test]
    fn lock_hints_require_write_and_splices_cannot_cover_hints() {
        let sql = "@{LOCK_SCANNED_RANGES=EXCLUSIVE} SELECT 1";
        let (h, _) = Hints::gsql(sql).unwrap();
        assert!(h.requires_write());
        assert!(
            Hints::pg("/*@ LOCK_SCANNED_RANGES=SHARED */ SELECT 1", true)
                .unwrap()
                .requires_write()
        );
        assert!(
            h.check_spans(&[InputRewrite::ReplaceSpan {
                span: Span {
                    start: 0,
                    end: sql.len()
                },
                text: "SELECT 1".into()
            }])
            .is_err()
        );
        assert!(
            h.check_spans(&[InputRewrite::ReplaceSpan {
                span: Span {
                    start: sql.len() - 1,
                    end: sql.len()
                },
                text: "2".into()
            }])
            .is_ok()
        );
    }
}
