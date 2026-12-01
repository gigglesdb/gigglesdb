//! Foreign-key column pairing read from Spanner database DDL.
//!
//! The information-schema views do not say which referenced column each
//! referencing column of a composite foreign key is compared with. The
//! database DDL (`GetDatabaseDdl`) does: `FOREIGN KEY (a, b) REFERENCES p (x,
//! y)` pairs `a` with `x` and `b` with `y`. This module tokenizes the DDL
//! statements (strings, comments and quoted identifiers included) and returns
//! the foreign-key clauses it fully understands; anything else in a clause
//! makes the clause unknown, never an error.

/// The SQL dialect the DDL statements are written in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DdlDialect {
    /// GoogleSQL: backquoted identifiers, case-insensitive names, `""` schema.
    GoogleSql,
    /// PostgreSQL dialect: double-quoted identifiers, unquoted names folded to
    /// lower case and compared exactly, `public` schema.
    Postgres,
}

impl DdlDialect {
    /// Whether two names denote the same object, as Spanner compares them.
    pub(crate) fn same(self, a: &str, b: &str) -> bool {
        match self {
            DdlDialect::GoogleSql => a.eq_ignore_ascii_case(b),
            DdlDialect::Postgres => a == b,
        }
    }
    fn default_schema(self) -> &'static str {
        match self {
            DdlDialect::GoogleSql => "",
            DdlDialect::Postgres => "public",
        }
    }
}

/// One foreign-key clause read from the DDL. Names are as Spanner stores
/// them (PostgreSQL unquoted names folded to lower case).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DdlForeignKey {
    /// Referencing table's schema (the dialect's default when unqualified).
    pub schema: String,
    /// Referencing table.
    pub table: String,
    /// Constraint name, when the clause names one.
    pub name: Option<String>,
    /// Referencing columns, in clause order.
    pub columns: Vec<String>,
    /// Referenced table's schema.
    pub parent_schema: String,
    /// Referenced table.
    pub parent_table: String,
    /// Referenced columns, in clause order (paired by position).
    pub parent_columns: Vec<String>,
}

#[derive(Debug, Clone, PartialEq)]
enum Token {
    /// An unquoted word (keyword or identifier), as written.
    Word(String),
    /// A quoted identifier, unescaped.
    Quoted(String),
    /// `(`, `)`, `,`, `.` or `;`.
    Punct(char),
    /// A string, number, operator or anything this tokenizer does not read.
    Other,
}

/// Tokenize one statement text; `None` when a string, quoted identifier or
/// comment is not terminated.
fn tokenize(text: &str, dialect: DdlDialect) -> Option<Vec<Token>> {
    let chars: Vec<char> = text.chars().collect();
    let mut out = vec![];
    let mut i = 0;
    // End offset of the last unquoted word, to spot PostgreSQL E'...' strings.
    let mut word_end: Option<(usize, bool)> = None;
    while i < chars.len() {
        let c = chars[i];
        let next = chars.get(i + 1).copied();
        if c.is_whitespace() {
            i += 1;
        } else if (c == '-' && next == Some('-')) || (c == '#' && dialect == DdlDialect::GoogleSql) {
            while i < chars.len() && chars[i] != '\n' {
                i += 1;
            }
        } else if c == '/' && next == Some('*') {
            // PostgreSQL block comments nest; GoogleSQL ones do not.
            let mut depth = 0usize;
            loop {
                if i + 1 >= chars.len() {
                    return None;
                }
                if chars[i] == '/' && chars[i + 1] == '*' && (depth == 0 || dialect == DdlDialect::Postgres) {
                    depth += 1;
                    i += 2;
                } else if chars[i] == '*' && chars[i + 1] == '/' {
                    depth -= 1;
                    i += 2;
                    if depth == 0 {
                        break;
                    }
                } else {
                    i += 1;
                }
            }
        } else if c.is_alphabetic() || c == '_' {
            let start = i;
            while i < chars.len()
                && (chars[i].is_alphanumeric() || chars[i] == '_' || (chars[i] == '$' && dialect == DdlDialect::Postgres))
            {
                i += 1;
            }
            let word: String = chars[start..i].iter().collect();
            word_end = Some((i, word.eq_ignore_ascii_case("e")));
            out.push(Token::Word(word));
            continue;
        } else if c.is_ascii_digit() {
            while i < chars.len() && (chars[i].is_alphanumeric() || chars[i] == '_' || chars[i] == '.') {
                i += 1;
            }
            out.push(Token::Other);
        } else if matches!(c, '(' | ')' | ',' | '.' | ';') {
            out.push(Token::Punct(c));
            i += 1;
        } else {
            match (dialect, c) {
                (DdlDialect::GoogleSql, '\'' | '"') => {
                    i = google_string(&chars, i)?;
                    out.push(Token::Other);
                }
                (DdlDialect::GoogleSql, '`') => {
                    let (token, end) = backquoted(&chars, i)?;
                    out.push(token);
                    i = end;
                }
                (DdlDialect::Postgres, '\'') => {
                    let escapes = word_end == Some((i, true));
                    i = postgres_string(&chars, i, escapes)?;
                    out.push(Token::Other);
                }
                (DdlDialect::Postgres, '"') => {
                    let (token, end) = double_quoted(&chars, i)?;
                    out.push(token);
                    i = end;
                }
                (DdlDialect::Postgres, '$') => {
                    i = dollar_quoted(&chars, i)?;
                    out.push(Token::Other);
                }
                _ => {
                    out.push(Token::Other);
                    i += 1;
                }
            }
        }
        word_end = None;
    }
    Some(out)
}

/// End of a GoogleSQL string starting at `start` (single, double or
/// triple-quoted; backslash escapes the next character).
fn google_string(chars: &[char], start: usize) -> Option<usize> {
    let quote = chars[start];
    let triple = chars.get(start + 1) == Some(&quote) && chars.get(start + 2) == Some(&quote);
    let mut i = start + if triple { 3 } else { 1 };
    while i < chars.len() {
        match chars[i] {
            '\\' => i += 2,
            c if c == quote => {
                if !triple {
                    return Some(i + 1);
                }
                if chars.get(i + 1) == Some(&quote) && chars.get(i + 2) == Some(&quote) {
                    return Some(i + 3);
                }
                i += 1;
            }
            '\n' if !triple => return None,
            _ => i += 1,
        }
    }
    None
}

/// A GoogleSQL backquoted identifier; only `\\` and `` \` `` escapes are read,
/// any other escape makes the identifier unreadable.
fn backquoted(chars: &[char], start: usize) -> Option<(Token, usize)> {
    let mut name = String::new();
    let mut readable = true;
    let mut i = start + 1;
    while i < chars.len() {
        match chars[i] {
            '\\' => {
                match chars.get(i + 1) {
                    Some(c @ ('`' | '\\')) => name.push(*c),
                    Some(_) => readable = false,
                    None => return None,
                }
                i += 2;
            }
            '`' => {
                let token = if readable && !name.is_empty() { Token::Quoted(name) } else { Token::Other };
                return Some((token, i + 1));
            }
            '\n' => return None,
            c => {
                name.push(c);
                i += 1;
            }
        }
    }
    None
}

/// End of a PostgreSQL string (`''` doubles a quote; an `E` prefix also reads
/// backslash escapes).
fn postgres_string(chars: &[char], start: usize, escapes: bool) -> Option<usize> {
    let mut i = start + 1;
    while i < chars.len() {
        match chars[i] {
            '\\' if escapes => i += 2,
            '\'' if chars.get(i + 1) == Some(&'\'') => i += 2,
            '\'' => return Some(i + 1),
            _ => i += 1,
        }
    }
    None
}

/// A PostgreSQL double-quoted identifier (`""` doubles a quote).
fn double_quoted(chars: &[char], start: usize) -> Option<(Token, usize)> {
    let mut name = String::new();
    let mut i = start + 1;
    while i < chars.len() {
        if chars[i] == '"' {
            if chars.get(i + 1) == Some(&'"') {
                name.push('"');
                i += 2;
                continue;
            }
            let token = if name.is_empty() { Token::Other } else { Token::Quoted(name) };
            return Some((token, i + 1));
        }
        name.push(chars[i]);
        i += 1;
    }
    None
}

/// End of a PostgreSQL dollar-quoted string, or just past a lone `$`.
fn dollar_quoted(chars: &[char], start: usize) -> Option<usize> {
    let mut i = start + 1;
    while i < chars.len() && (chars[i].is_alphanumeric() || chars[i] == '_') {
        i += 1;
    }
    let tag_is_valid = chars.get(i) == Some(&'$') && !chars.get(start + 1).is_some_and(char::is_ascii_digit);
    if !tag_is_valid {
        return Some(start + 1);
    }
    let tag = &chars[start..=i];
    let mut j = i + 1;
    while j + tag.len() <= chars.len() {
        if &chars[j..j + tag.len()] == tag {
            return Some(j + tag.len());
        }
        j += 1;
    }
    None
}

fn keyword(token: Option<&Token>, word: &str) -> bool {
    matches!(token, Some(Token::Word(w)) if w.eq_ignore_ascii_case(word))
}

struct Parser<'a> {
    tokens: &'a [Token],
    at: usize,
    dialect: DdlDialect,
}

impl<'a> Parser<'a> {
    fn peek(&self) -> Option<&'a Token> {
        self.tokens.get(self.at)
    }
    fn eat(&mut self, word: &str) -> bool {
        let found = keyword(self.peek(), word);
        if found {
            self.at += 1;
        }
        found
    }
    fn punct(&mut self, c: char) -> bool {
        let found = self.peek() == Some(&Token::Punct(c));
        if found {
            self.at += 1;
        }
        found
    }
    fn identifier(&mut self) -> Option<String> {
        let name = match self.peek()? {
            Token::Word(w) => match self.dialect {
                DdlDialect::GoogleSql => w.clone(),
                DdlDialect::Postgres => w.to_ascii_lowercase(),
            },
            Token::Quoted(q) => q.clone(),
            _ => return None,
        };
        self.at += 1;
        Some(name)
    }
    /// `name` or `schema.name`.
    fn qualified(&mut self) -> Option<(String, String)> {
        let first = self.identifier()?;
        if self.punct('.') {
            let second = self.identifier()?;
            if self.peek() == Some(&Token::Punct('.')) {
                return None;
            }
            Some((first, second))
        } else {
            Some((self.dialect.default_schema().to_owned(), first))
        }
    }
    /// `( a, b, ... )`, non-empty.
    fn columns(&mut self) -> Option<Vec<String>> {
        if !self.punct('(') {
            return None;
        }
        let mut out = vec![self.identifier()?];
        while self.punct(',') {
            out.push(self.identifier()?);
        }
        self.punct(')').then_some(out)
    }
    /// `REFERENCES parent (x, ...)` followed only by unquoted words (ON DELETE
    /// actions, [NOT] ENFORCED and the like).
    fn references(&mut self) -> Option<((String, String), Vec<String>)> {
        if !self.eat("REFERENCES") {
            return None;
        }
        let parent = self.qualified()?;
        let columns = self.columns()?;
        self.tokens[self.at..]
            .iter()
            .all(|t| matches!(t, Token::Word(_)))
            .then_some((parent, columns))
    }
}

/// Split a token list at top-level commas (outside parentheses).
fn split_top_level(tokens: &[Token]) -> Vec<&[Token]> {
    let mut parts = vec![];
    let mut depth = 0i32;
    let mut start = 0;
    for (i, token) in tokens.iter().enumerate() {
        match token {
            Token::Punct('(') => depth += 1,
            Token::Punct(')') => depth -= 1,
            Token::Punct(',') if depth == 0 => {
                parts.push(&tokens[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    parts.push(&tokens[start..]);
    parts
}

/// `[CONSTRAINT name] FOREIGN KEY (...) REFERENCES p (...) ...` as one table
/// element or `ADD` action, owned by `child`.
fn table_constraint(tokens: &[Token], dialect: DdlDialect, child: &(String, String)) -> Option<DdlForeignKey> {
    let mut p = Parser { tokens, at: 0, dialect };
    let name = if p.eat("CONSTRAINT") { Some(p.identifier()?) } else { None };
    if !(p.eat("FOREIGN") && p.eat("KEY")) {
        return None;
    }
    let columns = p.columns()?;
    let ((parent_schema, parent_table), parent_columns) = p.references()?;
    Some(DdlForeignKey {
        schema: child.0.clone(),
        table: child.1.clone(),
        name,
        columns,
        parent_schema,
        parent_table,
        parent_columns,
    })
}

/// A column definition with a column-level `[CONSTRAINT name] REFERENCES p
/// (x)`; the clause runs to the end of the element.
fn column_reference(tokens: &[Token], dialect: DdlDialect, child: &(String, String)) -> Option<DdlForeignKey> {
    let mut p = Parser { tokens, at: 0, dialect };
    let column = p.identifier()?;
    let mut depth = 0i32;
    let at = (p.at..tokens.len()).find(|&i| {
        match &tokens[i] {
            Token::Punct('(') => depth += 1,
            Token::Punct(')') => depth -= 1,
            _ => {}
        }
        depth == 0 && keyword(tokens.get(i), "REFERENCES")
    })?;
    let name = if at >= 3 && keyword(tokens.get(at - 2), "CONSTRAINT") {
        Parser { tokens: &tokens[at - 1..at], at: 0, dialect }.identifier()
    } else {
        None
    };
    let mut p = Parser { tokens, at, dialect };
    let ((parent_schema, parent_table), parent_columns) = p.references()?;
    Some(DdlForeignKey {
        schema: child.0.clone(),
        table: child.1.clone(),
        name,
        columns: vec![column],
        parent_schema,
        parent_table,
        parent_columns,
    })
}

fn statement(tokens: &[Token], dialect: DdlDialect, out: &mut Vec<DdlForeignKey>) {
    let mut p = Parser { tokens, at: 0, dialect };
    if p.eat("CREATE") {
        if !p.eat("TABLE") {
            return;
        }
        if p.eat("IF") && !(p.eat("NOT") && p.eat("EXISTS")) {
            return;
        }
        let Some(child) = p.qualified() else { return };
        if !p.punct('(') {
            return;
        }
        // The element list runs to the matching close parenthesis.
        let start = p.at;
        let mut depth = 1i32;
        let Some(end) = (start..tokens.len()).find(|&i| {
            match tokens[i] {
                Token::Punct('(') => depth += 1,
                Token::Punct(')') => depth -= 1,
                _ => {}
            }
            depth == 0
        }) else {
            return;
        };
        for element in split_top_level(&tokens[start..end]) {
            let first = element.first();
            let constraint = keyword(first, "CONSTRAINT") || keyword(first, "FOREIGN");
            let key = if constraint {
                table_constraint(element, dialect, &child)
            } else if keyword(first, "PRIMARY") || keyword(first, "CHECK") || keyword(first, "UNIQUE") {
                None
            } else {
                column_reference(element, dialect, &child)
            };
            out.extend(key);
        }
    } else if p.eat("ALTER") {
        if !p.eat("TABLE") {
            return;
        }
        if p.eat("IF") && !p.eat("EXISTS") {
            return;
        }
        p.eat("ONLY");
        let Some(child) = p.qualified() else { return };
        for action in split_top_level(&tokens[p.at..]) {
            if keyword(action.first(), "ADD") {
                out.extend(table_constraint(&action[1..], dialect, &child));
            }
        }
    }
}

/// Every foreign-key clause the DDL statements state in a form this parser
/// fully reads: `CREATE TABLE` table constraints and column-level
/// `REFERENCES`, and `ALTER TABLE ... ADD [CONSTRAINT n] FOREIGN KEY`.
pub(crate) fn foreign_keys(statements: &[String], dialect: DdlDialect) -> Vec<DdlForeignKey> {
    let mut out = vec![];
    for text in statements {
        let Some(tokens) = tokenize(text, dialect) else {
            continue;
        };
        for part in tokens.split(|t| *t == Token::Punct(';')) {
            statement(part, dialect, &mut out);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    fn parse(dialect: DdlDialect, statements: &[&str]) -> Vec<DdlForeignKey> {
        foreign_keys(&statements.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>(), dialect)
    }
    fn fk(
        schema: &str,
        table: &str,
        name: Option<&str>,
        columns: &[&str],
        parent: (&str, &str),
        parent_columns: &[&str],
    ) -> DdlForeignKey {
        let own = |v: &[&str]| v.iter().map(|s| (*s).to_owned()).collect();
        DdlForeignKey {
            schema: schema.into(),
            table: table.into(),
            name: name.map(Into::into),
            columns: own(columns),
            parent_schema: parent.0.into(),
            parent_table: parent.1.into(),
            parent_columns: own(parent_columns),
        }
    }

    #[test]
    fn googlesql_create_and_alter_clauses() {
        let keys = parse(
            DdlDialect::GoogleSql,
            &[
                "CREATE TABLE shops (\n  shop_id STRING(MAX) NOT NULL,\n  owner_id STRING(MAX) NOT NULL,\n) PRIMARY KEY(shop_id, owner_id)",
                "CREATE TABLE coupons (\n  id INT64 NOT NULL,\n  owner_id STRING(MAX),\n  shop_id STRING(MAX),\n  note STRING(MAX) DEFAULT (\"FOREIGN KEY (a) REFERENCES b (c)\"),\n  CONSTRAINT FK_coupons_shop FOREIGN KEY(owner_id, shop_id) REFERENCES shops(owner_id, shop_id) ON DELETE NO ACTION NOT ENFORCED,\n) PRIMARY KEY(id)",
                "ALTER TABLE `Order` ADD CONSTRAINT `fk-order` FOREIGN KEY (`Key`, shop_id) REFERENCES sales.shops (shop_id, owner_id)",
                "ALTER TABLE sales.coupons ADD FOREIGN KEY (a) REFERENCES `sales`.`shops` (`shop_id`) ENFORCED",
            ],
        );
        assert_eq!(
            keys,
            vec![
                fk("", "coupons", Some("FK_coupons_shop"), &["owner_id", "shop_id"], ("", "shops"), &["owner_id", "shop_id"]),
                fk("", "Order", Some("fk-order"), &["Key", "shop_id"], ("sales", "shops"), &["shop_id", "owner_id"]),
                fk("sales", "coupons", None, &["a"], ("sales", "shops"), &["shop_id"]),
            ]
        );
    }

    #[test]
    fn postgres_quoting_folding_and_schemas() {
        let keys = parse(
            DdlDialect::Postgres,
            &[
                "CREATE TABLE public.coupons (\n  id bigint NOT NULL,\n  \"Owner\"\"Id\" character varying,\n  Shop_ID character varying,\n  PRIMARY KEY(id),\n  CONSTRAINT \"Coupons_FK\" FOREIGN KEY (\"Owner\"\"Id\", Shop_ID) REFERENCES shops(owner_id, \"Shop\") ON DELETE CASCADE\n)",
                "ALTER TABLE ONLY sales.coupons ADD CONSTRAINT fk_two FOREIGN KEY (a, b) REFERENCES public.shops (x, y)",
                "CREATE TABLE vouchers (id bigint PRIMARY KEY, shop_id varchar CONSTRAINT vouchers_shop REFERENCES shops (shop_id), plain bigint REFERENCES other)",
            ],
        );
        assert_eq!(
            keys,
            vec![
                fk("public", "coupons", Some("Coupons_FK"), &["Owner\"Id", "shop_id"], ("public", "shops"), &["owner_id", "Shop"]),
                fk("sales", "coupons", Some("fk_two"), &["a", "b"], ("public", "shops"), &["x", "y"]),
                fk("public", "vouchers", Some("vouchers_shop"), &["shop_id"], ("public", "shops"), &["shop_id"]),
            ]
        );
        assert!(DdlDialect::Postgres.same("shop_id", "shop_id"));
        assert!(!DdlDialect::Postgres.same("Shop_ID", "shop_id"));
        assert!(DdlDialect::GoogleSql.same("Shop_ID", "shop_id"));
    }

    #[test]
    fn comments_and_strings_never_yield_clauses() {
        let google = parse(
            DdlDialect::GoogleSql,
            &[
                "-- CONSTRAINT a FOREIGN KEY (x) REFERENCES p (y)\nCREATE TABLE t (\n  # FOREIGN KEY (x) REFERENCES p (y)\n  x STRING(MAX) OPTIONS (description = '''FOREIGN KEY (x)\nREFERENCES p (y)'''),\n  /* CONSTRAINT b FOREIGN KEY (x) REFERENCES p (y) */\n  y STRING(MAX) DEFAULT ('it\\'s, FOREIGN KEY (x) REFERENCES p (y)'),\n  CONSTRAINT real_one FOREIGN KEY (x, y) REFERENCES p (a, b),\n) PRIMARY KEY (x)",
            ],
        );
        assert_eq!(google, vec![fk("", "t", Some("real_one"), &["x", "y"], ("", "p"), &["a", "b"])]);
        let postgres = parse(
            DdlDialect::Postgres,
            &[
                "CREATE TABLE t (x text DEFAULT 'it''s, FOREIGN KEY (x) REFERENCES p (y)', y text DEFAULT E'a\\', FOREIGN KEY (y) REFERENCES p (z)', /* a /* nested */ FOREIGN KEY (x) REFERENCES p (y) */ z text DEFAULT $tag$ FOREIGN KEY (z) REFERENCES p (y) $tag$, CONSTRAINT k FOREIGN KEY (x, y) REFERENCES p (a, b))",
            ],
        );
        assert_eq!(postgres, vec![fk("public", "t", Some("k"), &["x", "y"], ("public", "p"), &["a", "b"])]);
    }

    #[test]
    fn malformed_clauses_are_ignored() {
        for statement in [
            // Unterminated string or comment: the statement is skipped.
            "CREATE TABLE t (x STRING(MAX) DEFAULT ('open, CONSTRAINT k FOREIGN KEY (x, y) REFERENCES p (a, b)) PRIMARY KEY (x)",
            "CREATE TABLE t (CONSTRAINT k FOREIGN KEY (x, y) REFERENCES p (a, b)) /* PRIMARY KEY (x)",
            // Expressions, empty or unterminated lists, extra qualifiers,
            // unreadable trailing text and unknown escapes.
            "CREATE TABLE t (CONSTRAINT k FOREIGN KEY (LOWER(x), y) REFERENCES p (a, b)) PRIMARY KEY (x)",
            "CREATE TABLE t (CONSTRAINT k FOREIGN KEY () REFERENCES p (a)) PRIMARY KEY (x)",
            "CREATE TABLE t (CONSTRAINT k FOREIGN KEY (x, y) REFERENCES p (a, b) PRIMARY KEY (x)",
            "CREATE TABLE t (CONSTRAINT k FOREIGN KEY (x, y) REFERENCES a.b.p (a, b)) PRIMARY KEY (x)",
            "CREATE TABLE t (CONSTRAINT k FOREIGN KEY (x, y) REFERENCES p (a, b) = 1) PRIMARY KEY (x)",
            "CREATE TABLE t (CONSTRAINT k FOREIGN KEY (x, y) REFERENCES p) PRIMARY KEY (x)",
            "CREATE TABLE t (CONSTRAINT `k\\n` FOREIGN KEY (x, `y\\t`) REFERENCES p (a, b)) PRIMARY KEY (x)",
            "CREATE TABLE t (CONSTRAINT k FOREIGN KEY (x, \"y\") REFERENCES p (a, b)) PRIMARY KEY (x)",
            "ALTER TABLE t ADD CONSTRAINT FOREIGN KEY (x, y) REFERENCES p (a, b)",
            "ALTER TABLE t DROP CONSTRAINT k",
            "CREATE INDEX i ON t (x)",
            "",
        ] {
            assert_eq!(parse(DdlDialect::GoogleSql, &[statement]), vec![], "{statement}");
        }
        // One bad statement does not hide the next.
        assert_eq!(
            parse(DdlDialect::GoogleSql, &["CREATE TABLE t (x STRING(MAX) DEFAULT ('open)", "ALTER TABLE t ADD FOREIGN KEY (x) REFERENCES p (a)"]).len(),
            1
        );
    }
}
