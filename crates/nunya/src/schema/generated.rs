//! Column references of generated-column expressions captured as text.
//!
//! Spanner reports a generated column's expression only as text, so the loaders
//! extract the columns it reads with a small tokenizer instead of a parser. The
//! extraction only ever over-approximates: string literals, comments, numbers and
//! function names are skipped, every remaining identifier that names a column of
//! the same table counts as a read, and any input the tokenizer cannot follow
//! falls back to every other column of the table.
use super::ColumnRef;

/// Lexical rules of the expression text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dialect {
    /// GoogleSQL: `'…'`, `"…"` and triple-quoted strings with optional raw/bytes
    /// prefixes, and backquoted identifiers.
    GoogleSql,
    /// PostgreSQL: `'…'` strings (with `E'…'` escapes) and `"…"` identifiers.
    Postgres,
}

/// One significant token: an identifier and whether a `(` follows it.
struct Ident {
    text: String,
    call: bool,
}

/// Split an expression into identifiers, or `None` when the text is malformed.
fn identifiers(expr: &str, dialect: Dialect) -> Option<Vec<Ident>> {
    let chars: Vec<char> = expr.chars().collect();
    let mut out: Vec<Ident> = Vec::new();
    let mut i = 0;
    // Index of the identifier awaiting a decision on a following `(`.
    let mut pending: Option<usize> = None;
    while i < chars.len() {
        let c = chars[i];
        if c.is_whitespace() {
            i += 1;
            continue;
        }
        // Anything but whitespace settles whether the last identifier was a call.
        if let Some(index) = pending.take()
            && c == '('
        {
            out[index].call = true;
        }
        if (c == '-' && chars.get(i + 1) == Some(&'-')) || (c == '#' && dialect == Dialect::GoogleSql) {
            while i < chars.len() && chars[i] != '\n' {
                i += 1;
            }
            continue;
        }
        if c == '/' && chars.get(i + 1) == Some(&'*') {
            let end = (i + 2..chars.len().saturating_sub(1))
                .find(|&j| chars[j] == '*' && chars[j + 1] == '/')?;
            i = end + 2;
            continue;
        }
        if c.is_ascii_digit() || (c == '.' && chars.get(i + 1).is_some_and(char::is_ascii_digit)) {
            let hex = c == '0' && matches!(chars.get(i + 1), Some('x' | 'X'));
            i += 1;
            while i < chars.len() {
                let d = chars[i];
                let exponent_sign =
                    !hex && (d == '+' || d == '-') && matches!(chars[i - 1], 'e' | 'E');
                if d.is_ascii_alphanumeric() || d == '.' || d == '_' || exponent_sign {
                    i += 1;
                } else {
                    break;
                }
            }
            continue;
        }
        if c.is_alphabetic() || c == '_' {
            let start = i;
            while i < chars.len() && (chars[i].is_alphanumeric() || chars[i] == '_' || chars[i] == '$') {
                i += 1;
            }
            let word: String = chars[start..i].iter().collect();
            if let Some(&quote) = chars.get(i)
                && let Some(backslash) = string_prefix(&word, quote, dialect)
            {
                i = skip_string(&chars, i, dialect, backslash)?;
                continue;
            }
            pending = Some(out.len());
            out.push(Ident { text: word, call: false });
            continue;
        }
        match (c, dialect) {
            ('\'', _) | ('"', Dialect::GoogleSql) => {
                // GoogleSQL strings take backslash escapes; standard PostgreSQL strings do not.
                i = skip_string(&chars, i, dialect, dialect == Dialect::GoogleSql)?;
            }
            ('`', Dialect::GoogleSql) | ('"', Dialect::Postgres) => {
                let (text, end) = quoted_identifier(&chars, i)?;
                i = end;
                pending = Some(out.len());
                out.push(Ident { text, call: false });
            }
            ('`', Dialect::Postgres) => return None,
            _ => i += 1,
        }
    }
    Some(out)
}

/// Whether `word` prefixes a string literal opened by `quote`, and if so whether
/// a backslash in that literal protects the next character.
fn string_prefix(word: &str, quote: char, dialect: Dialect) -> Option<bool> {
    let lower = word.to_ascii_lowercase();
    match dialect {
        // Raw GoogleSQL strings keep their backslashes, but a backslash still
        // stops the following quote from closing the literal.
        Dialect::GoogleSql if matches!(quote, '\'' | '"') => {
            matches!(lower.as_str(), "r" | "b" | "rb" | "br").then_some(true)
        }
        // E'…' takes backslash escapes; B'…', X'…' and N'…' do not.
        Dialect::Postgres if quote == '\'' => match lower.as_str() {
            "e" => Some(true),
            "b" | "x" | "n" => Some(false),
            _ => None,
        },
        _ => None,
    }
}

/// Return the index just past the string literal that opens at `start`.
fn skip_string(chars: &[char], start: usize, dialect: Dialect, backslash: bool) -> Option<usize> {
    let quote = chars[start];
    let triple = dialect == Dialect::GoogleSql
        && chars.get(start + 1) == Some(&quote)
        && chars.get(start + 2) == Some(&quote);
    let mut i = start + if triple { 3 } else { 1 };
    while i < chars.len() {
        let c = chars[i];
        if backslash && c == '\\' {
            i += 2;
            continue;
        }
        if c == quote {
            if triple {
                if chars.get(i + 1) == Some(&quote) && chars.get(i + 2) == Some(&quote) {
                    return Some(i + 3);
                }
            } else if dialect == Dialect::Postgres && chars.get(i + 1) == Some(&quote) {
                i += 2;
                continue;
            } else {
                return Some(i + 1);
            }
        } else if !triple && dialect == Dialect::GoogleSql && c == '\n' {
            return None;
        }
        i += 1;
    }
    None
}

/// Parse a quoted identifier opening at `start`, doubling the quote as its escape.
fn quoted_identifier(chars: &[char], start: usize) -> Option<(String, usize)> {
    let quote = chars[start];
    let mut text = String::new();
    let mut i = start + 1;
    while i < chars.len() {
        let c = chars[i];
        if c == quote {
            if chars.get(i + 1) == Some(&quote) {
                text.push(quote);
                i += 2;
                continue;
            }
            return Some((text, i + 1));
        }
        if quote == '`' && c == '\\' {
            text.push(*chars.get(i + 1)?);
            i += 2;
            continue;
        }
        text.push(c);
        i += 1;
    }
    None
}

/// Columns of `table_columns` read by `expr`, never including `column` itself.
///
/// Names match case-insensitively. When the expression cannot be tokenized or
/// names no other column, every other column of the table is returned.
pub fn expression_reads<'a>(
    expr: &str,
    dialect: Dialect,
    column: &str,
    table_columns: &[&'a str],
) -> Vec<&'a str> {
    let others = || {
        table_columns
            .iter()
            .copied()
            .filter(|name| *name != column)
            .collect::<Vec<_>>()
    };
    let Some(tokens) = identifiers(expr, dialect) else {
        return others();
    };
    let found: Vec<_> = table_columns
        .iter()
        .copied()
        .filter(|name| {
            *name != column
                && tokens
                    .iter()
                    .any(|token| !token.call && token.text.to_lowercase() == name.to_lowercase())
        })
        .collect();
    if found.is_empty() { others() } else { found }
}

/// Qualified reads of a generated column of `schema.table`.
pub fn generated_reads(
    schema: &str,
    table: &str,
    column: &str,
    expr: &str,
    dialect: Dialect,
    table_columns: &[&str],
) -> Vec<ColumnRef> {
    expression_reads(expr, dialect, column, table_columns)
        .into_iter()
        .map(|name| ColumnRef {
            schema: schema.into(),
            table: table.into(),
            column: name.into(),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    const COLUMNS: &[&str] = &[
        "id", "code", "code_lower", "payload", "kind", "first_name", "last_name", "full_name",
        "Quoted Name", "lower",
    ];
    fn gsql(expr: &str, column: &str) -> Vec<&'static str> {
        expression_reads(expr, Dialect::GoogleSql, column, COLUMNS)
    }
    fn pg(expr: &str, column: &str) -> Vec<&'static str> {
        expression_reads(expr, Dialect::Postgres, column, COLUMNS)
    }
    fn all_but(column: &str) -> Vec<&'static str> {
        COLUMNS.iter().copied().filter(|c| *c != column).collect()
    }

    #[test]
    fn function_arguments_are_reads() {
        assert_eq!(gsql("LOWER(code)", "code_lower"), ["code"]);
        assert_eq!(pg("lower((code)::text)", "code_lower"), ["code"]);
        assert_eq!(gsql("UPPER ( Code )", "code_lower"), ["code"]);
    }

    #[test]
    fn json_paths_are_literals() {
        assert_eq!(gsql("JSON_VALUE(payload, '$.kind')", "kind"), ["payload"]);
        assert_eq!(gsql("JSON_VALUE(payload, '$.a.b')", "kind"), ["payload"]);
        assert_eq!(pg("(payload ->> 'kind'::text)", "kind"), ["payload"]);
        assert_eq!(gsql("JSON_VALUE(payload, \"$.code\")", "kind"), ["payload"]);
    }

    #[test]
    fn concat_reads_each_column_and_skips_literals() {
        assert_eq!(
            gsql("CONCAT(first_name, ' ', last_name)", "full_name"),
            ["first_name", "last_name"]
        );
        assert_eq!(
            pg("((first_name || ' '::text) || last_name)", "full_name"),
            ["first_name", "last_name"]
        );
    }

    #[test]
    fn quoted_identifiers_match() {
        assert_eq!(gsql("LOWER(`Quoted Name`)", "code_lower"), ["Quoted Name"]);
        assert_eq!(gsql("`code`", "code_lower"), ["code"]);
        assert_eq!(pg("lower(\"Quoted Name\")", "code_lower"), ["Quoted Name"]);
        assert_eq!(pg("\"CODE\"", "code_lower"), ["code"]);
    }

    #[test]
    fn strings_naming_columns_are_not_reads() {
        assert_eq!(gsql("CONCAT(code, 'payload kind')", "code_lower"), ["code"]);
        assert_eq!(gsql("CONCAT(code, \"payload\", '''kind''')", "code_lower"), ["code"]);
        assert_eq!(gsql("CONCAT(code, r'pay\\'load', b\"kind\")", "code_lower"), ["code"]);
        assert_eq!(gsql("CONCAT(code, 'it\\'s payload')", "code_lower"), ["code"]);
        assert_eq!(pg("(code || 'it''s payload')", "code_lower"), ["code"]);
        assert_eq!(pg("(code || E'it\\'s payload')", "code_lower"), ["code"]);
        assert_eq!(gsql("code /* payload */ -- kind\n", "code_lower"), ["code"]);
    }

    #[test]
    fn function_names_equal_to_columns_are_not_reads() {
        assert_eq!(gsql("lower(code)", "code_lower"), ["code"]);
        assert_eq!(gsql("lower + LENGTH(code)", "code_lower"), ["code", "lower"]);
    }

    #[test]
    fn numbers_are_skipped() {
        assert_eq!(gsql("code + 1.5e+10 + 0x1F + .5", "code_lower"), ["code"]);
    }

    #[test]
    fn never_reads_itself() {
        assert_eq!(gsql("code_lower || code", "code_lower"), ["code"]);
    }

    #[test]
    fn unparseable_or_columnless_input_falls_back_to_every_other_column() {
        for expr in ["LOWER('code", "`code", "code /* open", "1 + 2", "CURRENT_TIMESTAMP()", "'a\nb'"] {
            assert_eq!(gsql(expr, "code_lower"), all_but("code_lower"), "{expr}");
        }
        for expr in ["lower(\"code", "'open", "`code`"] {
            assert_eq!(pg(expr, "code_lower"), all_but("code_lower"), "{expr}");
        }
    }

    #[test]
    fn qualified_reads_name_the_table() {
        assert_eq!(
            generated_reads("", "coupons", "code_lower", "LOWER(code)", Dialect::GoogleSql, &["code", "code_lower"]),
            [ColumnRef { schema: "".into(), table: "coupons".into(), column: "code".into() }]
        );
    }
}
