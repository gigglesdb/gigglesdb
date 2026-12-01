//! JSON-line read logging with bounded file rotation.
pub mod limit;
use crate::{
    error::{NyCode, Refusal},
    policy::{MAX_READLOG_FILES, ReadLogSink},
    token::{PrincipalId, SessionId, ScopeId},
    state::model::CredentialId,
};
pub use limit::{Clock, Limiter, SystemClock};
use sha2::{Digest, Sha256};
use std::{
    fs::{File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, atomic::{AtomicU64, Ordering}},
};
/// Result of the logged statement.
#[derive(Clone)]
pub enum Outcome {
    /// Statement was permitted.
    Allowed,
    /// Statement was refused with a fixed code.
    Refused(NyCode),
}
/// Data supplied by the session after redacting caller literals and comments.
#[derive(Clone)]
pub struct ReadLogRecord {
    /// Unix timestamp in milliseconds.
    pub ts_unix_ms: u64,
    /// Owning principal identifier.
    pub principal: PrincipalId,
    /// Access session identifier.
    pub session: SessionId,
    /// Stored token scope identifier.
    pub scope: ScopeId,
    /// Registered connection identifier.
    pub connection: Option<u64>,
    /// Matched credential identifier.
    pub credential_id: Option<CredentialId>,
    /// Serving route identifier.
    pub route: String,
    /// Applied policy file digest.
    pub policy_revision: Option<String>,
    /// Startup config file digest.
    pub config_revision: Option<String>,
    /// Hex SHA-256 of normalized statement text.
    pub statement_fingerprint: String,
    /// Statement with caller literals, comments and tokenize plaintext removed.
    pub statement: String,
    /// Statement outcome.
    pub outcome: Outcome,
    /// Number of rows released.
    pub rows: u64,
    /// Tokens released by this statement.
    pub tokens_released: Vec<String>,
}
/// Fixed lifecycle event kinds.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LifecycleKind {
    /// Imported policy.
    PolicyImported,
    /// Applied policy.
    PolicyApplied,
    /// Restored policy.
    PolicyRolledBack,
    /// A session was issued.
    Issued,
    /// A session was renewed.
    Renewed,
    /// A session was revoked.
    Revoked,
    /// A principal was disabled.
    PrincipalDisabled,
    /// A resume was refused.
    ResumeRefused,
    /// A durable session ended.
    SessionEnded,
    /// A registered connection ended.
    ConnectionEnded,
    /// A forwarded write has an unknown outcome.
    WriteOutcomeUnknown,
    /// A route's shared domains changed and its sessions were ended.
    MembershipReset {
        /// Retired generated domain names, without column data.
        retired_domains: Vec<String>,
        /// Active sessions ended by the reset.
        sessions: usize,
    },
}
/// Non-secret actor responsible for a lifecycle event.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LifecycleActor {
    /// The session owner.
    Owner,
    /// An administrator's principal hex identifier.
    Admin(String),
    /// The configuration administrator.
    ConfigAdmin,
    /// The local management socket.
    Socket,
    /// Automatic state maintenance or connection termination.
    System,
}
/// Data-free lifecycle audit record containing identifiers and fixed codes only.
#[derive(Clone, Debug)]
pub struct LifecycleRecord {
    /// Optional policy mutation evidence; omitted from legacy encodings.
    pub policy: Option<crate::mgmt::audit::PolicyAudit>,
    /// Lifecycle event kind.
    pub kind: LifecycleKind,
    /// Unix timestamp in milliseconds.
    pub at_ms: u64,
    /// Principal hex identifier.
    pub principal: String,
    /// Optional session hex identifier.
    pub session: Option<String>,
    /// Optional route identifier.
    pub route: Option<String>,
    /// Optional registered connection identifier.
    pub connection: Option<u64>,
    /// Event actor.
    pub actor: LifecycleActor,
    /// Fixed, data-free reason code.
    pub reason: &'static str,
}
pub(crate) fn lifecycle_line(rec: &LifecycleRecord) -> Result<Vec<u8>, Refusal> {
    let event = match &rec.kind {
        LifecycleKind::MembershipReset { .. } => serde_json::json!("membership_reset"),
        kind => serde_json::to_value(kind).map_err(|_| failure())?,
    };
    let mut record = serde_json::json!({
        "kind": "lifecycle", "event": event, "ts": rec.at_ms,
        "principal": rec.principal, "session": rec.session, "route": rec.route,
        "connection": rec.connection, "actor": rec.actor, "reason": rec.reason,
    });
    if let LifecycleKind::MembershipReset { retired_domains, sessions } = &rec.kind {
        record["retired_domains"] = serde_json::json!(retired_domains);
        record["sessions"] = serde_json::json!(sessions);
    }
    if let Some(policy) = &rec.policy {
        record["policy"] = serde_json::to_value(policy).map_err(|_| failure())?;
    }
    let mut bytes = serde_json::to_vec(&record).map_err(|_| failure())?;
    bytes.push(b'\n');
    Ok(bytes)
}
fn failure() -> Refusal {
    Refusal::new(NyCode::ReadLogUnavailable, "read log unavailable")
}
const TOKENS_PER_RECORD: usize = 10_000;
/// Most statement-text bytes stored in one record.
pub(crate) const MAX_STATEMENT_BYTES: usize = 4096;

/// Longest prefix of `text` that fits in `max` bytes and ends on a UTF-8 boundary.
pub(crate) fn truncate_utf8(text: &str, max: usize) -> &str {
    if text.len() <= max {
        return text;
    }
    let mut end = max;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}
/// Hex of the first 16 bytes of the SHA-256 of `text`.
fn short_sha256(text: &str) -> String {
    Sha256::digest(text.as_bytes())[..16].iter().map(|b| format!("{b:02x}")).collect()
}

pub(crate) fn line(rec: &ReadLogRecord) -> Result<Vec<u8>, Refusal> {
    let outcome = match rec.outcome {
        Outcome::Allowed => "allowed",
        Outcome::Refused(c) => c.sqlstate(),
    };
    let session = rec.session.to_hex();
    let total = rec.tokens_released.len();
    let parts = total.div_ceil(TOKENS_PER_RECORD);
    let (first, rest) = rec.tokens_released.split_at(total.min(TOKENS_PER_RECORD));
    let mut record = serde_json::json!({
        "ts": rec.ts_unix_ms, "kind": "statement", "principal": rec.principal.to_hex(),
        "session": session, "scope": rec.scope.to_hex(), "connection": rec.connection,
        "credential_id": rec.credential_id.map(|id| id.to_hex()), "route": rec.route,
        "policy_revision": rec.policy_revision, "config_revision": rec.config_revision,
        "fingerprint": rec.statement_fingerprint,
        "statement": truncate_utf8(&rec.statement, MAX_STATEMENT_BYTES),
        "outcome": outcome, "rows": rec.rows, "tokens": first,
    });
    if rec.statement.len() > MAX_STATEMENT_BYTES {
        record["statement_len"] = serde_json::json!(rec.statement.len());
        record["statement_sha256"] = serde_json::json!(short_sha256(&rec.statement));
    }
    if parts > 1 {
        record["tokens_total"] = serde_json::json!(total);
        record["token_parts"] = serde_json::json!(parts);
    }
    let mut bytes = serde_json::to_vec(&record).map_err(|_| failure())?;
    bytes.push(b'\n');
    for (index, tokens) in rest.chunks(TOKENS_PER_RECORD).enumerate() {
        let continuation = serde_json::json!({
            "ts": rec.ts_unix_ms, "kind": "statement_tokens", "session": session,
            "route": rec.route, "fingerprint": rec.statement_fingerprint,
            "part": index + 2, "tokens": tokens,
        });
        serde_json::to_writer(&mut bytes, &continuation).map_err(|_| failure())?;
        bytes.push(b'\n');
    }
    Ok(bytes)
}
/// A record already encoded by the flood limiter, with its source when there is one.
pub enum Prepared<'a> {
    /// A statement record and its encoded lines.
    Statement(&'a ReadLogRecord, &'a [u8]),
    /// A lifecycle record and its encoded line.
    Lifecycle(&'a LifecycleRecord, &'a [u8]),
    /// An encoded `refusals_suppressed` summary and its timestamp.
    Summary(u64, &'a [u8]),
}
/// Durable-enough per-record logging contract; failures always use NY009.
pub trait ReadLog: Send + Sync {
    /// Write and flush a statement and any token continuation records together.
    fn write(&self, rec: &ReadLogRecord) -> Result<(), Refusal>;
    /// Write and flush one lifecycle record.
    fn write_lifecycle(&self, rec: &LifecycleRecord) -> Result<(), Refusal>;
    /// Write a record the limiter already encoded; capture sinks keep the structured record.
    fn write_prepared(&self, prepared: Prepared<'_>) -> Result<(), Refusal> {
        match prepared {
            Prepared::Statement(rec, _) => self.write(rec),
            Prepared::Lifecycle(rec, _) => self.write_lifecycle(rec),
            Prepared::Summary(..) => Ok(()),
        }
    }
    /// Refuse a new statement from `principal` before it runs (quota exhausted or log full).
    fn admit(&self, _principal: &PrincipalId, _route: &str) -> Result<(), Refusal> {
        Ok(())
    }
    /// Whether the sink has reached its retention hard stop.
    fn full(&self) -> bool {
        false
    }
}
fn prepared_parts<'a>(prepared: &Prepared<'a>) -> (u64, &'a [u8]) {
    match prepared {
        Prepared::Statement(rec, bytes) => (rec.ts_unix_ms, bytes),
        Prepared::Lifecycle(rec, bytes) => (rec.at_ms, bytes),
        Prepared::Summary(ts, bytes) => (*ts, bytes),
    }
}
/// Standard-output JSON log.
pub struct StdoutLog;
impl ReadLog for StdoutLog {
    fn write(&self, rec: &ReadLogRecord) -> Result<(), Refusal> {
        self.write_bytes(&line(rec)?)
    }
    fn write_lifecycle(&self, rec: &LifecycleRecord) -> Result<(), Refusal> {
        self.write_bytes(&lifecycle_line(rec)?)
    }
    fn write_prepared(&self, prepared: Prepared<'_>) -> Result<(), Refusal> {
        self.write_bytes(prepared_parts(&prepared).1)
    }
}
impl StdoutLog {
    fn write_bytes(&self, bytes: &[u8]) -> Result<(), Refusal> {
        let mut out = std::io::stdout().lock();
        out.write_all(bytes)
            .and_then(|_| out.flush())
            .map_err(|_| failure())
    }
}
/// Read-log counters that survive sink replacement.
#[derive(Default)]
pub struct SinkMetrics {
    /// Rotations that kept more than `max_files` predecessors because of the retention floor.
    pub retention_overflow_total: AtomicU64,
}
#[derive(Clone, Copy)]
enum Backup {
    Missing,
    /// Present, with the timestamp of its last record when readable.
    Present(Option<u64>),
}
struct FileState {
    file: Option<File>,
    size: u64,
    /// Newest record timestamp in the current file.
    newest: Option<u64>,
    /// Rotated predecessors; index 0 is `.1`. The last entry is always present.
    backups: Vec<Backup>,
    /// Monotonic time of the last predecessor scan made while at the hard stop.
    scanned_ms: u64,
}
/// Append-only JSON log with a bounded number of rotated predecessors and a retention floor.
pub struct FileLog {
    path: PathBuf,
    max_bytes: u64,
    max_files: usize,
    min_retention_ms: u64,
    clock: Arc<dyn Clock>,
    metrics: Arc<SinkMetrics>,
    state: Mutex<FileState>,
}
impl FileLog {
    /// Open an existing log for append, or create it without creating parents.
    pub fn open(path: &Path, max_bytes: u64, max_files: usize) -> Result<Self, Refusal> {
        Self::open_with(
            path, max_bytes, max_files, crate::policy::DEFAULT_MIN_RETENTION_S,
            Arc::new(SystemClock::new()), Arc::default(),
        )
    }
    /// Open with a retention floor, clock and shared counters. Floor timestamps are
    /// recovered from the last record of each rotated file, never from mtime.
    pub fn open_with(
        path: &Path,
        max_bytes: u64,
        max_files: usize,
        min_retention_s: u64,
        clock: Arc<dyn Clock>,
        metrics: Arc<SinkMetrics>,
    ) -> Result<Self, Refusal> {
        if !(1..=MAX_READLOG_FILES).contains(&max_files) {
            return Err(failure());
        }
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .map_err(|_| failure())?;
        let size = file.metadata().map_err(|_| failure())?.len();
        let log = Self {
            path: path.into(),
            max_bytes,
            max_files,
            min_retention_ms: min_retention_s.saturating_mul(1000),
            clock,
            metrics,
            state: Mutex::new(FileState { file: Some(file), size, newest: None, backups: vec![], scanned_ms: 0 }),
        };
        {
            let mut state = log.state.lock().map_err(|_| failure())?;
            state.newest = last_record_ts(path);
            log.scan(&mut state);
        }
        Ok(log)
    }
    /// Re-read which predecessors exist; files added or archived by an operator count.
    /// Known files keep their cached timestamp; others are read from their last record.
    fn scan(&self, state: &mut FileState) {
        let mut backups: Vec<Backup> = (1..=self.max_files * 2)
            .map(|number| {
                let backup = self.backup_path(number);
                if !backup.is_file() {
                    return Backup::Missing;
                }
                match state.backups.get(number - 1) {
                    Some(Backup::Present(ts)) => Backup::Present(*ts),
                    _ => Backup::Present(last_record_ts(&backup)),
                }
            })
            .collect();
        while matches!(backups.last(), Some(Backup::Missing)) {
            backups.pop();
        }
        state.backups = backups;
    }
}
impl ReadLog for FileLog {
    fn write(&self, rec: &ReadLogRecord) -> Result<(), Refusal> {
        self.write_bytes(rec.ts_unix_ms, &line(rec)?)
    }
    fn write_lifecycle(&self, rec: &LifecycleRecord) -> Result<(), Refusal> {
        self.write_bytes(rec.at_ms, &lifecycle_line(rec)?)
    }
    fn write_prepared(&self, prepared: Prepared<'_>) -> Result<(), Refusal> {
        let (ts, bytes) = prepared_parts(&prepared);
        self.write_bytes(ts, bytes)
    }
    fn full(&self) -> bool {
        let Ok(mut state) = self.state.lock() else { return true };
        let now = self.clock.unix_ms();
        if !self.at_hard_stop(&state, now) {
            return false;
        }
        // While full, notice an operator archiving old files, at most once a second.
        let monotonic = self.clock.monotonic_ms();
        if monotonic.saturating_sub(state.scanned_ms) >= 1000 {
            state.scanned_ms = monotonic;
            self.scan(&mut state);
        }
        self.at_hard_stop(&state, now)
    }
}
impl FileLog {
    fn backup_path(&self, number: usize) -> PathBuf {
        let mut name = self.path.as_os_str().to_os_string();
        name.push(format!(".{number}"));
        PathBuf::from(name)
    }
    /// A rotated file may be deleted once its newest record is older than the floor.
    fn expired(&self, backup: Backup, now: u64) -> bool {
        match backup {
            // An absent file or an unreadable last record gives no evidence of recent reads.
            Backup::Missing | Backup::Present(None) => true,
            Backup::Present(Some(ts)) => {
                self.min_retention_ms == 0 || now.saturating_sub(ts) >= self.min_retention_ms
            }
        }
    }
    fn at_hard_stop(&self, state: &FileState, now: u64) -> bool {
        state.backups.len() >= self.max_files * 2
            && !state.backups.last().is_some_and(|oldest| self.expired(*oldest, now))
    }
    /// Rotate the current file, honouring the retention floor; false at the hard stop.
    fn rotate(&self, state: &mut FileState) -> Result<bool, Refusal> {
        let now = self.clock.unix_ms();
        self.scan(state);
        // Delete the oldest predecessors only while they are past the retention floor.
        while state.backups.len() >= self.max_files {
            let oldest = *state.backups.last().ok_or_else(failure)?;
            if !self.expired(oldest, now) {
                break;
            }
            ignore_missing(std::fs::remove_file(self.backup_path(state.backups.len())))?;
            state.backups.pop();
            while matches!(state.backups.last(), Some(Backup::Missing)) {
                state.backups.pop();
            }
        }
        if state.backups.len() >= self.max_files * 2 {
            return Ok(false);
        }
        let overflow = state.backups.len() >= self.max_files;
        // Close before renaming on Windows. Any failure leaves the sink closed.
        let mut file = state.file.take().ok_or_else(failure)?;
        file.flush().and_then(|_| file.sync_data()).map_err(|_| failure())?;
        drop(file);
        for number in (1..=state.backups.len()).rev() {
            ignore_missing(std::fs::rename(
                self.backup_path(number),
                self.backup_path(number + 1),
            ))?;
        }
        std::fs::rename(&self.path, self.backup_path(1)).map_err(|_| failure())?;
        state.backups.insert(0, Backup::Present(state.newest));
        state.file = Some(
            OpenOptions::new()
                .create_new(true)
                .append(true)
                .open(&self.path)
                .map_err(|_| failure())?,
        );
        state.size = 0;
        state.newest = None;
        if overflow {
            self.metrics.retention_overflow_total.fetch_add(1, Ordering::Relaxed);
            eprintln!("readlog: retention floor kept a rotated file beyond max_files (min_retention_s)");
        }
        if self.at_hard_stop(state, now) {
            eprintln!(
                "readlog: FULL: rotated files reached twice max_files within min_retention_s; \
                 new statements are refused with NY009 until the oldest file ages out or is archived"
            );
        }
        Ok(true)
    }

    fn write_bytes(&self, ts: u64, bytes: &[u8]) -> Result<(), Refusal> {
        let len = u64::try_from(bytes.len()).map_err(|_| failure())?;
        let mut state = self.state.lock().map_err(|_| failure())?;
        if state.size != 0 && state.size.checked_add(len).ok_or_else(failure)? > self.max_bytes {
            // At the hard stop the current file grows past max_bytes instead of deleting
            // records younger than the floor; the limiter lets only must-write records through.
            self.rotate(&mut state)?;
        }
        let file = state.file.as_mut().ok_or_else(failure)?;
        if file.write_all(bytes).and_then(|_| file.flush()).is_err() {
            drop(state.file.take());
            return Err(failure());
        }
        state.size = state.size.checked_add(len).ok_or_else(failure)?;
        state.newest = Some(state.newest.map_or(ts, |newest| newest.max(ts)));
        Ok(())
    }
}
/// Timestamp of the last parseable record in a log file, read backwards from its tail.
fn last_record_ts(path: &Path) -> Option<u64> {
    const CHUNK: u64 = 64 * 1024;
    const LIMIT: u64 = 64 * 1024 * 1024;
    let mut file = File::open(path).ok()?;
    let len = file.metadata().ok()?.len();
    let mut start = len;
    let mut tail: Vec<u8> = Vec::new();
    loop {
        let from = start.saturating_sub(CHUNK);
        let mut chunk = vec![0; usize::try_from(start - from).ok()?];
        file.seek(SeekFrom::Start(from)).ok()?;
        file.read_exact(&mut chunk).ok()?;
        chunk.extend_from_slice(&tail);
        tail = chunk;
        start = from;
        // Lines are complete after the first newline, or everywhere once the start is read.
        let complete = if start == 0 {
            &tail[..]
        } else {
            tail.iter().position(|b| *b == b'\n').map_or(&[][..], |p| &tail[p + 1..])
        };
        for line in complete.split(|b| *b == b'\n').rev() {
            let ts = serde_json::from_slice::<serde_json::Value>(line)
                .ok()
                .and_then(|value| value.get("ts")?.as_u64());
            if ts.is_some() {
                return ts;
            }
        }
        if start == 0 || len - start >= LIMIT {
            return None;
        }
    }
}
fn ignore_missing(result: std::io::Result<()>) -> Result<(), Refusal> {
    match result {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(_) => Err(failure()),
    }
}

/// Open the configured read-log destination with the limiter's clock and counters.
pub fn open_sink(sink: &ReadLogSink, limiter: &Limiter) -> Result<Box<dyn ReadLog>, Refusal> {
    match sink {
        ReadLogSink::Stdout => Ok(Box::new(StdoutLog)),
        ReadLogSink::File { path, max_bytes, max_files, limits } => Ok(Box::new(FileLog::open_with(
            path, *max_bytes, *max_files, limits.min_retention_s, limiter.clock(), limiter.sink_metrics(),
        )?)),
    }
}
/// Fingerprint preserving case and collapsing whitespace everywhere, including quotes.
/// This intentionally simple normalization is not a SQL semantic canonicalization.
/// Callers MUST pass text already processed by `redact_statement`: hashes of
/// low-entropy plaintext are brute-forceable.
pub fn statement_fingerprint(sql: &str) -> String {
    let normalized = sql.split_whitespace().collect::<Vec<_>>().join(" ");
    Sha256::digest(normalized.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}
/// Redact SQL before storage, fingerprinting, truncation or refusal coalescing.
/// This is lexical, so it also covers statements refused before parsing. Never
/// include tokenizer errors or uncertain source text in the returned label.
pub fn redact_statement(sql: &str, dialect: &dyn sqlparser::dialect::Dialect) -> String {
    use sqlparser::tokenizer::{Token, Tokenizer, Whitespace};
    const REDACTED: &str = "'<redacted>'";
    const UNCERTAIN: &str = "<redacted statement>";
    // Backslash quoting depends on dialect and PostgreSQL session settings.
    // Withhold the whole text rather than risk disagreeing on a string's end.
    if sql.contains('\\') {
        return UNCERTAIN.into();
    }
    // Keep the stronger existing rule for tokenize's entire plaintext expression,
    // including non-literal arguments and malformed calls.
    let sql = redact_tokenize_args(sql);
    let Ok(tokens) = Tokenizer::new(dialect, &sql).tokenize() else {
        return UNCERTAIN.into();
    };
    // PostgreSQL numeric separators and base prefixes are newer than this
    // tokenizer. It may split their payload into a number and an identifier.
    if tokens.windows(2).any(|pair| {
        matches!(pair[0], Token::Number(..) | Token::HexStringLiteral(_))
            && matches!(pair[1], Token::Word(_))
    }) {
        return UNCERTAIN.into();
    }
    let mut out = String::new();
    for token in tokens {
        match token {
            Token::EOF => {}
            Token::Char(_) => return UNCERTAIN.into(),
            Token::Whitespace(Whitespace::SingleLineComment { .. } | Whitespace::MultiLineComment(_)) => out.push(' '),
            Token::Word(ref word) if word.quote_style.is_some()
                || word.value.eq_ignore_ascii_case("true")
                || word.value.eq_ignore_ascii_case("false")
                || word.value.eq_ignore_ascii_case("null") => out.push_str(REDACTED),
            Token::Number(..)
            | Token::SingleQuotedString(_)
            | Token::DoubleQuotedString(_)
            | Token::TripleSingleQuotedString(_)
            | Token::TripleDoubleQuotedString(_)
            | Token::DollarQuotedString(_)
            | Token::SingleQuotedByteStringLiteral(_)
            | Token::DoubleQuotedByteStringLiteral(_)
            | Token::TripleSingleQuotedByteStringLiteral(_)
            | Token::TripleDoubleQuotedByteStringLiteral(_)
            | Token::SingleQuotedRawStringLiteral(_)
            | Token::DoubleQuotedRawStringLiteral(_)
            | Token::TripleSingleQuotedRawStringLiteral(_)
            | Token::TripleDoubleQuotedRawStringLiteral(_)
            | Token::NationalStringLiteral(_)
            | Token::EscapedStringLiteral(_)
            | Token::UnicodeStringLiteral(_)
            | Token::HexStringLiteral(_) => out.push_str(REDACTED),
            // Remaining tokens are identifiers, whitespace, operators and parameter
            // names; bound values are never supplied to this function.
            _ => out.push_str(&token.to_string()),
        }
    }
    out
}
fn ident(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b >= 128
}
// Skip one SQL lexical unit, including nested block comments and dollar quotes.
fn unit(s: &str, i: usize) -> Result<usize, ()> {
    let b = s.as_bytes();
    if b[i..].starts_with(b"--") {
        return Ok(s[i..].find('\n').map_or(b.len(), |n| i + n + 1));
    }
    if b[i..].starts_with(b"/*") {
        let mut p = i + 2;
        let mut depth = 1;
        while p < b.len() {
            if b[p..].starts_with(b"/*") {
                depth += 1;
                p += 2;
            } else if b[p..].starts_with(b"*/") {
                depth -= 1;
                p += 2;
                if depth == 0 {
                    return Ok(p);
                }
            } else {
                p += 1;
            }
        }
        return Err(());
    }
    let escaped = (b[i] == b'e' || b[i] == b'E') && b.get(i + 1) == Some(&b'\'');
    let q = if escaped { i + 1 } else { i };
    if b[q] == b'\'' || b[q] == b'"' {
        let quote = b[q];
        let mut p = q + 1;
        while p < b.len() {
            if escaped && b[p] == b'\\' {
                p += 2;
            } else if b[p] == quote {
                if b.get(p + 1) == Some(&quote) {
                    p += 2;
                } else {
                    return Ok(p + 1);
                }
            } else {
                p += 1;
            }
        }
        return Err(());
    }
    if b[i] == b'$' {
        let mut p = i + 1;
        while p < b.len() && (b[p].is_ascii_alphanumeric() || b[p] == b'_') {
            p += 1;
        }
        if b.get(p) == Some(&b'$') && (p == i + 1 || !b[i + 1].is_ascii_digit()) {
            let delimiter = &s[i..=p];
            return s[p + 1..]
                .find(delimiter)
                .map(|n| p + 1 + n + delimiter.len())
                .ok_or(());
        }
    }
    Ok(i + 1)
}
fn gap(s: &str, mut i: usize) -> Result<usize, ()> {
    let b = s.as_bytes();
    while i < b.len() {
        if b[i].is_ascii_whitespace() {
            i += 1;
        } else if b[i..].starts_with(b"--") || b[i..].starts_with(b"/*") {
            i = unit(s, i)?;
        } else {
            break;
        }
    }
    Ok(i)
}
fn args(s: &str, open: usize) -> Result<(usize, usize, usize), ()> {
    let b = s.as_bytes();
    let mut p = open + 1;
    let mut stack = Vec::new();
    let mut comma = None;
    let mut second_end = None;
    while p < b.len() {
        let next = unit(s, p)?;
        if next != p + 1 {
            p = next;
            continue;
        }
        match b[p] {
            b'(' => stack.push(b')'),
            b'[' => stack.push(b']'),
            b')' if stack.is_empty() => {
                return comma
                    .map(|c| (c + 1, second_end.unwrap_or(p), p + 1))
                    .ok_or(());
            }
            b')' | b']' => {
                if stack.pop() != Some(b[p]) {
                    return Err(());
                }
            }
            b',' if stack.is_empty() => {
                if comma.is_none() {
                    comma = Some(p);
                } else if second_end.is_none() {
                    second_end = Some(p);
                }
            }
            _ => {}
        }
        p += 1;
    }
    Err(())
}
/// Remove every explicit tokenize plaintext argument; malformed calls redact the tail.
pub fn redact_tokenize_args(sql: &str) -> String {
    redact_inner(sql, 0)
}
fn redact_inner(sql: &str, depth: usize) -> String {
    if depth >= 64 {
        return "\'<redacted>\'".into();
    }
    let b = sql.as_bytes();
    let mut out = String::new();
    let mut p = 0;
    let mut copied = 0;
    while p < b.len() {
        let start = p;
        let (end, is_call) = if b[p] == b'"' {
            match unit(sql, p) {
                Ok(e) => (e, &sql[p..e] == "\"nunya_tokenize\""),
                Err(()) => break,
            }
        } else if b[p].is_ascii_alphabetic() || b[p] == b'_' || b[p] >= 128 {
            let mut e = p + 1;
            while e < b.len() && ident(b[e]) {
                e += 1;
            }
            (e, sql[p..e].eq_ignore_ascii_case("nunya_tokenize"))
        } else {
            match unit(sql, p) {
                Ok(e) => {
                    p = e;
                    continue;
                }
                Err(()) => break,
            }
        };
        if is_call {
            match gap(sql, end) {
                Ok(open) if b.get(open) == Some(&b'(') => match args(sql, open) {
                    Ok((a, z, close)) => {
                        out.push_str(&sql[copied..start]);
                        out.push_str(&sql[start..open + 1]);
                        out.push_str(&redact_inner(&sql[open + 1..a], depth + 1));
                        out.push_str("'<redacted>'");
                        out.push_str(&redact_inner(&sql[z..close], depth + 1));
                        p = close;
                        copied = p;
                        continue;
                    }
                    Err(()) => {
                        out.push_str(&sql[copied..start]);
                        out.push_str("'<redacted>'");
                        return out;
                    }
                },
                Err(()) => {
                    out.push_str(&sql[copied..start]);
                    out.push_str("'<redacted>'");
                    return out;
                }
                _ => {}
            }
        }
        // E-prefixed strings need to be consumed as a single unit.
        if (b[start] == b'E' || b[start] == b'e') && b.get(end) == Some(&b'\'') {
            match unit(sql, start) {
                Ok(e) => p = e,
                Err(()) => break,
            }
        } else {
            p = end;
        }
    }
    if p < b.len()
        && let Some(offset) = b[copied..]
            .windows(b"nunya_tokenize".len())
            .position(|candidate| candidate.eq_ignore_ascii_case(b"nunya_tokenize"))
    {
        out.push_str(&sql[copied..copied + offset]);
        out.push_str("'<redacted>'");
        return out;
    }
    out.push_str(&sql[copied..]);
    out
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn old_lifecycle_bytes_and_policy_payload_are_stable() {
        let mut record = lifecycle(LifecycleActor::Owner);
        let old = lifecycle_line(&record).unwrap();
        assert_eq!(old, format!("{{\"actor\":\"owner\",\"connection\":null,\"event\":\"session_ended\",\"kind\":\"lifecycle\",\"principal\":\"{}\",\"reason\":\"grant_removed\",\"route\":null,\"session\":\"{}\",\"ts\":42}}\n", "01".repeat(16), "02".repeat(16)).into_bytes());
        record.kind = LifecycleKind::PolicyApplied;
        record.policy = Some(crate::mgmt::audit::PolicyAudit {
            revision: Some(7), outcome: "active", summary: Default::default(),
            newly_visible: vec![serde_json::json!({"schema":"public","table":"users","column":"email"})], newly_masked: vec![],
        });
        let value: serde_json::Value = serde_json::from_slice(&lifecycle_line(&record).unwrap()).unwrap();
        assert_eq!(value["event"], "policy_applied");
        assert_eq!(value["policy"]["revision"], 7);
        assert_eq!(value["policy"]["newly_visible"][0]["column"], "email");
        record.kind = LifecycleKind::SessionEnded; record.policy = None;
        assert_eq!(lifecycle_line(&record).unwrap(), old);
    }

    #[test]
    fn membership_reset_audit_contains_only_route_domains_and_count() {
        let mut record = lifecycle(LifecycleActor::System);
        record.kind = LifecycleKind::MembershipReset { retired_domains: vec!["retired".into()], sessions: 4 };
        record.route = Some("postgres".into()); record.reason = "policy_reset";
        let value: serde_json::Value = serde_json::from_slice(&lifecycle_line(&record).unwrap()).unwrap();
        assert_eq!(value["event"], "membership_reset");
        assert_eq!(value["retired_domains"], serde_json::json!(["retired"]));
        assert_eq!(value["sessions"], 4);
        assert_eq!(value["route"], "postgres");
    }

    fn lifecycle(actor: LifecycleActor) -> LifecycleRecord {
        LifecycleRecord {
            policy: None, kind: LifecycleKind::SessionEnded, at_ms: 42,
            principal: "01".repeat(16), session: Some("02".repeat(16)),
            route: None, connection: None, actor, reason: "grant_removed",
        }
    }
    #[test]
    fn lifecycle_json_has_only_identifiers_and_codes() {
        for (actor, expected) in [
            (LifecycleActor::Admin("03".repeat(16)), serde_json::json!({"admin": "03".repeat(16)})),
            (LifecycleActor::System, serde_json::json!("system")),
        ] {
            let bytes = lifecycle_line(&lifecycle(actor)).unwrap();
            assert_eq!(bytes.last(), Some(&b'\n'));
            let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(value, serde_json::json!({
                "kind": "lifecycle", "event": "session_ended", "ts": 42,
                "principal": "01".repeat(16), "session": "02".repeat(16),
                "route": null, "connection": null, "actor": expected, "reason": "grant_removed",
            }));
        }
        for (kind, code) in [
            (LifecycleKind::WriteOutcomeUnknown, "write_outcome_unknown"),
            (LifecycleKind::Issued, "issued"), (LifecycleKind::Renewed, "renewed"),
            (LifecycleKind::Revoked, "revoked"), (LifecycleKind::PrincipalDisabled, "principal_disabled"),
            (LifecycleKind::ResumeRefused, "resume_refused"), (LifecycleKind::ConnectionEnded, "connection_ended"),
        ] {
            assert_eq!(serde_json::to_value(kind).unwrap(), code);
        }
        for (actor, code) in [(LifecycleActor::Owner, "owner"), (LifecycleActor::ConfigAdmin, "config_admin"), (LifecycleActor::Socket, "socket")] {
            assert_eq!(serde_json::to_value(actor).unwrap(), code);
        }
    }
    #[test]
    fn write_outcome_unknown_json_is_data_free() {
        let mut record = lifecycle(LifecycleActor::System);
        record.kind = LifecycleKind::WriteOutcomeUnknown;
        record.route = Some("postgres".into());
        record.connection = Some(7);
        record.reason = "upstream_lost";
        let value: serde_json::Value = serde_json::from_slice(&lifecycle_line(&record).unwrap()).unwrap();
        assert_eq!(value, serde_json::json!({
            "kind": "lifecycle", "event": "write_outcome_unknown", "ts": 42,
            "principal": "01".repeat(16), "session": "02".repeat(16),
            "route": "postgres", "connection": 7, "actor": "system", "reason": "upstream_lost"
        }));
    }
    #[test]
    fn file_log_orders_both_record_kinds() {
        let dir = temp();
        let path = dir.join("audit");
        let log = FileLog::open(&path, u64::MAX, 1).unwrap();
        let statement = record();
        let lifecycle = lifecycle(LifecycleActor::System);
        log.write(&statement).unwrap();
        log.write_lifecycle(&lifecycle).unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), [line(&statement).unwrap(), lifecycle_line(&lifecycle).unwrap()].concat());
        drop(log);
        let log = FileLog::open(&path, 1, 1).unwrap();
        log.write_lifecycle(&lifecycle).unwrap();
        assert_eq!(std::fs::read(dir.join("audit.1")).unwrap(), [line(&statement).unwrap(), lifecycle_line(&lifecycle).unwrap()].concat());
        assert_eq!(std::fs::read(&path).unwrap(), lifecycle_line(&lifecycle).unwrap());
        drop(log);
        std::fs::remove_dir_all(dir).unwrap();
    }
    fn record() -> ReadLogRecord {
        ReadLogRecord {
            ts_unix_ms: 42,
            principal: PrincipalId([1; 16]),
            session: SessionId([2; 16]),
            scope: ScopeId([3; 16]),
            connection: None,
            credential_id: None,
            route: "postgres".into(),
            policy_revision: None,
            config_revision: None,
            statement_fingerprint: statement_fingerprint(&redact_tokenize_args("SELECT  1")),
            statement: "SELECT 1".into(),
            outcome: Outcome::Allowed,
            rows: 1,
            tokens_released: vec!["tok".into()],
        }
    }
    #[test]
    fn json_line() {
        let bytes = line(&record()).unwrap();
        assert_eq!(bytes.last(), Some(&b'\n'));
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(v["ts"], 42);
        assert_eq!(v["principal"], "01".repeat(16));
        let keys: std::collections::BTreeSet<_> = v.as_object().unwrap().keys().map(String::as_str).collect();
        assert_eq!(keys, ["kind", "ts", "principal", "session", "scope", "connection", "credential_id", "route", "policy_revision", "config_revision", "fingerprint", "statement", "outcome", "rows", "tokens"].into_iter().collect());
        assert!(v["connection"].is_null());
        assert!(v["credential_id"].is_null());
        assert_eq!(v["outcome"], "allowed");
        assert_eq!(v["tokens"][0], "tok");
        assert_eq!(
            statement_fingerprint(&redact_tokenize_args("SELECT  1")),
            statement_fingerprint(&redact_tokenize_args("SELECT\n1"))
        );
    }
    #[test]
    fn large_token_records_keep_order() {
        let mut rec = record();
        rec.tokens_released = (0..25_001).map(|i| format!("token_{i}")).collect();
        let bytes = line(&rec).unwrap();
        let records: Vec<serde_json::Value> = bytes
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_slice(line).unwrap())
            .collect();
        assert_eq!(records.len(), 3);
        assert_eq!(records[0]["kind"], "statement");
        assert_eq!(records[0]["tokens_total"], 25_001);
        assert_eq!(records[0]["token_parts"], 3);
        for (index, count) in [10_000, 10_000, 5_001].into_iter().enumerate() {
            assert_eq!(records[index]["tokens"].as_array().unwrap().len(), count);
            if index > 0 {
                assert_eq!(records[index]["kind"], "statement_tokens");
                assert_eq!(records[index]["part"], index + 1);
                for field in ["ts", "session", "route", "fingerprint"] {
                    assert_eq!(records[index][field], records[0][field]);
                }
            }
        }
        let tokens = records.iter().flat_map(|record| record["tokens"].as_array().unwrap());
        assert!(tokens.map(|token| token.as_str().unwrap()).eq(rec.tokens_released.iter().map(String::as_str)));

        let dir = temp();
        let path = dir.join("audit");
        let log = FileLog::open(&path, 1, 1).unwrap();
        log.write(&rec).unwrap();
        log.write(&record()).unwrap();
        assert_eq!(std::fs::read(dir.join("audit.1")).unwrap(), bytes);
        drop(log);
        std::fs::remove_dir_all(dir).unwrap();
    }
    fn temp() -> PathBuf {
        let root = std::env::temp_dir();
        let path = root.join(format!(
            "readlog-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&path).unwrap();
        path
    }
    #[test]
    fn rotation() {
        let dir = temp();
        let path = dir.join("audit");
        let rec = record();
        let len = line(&rec).unwrap().len() as u64;
        let log = FileLog::open(&path, len, 1).unwrap();
        log.write(&rec).unwrap();
        assert!(!dir.join("audit.1").exists());
        log.write(&rec).unwrap();
        log.write(&rec).unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().len(), len);
        assert_eq!(std::fs::metadata(dir.join("audit.1")).unwrap().len(), len);
        assert!(!dir.join("audit.2").exists());
        drop(log);
        std::fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn rotation_retains_predecessors_in_order() {
        let dir = temp();
        let path = dir.join("audit");
        let log = FileLog::open(&path, 1, 3).unwrap();
        let mut rec = record();
        let mut expected = vec![];
        for timestamp in 1..=6 {
            rec.ts_unix_ms = timestamp;
            log.write(&rec).unwrap();
            expected.push(line(&rec).unwrap());
        }
        assert_eq!(std::fs::read(&path).unwrap(), expected[5]);
        for number in 1..=3 {
            assert_eq!(std::fs::read(log.backup_path(number)).unwrap(), expected[5 - number]);
        }
        assert!(!log.backup_path(4).exists());
        drop(log);
        std::fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn rotation_skips_missing_predecessors() {
        let dir = temp();
        let path = dir.join("audit");
        let log = FileLog::open(&path, 1, 4).unwrap();
        std::fs::write(log.backup_path(1), b"recent").unwrap();
        std::fs::write(log.backup_path(3), b"older").unwrap();
        std::fs::write(log.backup_path(4), b"oldest").unwrap();
        let rec = record();
        log.write(&rec).unwrap();
        log.write(&rec).unwrap();
        assert_eq!(std::fs::read(log.backup_path(1)).unwrap(), line(&rec).unwrap());
        assert_eq!(std::fs::read(log.backup_path(2)).unwrap(), b"recent");
        assert!(!log.backup_path(3).exists());
        assert_eq!(std::fs::read(log.backup_path(4)).unwrap(), b"older");
        drop(log);
        std::fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn failed_rotation_poisons_sink() {
        let dir = temp();
        let path = dir.join("audit");
        let log = FileLog::open(&path, 1, 1).unwrap();
        let blocked = log.backup_path(1);
        std::fs::create_dir(&blocked).unwrap();
        let rec = record();
        log.write(&rec).unwrap();
        assert_eq!(log.write(&rec).unwrap_err().code, NyCode::ReadLogUnavailable);
        std::fs::remove_dir(blocked).unwrap();
        assert_eq!(log.write(&rec).unwrap_err().code, NyCode::ReadLogUnavailable);
        assert_eq!(std::fs::read(&path).unwrap(), line(&rec).unwrap());
        drop(log);
        std::fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn oversized_records_rotate_only_nonempty_files() {
        let dir = temp();
        let path = dir.join("audit");
        let backup = dir.join("audit.1");
        std::fs::write(&backup, b"existing backup").unwrap();
        let first = record();
        let mut second = record();
        second.ts_unix_ms += 1;
        let first_bytes = line(&first).unwrap();
        let second_bytes = line(&second).unwrap();
        let log = FileLog::open(&path, 1, 1).unwrap();
        log.write(&first).unwrap();
        assert_eq!(std::fs::read(&backup).unwrap(), b"existing backup");
        assert_eq!(std::fs::read(&path).unwrap(), first_bytes);
        log.write(&second).unwrap();
        assert_eq!(std::fs::read(&backup).unwrap(), first_bytes);
        assert_eq!(std::fs::read(&path).unwrap(), second_bytes);
        drop(log);
        std::fs::remove_dir_all(dir).unwrap();
    }
    fn at(ts: u64) -> ReadLogRecord {
        let mut rec = record();
        rec.ts_unix_ms = ts;
        rec
    }
    fn timestamps(path: &Path) -> Vec<u64> {
        std::fs::read(path)
            .unwrap()
            .split(|b| *b == b'\n')
            .filter(|l| !l.is_empty())
            .map(|l| serde_json::from_slice::<serde_json::Value>(l).unwrap()["ts"].as_u64().unwrap())
            .collect()
    }
    #[test]
    fn retention_floor_keeps_young_files_and_hard_stops() {
        use super::limit::tests::FakeClock;
        const START: u64 = 1_800_000_000_000;
        let dir = temp();
        let path = dir.join("audit");
        let clock = FakeClock::new(START);
        let metrics = Arc::new(SinkMetrics::default());
        let open = || FileLog::open_with(&path, 1, 1, 100, clock.clone(), metrics.clone()).unwrap();
        let log = open();
        log.write(&at(START)).unwrap();
        clock.advance(60_000);
        log.write(&at(START + 60_000)).unwrap();
        assert_eq!(timestamps(&log.backup_path(1)), [START]);
        assert!(!log.full());
        // .1 is younger than the floor: kept, rotated past max_files.
        log.write(&at(START + 60_000)).unwrap();
        assert_eq!(timestamps(&log.backup_path(2)), [START]);
        assert_eq!(timestamps(&log.backup_path(1)), [START + 60_000]);
        assert_eq!(metrics.retention_overflow_total.load(Ordering::Relaxed), 1);
        // Two predecessors is the hard stop for max_files = 1: no third, the file grows.
        assert!(log.full());
        log.write(&at(START + 60_000)).unwrap();
        assert!(!log.backup_path(3).exists());
        assert_eq!(timestamps(&path), [START + 60_000, START + 60_000]);
        drop(log);

        // Restart: floor timestamps come from each file's last record, not its mtime.
        let log = open();
        assert!(log.full());
        clock.advance(40_000);
        // The oldest file (newest record at START) is now past the floor; the other is not.
        assert!(!log.full());
        log.write(&at(START + 100_000)).unwrap();
        assert_eq!(timestamps(&log.backup_path(2)), [START + 60_000]);
        assert_eq!(timestamps(&log.backup_path(1)), [START + 60_000, START + 60_000]);
        assert_eq!(timestamps(&path), [START + 100_000]);
        assert!(!log.backup_path(3).exists());
        assert_eq!(metrics.retention_overflow_total.load(Ordering::Relaxed), 2);
        assert!(log.full());
        // An operator archiving the oldest file clears the hard stop.
        std::fs::remove_file(log.backup_path(2)).unwrap();
        clock.advance(1_000);
        assert!(!log.full());
        drop(log);
        std::fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn floor_zero_keeps_plain_rotation() {
        use super::limit::tests::FakeClock;
        let dir = temp();
        let path = dir.join("audit");
        let clock = FakeClock::new(1_800_000_000_000);
        let log = FileLog::open_with(&path, 1, 2, 0, clock.clone(), Arc::default()).unwrap();
        for _ in 0..6 {
            log.write(&at(clock.unix_ms())).unwrap();
        }
        assert!(log.backup_path(2).exists());
        assert!(!log.backup_path(3).exists());
        assert!(!log.full());
        drop(log);
        std::fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn last_record_timestamp_skips_a_torn_tail() {
        let dir = temp();
        let path = dir.join("audit");
        let mut bytes = line(&at(7)).unwrap();
        let mut big = at(9);
        big.tokens_released = (0..30_000).map(|i| format!("token_{i}")).collect();
        bytes.extend(line(&big).unwrap());
        std::fs::write(&path, &bytes).unwrap();
        assert_eq!(last_record_ts(&path), Some(9));
        bytes.extend_from_slice(b"{\"ts\":11,\"kind\":\"stat");
        std::fs::write(&path, &bytes).unwrap();
        assert_eq!(last_record_ts(&path), Some(9));
        std::fs::write(&path, b"not json\n").unwrap();
        assert_eq!(last_record_ts(&path), None);
        std::fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn long_statements_are_capped_on_a_character_boundary() {
        let mut rec = record();
        rec.statement = format!("SELECT '{}'", "é".repeat(5000));
        let value: serde_json::Value = serde_json::from_slice(&line(&rec).unwrap()).unwrap();
        let stored = value["statement"].as_str().unwrap();
        assert!(stored.len() <= MAX_STATEMENT_BYTES && stored.len() > MAX_STATEMENT_BYTES - 4);
        assert!(rec.statement.starts_with(stored));
        assert_eq!(value["statement_len"], rec.statement.len());
        assert_eq!(value["statement_sha256"], short_sha256(&rec.statement));
        let short: serde_json::Value = serde_json::from_slice(&line(&record()).unwrap()).unwrap();
        assert!(short.get("statement_len").is_none() && short.get("statement_sha256").is_none());
    }
    #[test]
    fn read_log_literals_are_redacted_in_pg_lexical_forms() {
        for sql in [
            "SELECT 'private-value', 764321, 7.64321e5, TRUE, FALSE, NULL",
            "SELECT 0b101011, 0o764321, 0XABCDEF, 123_764321, 0xAB_abcdef",
            "SELECT E'private-value\\\'tail', U&'private-value', B'101011', X'abcdef'",
            "SELECT $tag$private-value ' inner $tag$, $$private-value$$",
            "SELECT value /* private-value /* nested */ end */ FROM items -- private-value\n",
            "SELECT nunya_tokenize('private-value', ARRAY['private-value'])",
            "SELECT 'private-value",
            "SELECT /* private-value",
            "SELECT \"private-value",
            "SELECT $tag$private-value",
        ] {
            let redacted = redact_statement(sql, &sqlparser::dialect::PostgreSqlDialect {});
            for payload in ["private-value", "764321", "7.64321", "101011", "abcdef", "TRUE", "FALSE", "NULL"] {
                assert!(!redacted.contains(payload), "{redacted}");
            }
        }
    }
    #[test]
    fn redacted_statement_metadata_is_independent_of_literal_payloads() {
        let mut encodings = Vec::new();
        for payload in ["private-value", "another-value"] {
            let mut rec = record();
            let sql = format!("SELECT {} '{payload}' /* {payload} */", "identifier, ".repeat(500));
            rec.statement = redact_statement(&sql, &sqlparser::dialect::PostgreSqlDialect {});
            rec.statement_fingerprint = statement_fingerprint(&rec.statement);
            let bytes = line(&rec).unwrap();
            assert!(!String::from_utf8_lossy(&bytes).contains(payload));
            let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert!(value["statement_len"].as_u64().unwrap() > MAX_STATEMENT_BYTES as u64);
            assert_eq!(value["statement_sha256"], short_sha256(&rec.statement));
            encodings.push(bytes);
        }
        assert_eq!(encodings[0], encodings[1]);
        for sql in ["SELECT 'private-value", "SELECT /* private-value", "SELECT E'private\\'value'"] {
            assert_eq!(redact_statement(sql, &sqlparser::dialect::PostgreSqlDialect {}), "<redacted statement>");
        }
    }
    #[test]
    fn fingerprints_use_redacted_plaintext() {
        assert_eq!(
            statement_fingerprint(&redact_tokenize_args("SELECT nunya_tokenize('x', 'bob')")),
            statement_fingerprint(&redact_tokenize_args("SELECT nunya_tokenize('x', 'alice')"))
        );
    }
    #[test]
    fn malformed_units_redact_tokenize_tail() {
        for sql in [
            "SELECT 'abc nunya_tokenize('x', 'bob')",
            "SELECT /* nunya_tokenize('x','bob')",
            "SELECT E'abc NuNyA_ToKeNiZe('x', 'bob')",
            "SELECT \"abc NUNYA_TOKENIZE('x', 'bob')",
            "SELECT nunya_tokenize('x','bob'), /* NuNyA_ToKeNiZe('x','bob')",
        ] {
            let redacted = redact_tokenize_args(sql);
            assert!(!redacted.contains("bob"));
            assert!(redacted.ends_with("'<redacted>'"));
        }
        assert_eq!(redact_tokenize_args("SELECT /* unfinished"), "SELECT /* unfinished");
    }
    #[test]
    fn missing_parent() {
        let dir = temp();
        assert_eq!(
            FileLog::open(&dir.join("missing/audit"), 100, 1)
                .err()
                .unwrap()
                .code,
            NyCode::ReadLogUnavailable
        );
        std::fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn redaction() {
        for sql in [
            "SELECT nunya_tokenize('email', 'bob@x.com')",
            "SELECT nunya_tokenize('x', ARRAY['bob', 'secret'])",
            "SELECT NUNYA_TOKENIZE /* gap */ ('email', E'bob\\\'x'), nunya_tokenize('x', $$bob$$)",
            "SELECT nunya_tokenize('x', (SELECT 'bob'))",
            "SELECT nunya_tokenize(nunya_tokenize('x','bob'),'bob')",
            "SELECT nunya_tokenize('x','bob'",
            "SELECT \"nunya_tokenize\"('x', 'bob')",
            "SELECT nunya_tokenize('x', /* nested /* bob */ hi */ 'bob')",
        ] {
            let redacted = redact_tokenize_args(sql);
            assert!(!redacted.contains("bob"));
            assert!(!redacted.contains("secret"));
        }
        assert_eq!(
            redact_tokenize_args("SELECT 'nunya_tokenize('"),
            "SELECT 'nunya_tokenize('"
        );
    }
}
