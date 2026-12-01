//! Per-principal read-log flood limits shared by every route.
//!
//! One [`Limiter`] lives with the reloadable read-log wrapper, so a read-log reload or
//! sink swap keeps every bucket. Buckets are keyed by the record's principal, never by
//! session. Each replica has its own limiter, so budgets multiply by replica count.
use super::{
    LifecycleRecord, Outcome, Prepared, ReadLog, ReadLogRecord, SinkMetrics, failure, lifecycle_line, line,
    truncate_utf8,
};
use crate::{
    error::{NyCode, Refusal},
    policy::ReadLogSink,
    token::PrincipalId,
};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};

/// Public reason for a principal whose read-log quota is exhausted; carries no values.
pub const READLOG_QUOTA: &str = "read log quota exhausted for this principal";
/// Public reason while the read log is at its retention hard stop.
pub const READLOG_FULL: &str = "read log full";
/// Distinct fingerprints a summary lists with their first statement text.
const SUMMARY_FINGERPRINTS: usize = 16;
/// Bytes of first statement text kept per summarized fingerprint.
const SUMMARY_STATEMENT_BYTES: usize = 256;
const DAY_MS: f64 = 86_400_000.0;

/// Time source; injected so tests never sleep.
pub trait Clock: Send + Sync {
    /// Monotonic milliseconds since an arbitrary origin.
    fn monotonic_ms(&self) -> u64;
    /// Wall-clock Unix milliseconds, compared with record timestamps.
    fn unix_ms(&self) -> u64;
}
/// Process clock: `Instant` for buckets, system time for record ages.
pub struct SystemClock(Instant);
impl SystemClock {
    /// Start a monotonic origin now.
    pub fn new() -> Self {
        Self(Instant::now())
    }
}
impl Default for SystemClock {
    fn default() -> Self {
        Self::new()
    }
}
impl Clock for SystemClock {
    fn monotonic_ms(&self) -> u64 {
        u64::try_from(self.0.elapsed().as_millis()).unwrap_or(u64::MAX)
    }
    fn unix_ms(&self) -> u64 {
        crate::serve::now()
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct Config {
    refusal_burst: f64,
    refusal_per_ms: f64,
    summary_ms: u64,
    quota: Option<f64>,
}
impl Config {
    fn from_sink(sink: &ReadLogSink) -> Self {
        let limits = sink.limits();
        if let Some(warning) = sink.refusal_limit_warning() {
            eprintln!("{warning}");
        }
        // Capped so coalescing starts well before the principal quota is spent.
        let (burst, per_second) = sink.effective_refusal_limits();
        Self {
            refusal_burst: burst,
            refusal_per_ms: per_second / 1000.0,
            summary_ms: limits.refusal_summary_ms,
            quota: sink.principal_bytes_per_day().map(|quota| quota as f64),
        }
    }
}

#[derive(Clone, Copy)]
struct Bucket {
    level: f64,
    at: u64,
}
impl Bucket {
    fn refill(&mut self, now: u64, capacity: f64, per_ms: f64) {
        let elapsed = now.saturating_sub(self.at) as f64;
        self.level = (self.level + elapsed * per_ms).min(capacity);
        self.at = now;
    }
}

/// First statement text and count for one suppressed fingerprint.
struct Fingerprint {
    fingerprint: String,
    count: u64,
    statement: String,
}
/// Suppressed refusals awaiting their summary record.
#[derive(Default)]
struct Pending {
    total: u64,
    by_code: BTreeMap<(String, &'static str), u64>,
    fingerprints: Vec<Fingerprint>,
    other: u64,
    first_ts: u64,
    last_ts: u64,
}
impl Pending {
    fn count(&mut self, route: &str, code: NyCode, statement: Option<(&str, &str)>, ts: u64) {
        if self.total == 0 {
            self.first_ts = ts;
        }
        self.total += 1;
        self.first_ts = self.first_ts.min(ts);
        self.last_ts = self.last_ts.max(ts);
        *self.by_code.entry((route.to_owned(), code.sqlstate())).or_default() += 1;
        if let Some((fingerprint, text)) = statement {
            if let Some(seen) = self.fingerprints.iter_mut().find(|f| f.fingerprint == fingerprint) {
                seen.count += 1;
            } else if self.fingerprints.len() < SUMMARY_FINGERPRINTS {
                self.fingerprints.push(Fingerprint {
                    fingerprint: fingerprint.to_owned(),
                    count: 1,
                    statement: truncate_utf8(text, SUMMARY_STATEMENT_BYTES).to_owned(),
                });
            } else {
                self.other += 1;
            }
        }
    }
    fn merge(&mut self, other: Pending) {
        if other.total == 0 {
            return;
        }
        self.first_ts = if self.total == 0 { other.first_ts } else { self.first_ts.min(other.first_ts) };
        self.last_ts = self.last_ts.max(other.last_ts);
        self.total += other.total;
        for (key, count) in other.by_code {
            *self.by_code.entry(key).or_default() += count;
        }
        for f in other.fingerprints {
            if let Some(seen) = self.fingerprints.iter_mut().find(|s| s.fingerprint == f.fingerprint) {
                seen.count += f.count;
            } else if self.fingerprints.len() < SUMMARY_FINGERPRINTS {
                self.fingerprints.push(f);
            } else {
                self.other += f.count;
            }
        }
        self.other += other.other;
    }
    fn encode(&self, principal: &str, ts: u64) -> Result<Vec<u8>, Refusal> {
        let by_code: Vec<_> = self
            .by_code
            .iter()
            .map(|((route, code), count)| serde_json::json!({"route": route, "code": code, "count": count}))
            .collect();
        let fingerprints: Vec<_> = self
            .fingerprints
            .iter()
            .map(|f| serde_json::json!({"fingerprint": f.fingerprint, "count": f.count, "statement": f.statement}))
            .collect();
        let mut bytes = serde_json::to_vec(&serde_json::json!({
            "kind": "refusals_suppressed", "ts": ts, "principal": principal, "suppressed": self.total,
            "by_code": by_code, "fingerprints": fingerprints, "other_fingerprints": self.other,
            "first_ts": self.first_ts, "last_ts": self.last_ts,
        }))
        .map_err(|_| failure())?;
        bytes.push(b'\n');
        Ok(bytes)
    }
}

struct Principal {
    refusal: Bucket,
    quota: Bucket,
    pending: Option<Pending>,
}

struct State {
    config: Config,
    principals: HashMap<String, Principal>,
    last_flush: u64,
}
impl State {
    fn principal(&mut self, key: &str, now: u64) -> &mut Principal {
        let config = self.config;
        let entry = self.principals.entry(key.to_owned()).or_insert_with(|| Principal {
            refusal: Bucket { level: config.refusal_burst, at: now },
            quota: Bucket { level: config.quota.unwrap_or(f64::MAX), at: now },
            pending: None,
        });
        entry.refusal.refill(now, config.refusal_burst, config.refusal_per_ms);
        if let Some(quota) = config.quota {
            entry.quota.refill(now, quota, quota / DAY_MS);
        }
        entry
    }
}
fn quota_empty(config: &Config, principal: &Principal) -> bool {
    config.quota.is_some() && principal.quota.level < 1.0
}

/// An encoded summary taken from a principal's pending counts, restorable on write failure.
struct Summary {
    principal: String,
    pending: Pending,
    ts: u64,
    bytes: Vec<u8>,
}

/// Per-principal refusal buckets, daily quotas and suppressed-refusal summaries.
pub struct Limiter {
    clock: Arc<dyn Clock>,
    metrics: Arc<SinkMetrics>,
    suppressed_total: AtomicU64,
    quota_refusals_total: AtomicU64,
    state: Mutex<State>,
}
impl Limiter {
    /// Create a limiter configured from a read-log sink.
    pub fn new(clock: Arc<dyn Clock>, sink: &ReadLogSink) -> Self {
        let now = clock.monotonic_ms();
        Self {
            clock,
            metrics: Arc::default(),
            suppressed_total: AtomicU64::new(0),
            quota_refusals_total: AtomicU64::new(0),
            state: Mutex::new(State { config: Config::from_sink(sink), principals: HashMap::new(), last_flush: now }),
        }
    }
    /// The limiter's clock, shared with the file sink's retention floor.
    pub fn clock(&self) -> Arc<dyn Clock> {
        self.clock.clone()
    }
    /// Sink counters that survive sink replacement.
    pub fn sink_metrics(&self) -> Arc<SinkMetrics> {
        self.metrics.clone()
    }
    /// Apply reloaded limits; every bucket keeps its level (capped at the new capacity).
    pub fn set_limits(&self, sink: &ReadLogSink) {
        if let Ok(mut state) = self.state.lock() {
            state.config = Config::from_sink(sink);
        }
    }
    /// Counters for the metrics endpoint.
    pub fn metrics(&self, sink: &dyn ReadLog) -> Vec<(String, u64)> {
        vec![
            ("nunya_readlog_refusals_suppressed_total".into(), self.suppressed_total.load(Ordering::Relaxed)),
            ("nunya_readlog_quota_refusals_total".into(), self.quota_refusals_total.load(Ordering::Relaxed)),
            (
                "nunya_readlog_retention_overflow_total".into(),
                self.metrics.retention_overflow_total.load(Ordering::Relaxed),
            ),
            ("nunya_readlog_full".into(), u64::from(sink.full())),
        ]
    }

    /// Refuse a new statement when the log is full or the principal's quota is empty.
    /// The refusal is counted in the principal's next summary, never written on its own.
    pub fn admit(&self, sink: &dyn ReadLog, principal: &PrincipalId, route: &str) -> Result<(), Refusal> {
        let full = sink.full();
        let now = self.clock.monotonic_ms();
        let ts = self.clock.unix_ms();
        let mut state = self.state.lock().map_err(|_| failure())?;
        let config = state.config;
        let entry = state.principal(&principal.to_hex(), now);
        let reason = if full {
            READLOG_FULL
        } else if quota_empty(&config, entry) {
            READLOG_QUOTA
        } else {
            return Ok(());
        };
        entry.pending.get_or_insert_with(Pending::default).count(route, NyCode::ReadLogUnavailable, None, ts);
        self.suppressed_total.fetch_add(1, Ordering::Relaxed);
        if reason == READLOG_QUOTA {
            self.quota_refusals_total.fetch_add(1, Ordering::Relaxed);
        }
        Err(Refusal::new(NyCode::ReadLogUnavailable, reason))
    }

    /// Write a statement record subject to refusal coalescing and the principal quota.
    pub fn write(&self, sink: &dyn ReadLog, rec: &ReadLogRecord) -> Result<(), Refusal> {
        let bytes = line(rec)?;
        // Refusals that already released data are must-write like allowed statements.
        let refused = match rec.outcome {
            Outcome::Refused(code) if rec.rows == 0 && rec.tokens_released.is_empty() => Some(code),
            _ => None,
        };
        let full = refused.is_some() && sink.full();
        let len = bytes.len() as f64;
        let summary = {
            let now = self.clock.monotonic_ms();
            let mut state = self.state.lock().map_err(|_| failure())?;
            let config = state.config;
            let key = rec.principal.to_hex();
            let entry = state.principal(&key, now);
            if let Some(code) = refused {
                let blocked = full || quota_empty(&config, entry);
                if blocked && code == NyCode::ReadLogUnavailable {
                    // Admission already counted this NY009 refusal.
                    return Ok(());
                }
                if blocked || entry.refusal.level < len {
                    entry.pending.get_or_insert_with(Pending::default).count(
                        &rec.route, code, Some((&rec.statement_fingerprint, &rec.statement)), rec.ts_unix_ms,
                    );
                    self.suppressed_total.fetch_add(1, Ordering::Relaxed);
                    return Ok(());
                }
                entry.refusal.level -= len;
            }
            entry.quota.level -= len;
            self.take_summary(&key, entry, None)?
        };
        self.emit(sink, summary, Prepared::Statement(rec, &bytes))?;
        self.flush_due(sink)
    }

    /// Write a lifecycle record; it counts toward the quota but is always written.
    pub fn write_lifecycle(&self, sink: &dyn ReadLog, rec: &LifecycleRecord) -> Result<(), Refusal> {
        let bytes = lifecycle_line(rec)?;
        let summary = {
            let now = self.clock.monotonic_ms();
            let mut state = self.state.lock().map_err(|_| failure())?;
            let entry = state.principal(&rec.principal, now);
            entry.quota.level -= bytes.len() as f64;
            self.take_summary(&rec.principal, entry, None)?
        };
        self.emit(sink, summary, Prepared::Lifecycle(rec, &bytes))?;
        self.flush_due(sink)
    }

    /// Write every pending summary when the summary period has elapsed.
    pub fn flush_due(&self, sink: &dyn ReadLog) -> Result<(), Refusal> {
        self.flush(sink, false)
    }
    /// Write every pending summary now (shutdown, read-log reload or swap).
    pub fn flush_all(&self, sink: &dyn ReadLog) -> Result<(), Refusal> {
        self.flush(sink, true)
    }

    fn flush(&self, sink: &dyn ReadLog, force: bool) -> Result<(), Refusal> {
        let summaries = {
            let now = self.clock.monotonic_ms();
            let mut state = self.state.lock().map_err(|_| failure())?;
            if !force && now.saturating_sub(state.last_flush) < state.config.summary_ms {
                return Ok(());
            }
            state.last_flush = now;
            let config = state.config;
            let keys: Vec<String> = state.principals.keys().cloned().collect();
            let mut summaries = Vec::new();
            for key in keys {
                let entry = state.principal(&key, now);
                // A periodic summary waits for room in the refusal bucket; a forced one does not.
                if let Some(summary) = self.take_summary(&key, entry, (!force).then_some(config.refusal_burst))? {
                    summaries.push(summary);
                }
            }
            // Forget principals whose buckets are full again; a new entry starts full.
            state.principals.retain(|_, p| {
                p.pending.is_some()
                    || p.refusal.level < config.refusal_burst
                    || config.quota.is_some_and(|quota| p.quota.level < quota)
            });
            summaries
        };
        let mut result = Ok(());
        for summary in summaries {
            if let Err(error) = self.write_summary(sink, summary) {
                result = Err(error);
            }
        }
        result
    }

    /// Take a principal's pending summary. A summary is never suppressed, only delayed: it is
    /// charged to the quota like any record and also to the refusal bucket (which may go
    /// negative), so a refusal-only flood spends at most the capped refusal share of the
    /// quota. A `paced` (periodic) summary stays pending until the bucket, of capacity
    /// `paced`, has room for it, or is full when the summary is larger than the bucket.
    fn take_summary(&self, key: &str, entry: &mut Principal, paced: Option<f64>) -> Result<Option<Summary>, Refusal> {
        let Some(pending) = entry.pending.as_ref() else { return Ok(None) };
        let ts = self.clock.unix_ms();
        let bytes = pending.encode(key, ts)?;
        let len = bytes.len() as f64;
        if let Some(capacity) = paced
            && entry.refusal.level < len.min(capacity)
        {
            return Ok(None);
        }
        let Some(pending) = entry.pending.take() else { return Ok(None) };
        entry.refusal.level -= len;
        entry.quota.level -= len;
        Ok(Some(Summary { principal: key.to_owned(), pending, ts, bytes }))
    }

    fn write_summary(&self, sink: &dyn ReadLog, summary: Summary) -> Result<(), Refusal> {
        match sink.write_prepared(Prepared::Summary(summary.ts, &summary.bytes)) {
            Ok(()) => Ok(()),
            Err(error) => {
                // Keep the counts for the next attempt rather than lose them.
                let now = self.clock.monotonic_ms();
                if let Ok(mut state) = self.state.lock() {
                    let entry = state.principal(&summary.principal, now);
                    entry.pending.get_or_insert_with(Pending::default).merge(summary.pending);
                }
                Err(error)
            }
        }
    }

    fn emit(&self, sink: &dyn ReadLog, summary: Option<Summary>, record: Prepared<'_>) -> Result<(), Refusal> {
        if let Some(summary) = summary {
            self.write_summary(sink, summary)?;
        }
        sink.write_prepared(record)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::{
        policy::ReadLogLimits,
        readlog::statement_fingerprint,
        token::{ScopeId, SessionId},
    };
    use std::path::{Path, PathBuf};

    /// Manually advanced clock; tests never sleep.
    pub(crate) struct FakeClock {
        monotonic: AtomicU64,
        unix: AtomicU64,
    }
    impl FakeClock {
        pub(crate) fn new(unix: u64) -> Arc<Self> {
            Arc::new(Self { monotonic: AtomicU64::new(0), unix: AtomicU64::new(unix) })
        }
        pub(crate) fn advance(&self, ms: u64) {
            self.monotonic.fetch_add(ms, Ordering::SeqCst);
            self.unix.fetch_add(ms, Ordering::SeqCst);
        }
    }
    impl Clock for FakeClock {
        fn monotonic_ms(&self) -> u64 {
            self.monotonic.load(Ordering::SeqCst)
        }
        fn unix_ms(&self) -> u64 {
            self.unix.load(Ordering::SeqCst)
        }
    }

    const START: u64 = 1_800_000_000_000;

    fn temp() -> PathBuf {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "readlog-limit-{}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()
        ));
        std::fs::create_dir_all(&path).unwrap();
        path
    }
    fn sink_config(path: &Path, max_bytes: u64, max_files: usize, limits: ReadLogLimits) -> ReadLogSink {
        ReadLogSink::File { path: path.into(), max_bytes, max_files, limits }
    }
    fn open(config: &ReadLogSink, limiter: &Limiter) -> Box<dyn ReadLog> {
        crate::readlog::open_sink(config, limiter).unwrap()
    }
    fn statement(clock: &FakeClock, principal: u8, sql: &str, outcome: Outcome) -> ReadLogRecord {
        ReadLogRecord {
            ts_unix_ms: clock.unix_ms(),
            principal: PrincipalId([principal; 16]),
            session: SessionId([principal; 16]),
            scope: ScopeId([3; 16]),
            connection: None,
            credential_id: None,
            route: "postgres".into(),
            policy_revision: None,
            config_revision: None,
            statement_fingerprint: statement_fingerprint(sql),
            statement: sql.into(),
            outcome,
            rows: 0,
            tokens_released: vec![],
        }
    }
    /// Every record in the current file and its predecessors, oldest file first.
    fn records(path: &Path) -> Vec<serde_json::Value> {
        let mut files: Vec<PathBuf> = (1..=1000)
            .map(|n| PathBuf::from(format!("{}.{n}", path.display())))
            .filter(|p| p.exists())
            .collect();
        files.reverse();
        files.push(path.into());
        files
            .iter()
            .flat_map(|file| {
                std::fs::read(file)
                    .unwrap()
                    .split(|b| *b == b'\n')
                    .filter(|l| !l.is_empty())
                    .map(|l| serde_json::from_slice::<serde_json::Value>(l).unwrap())
                    .collect::<Vec<_>>()
            })
            .collect()
    }
    fn total_bytes(path: &Path) -> u64 {
        let mut total = std::fs::metadata(path).map(|m| m.len()).unwrap_or(0);
        for n in 1..=1000 {
            total += std::fs::metadata(format!("{}.{n}", path.display())).map(|m| m.len()).unwrap_or(0);
        }
        total
    }
    fn is_marker(record: &serde_json::Value, marker: &str) -> bool {
        record["kind"] == "statement" && record["statement"] == marker
    }

    #[test]
    fn refusal_summary_statement_previews_contain_only_redacted_text() {
        let dir = temp();
        let path = dir.join("audit");
        let clock = FakeClock::new(START);
        let config = sink_config(&path, 64 * 1024, 2, ReadLogLimits::default());
        let limiter = Limiter::new(clock.clone(), &config);
        let sink = open(&config, &limiter);
        for i in 0..64 {
            let sql = format!("SELECT secret FROM api_keys WHERE secret = 'private-value-{i}' /* private-comment-{i} */");
            let redacted = crate::readlog::redact_statement(&sql, &sqlparser::dialect::PostgreSqlDialect {});
            limiter.write(&*sink, &statement(&clock, 1, &redacted, Outcome::Refused(NyCode::BlindOperation))).unwrap();
        }
        limiter.flush_all(&*sink).unwrap();
        let all = records(&path);
        let summaries: Vec<_> = all.iter().filter(|r| r["kind"] == "refusals_suppressed").collect();
        assert!(!summaries.is_empty());
        assert_eq!(summaries[0]["fingerprints"].as_array().unwrap().len(), 1);
        let encoded = serde_json::to_string(&all).unwrap();
        assert!(!encoded.contains("private-value") && !encoded.contains("private-comment"));
        drop(sink);
        std::fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn marker_survives_refusal_flood() {
        let dir = temp();
        let path = dir.join("audit");
        let clock = FakeClock::new(START);
        let config = sink_config(&path, 64 * 1024, 2, ReadLogLimits::default());
        let limiter = Limiter::new(clock.clone(), &config);
        let sink = open(&config, &limiter);
        let marker = "SELECT code_lower FROM coupons WHERE id = 1";
        limiter.write(&*sink, &statement(&clock, 1, marker, Outcome::Allowed)).unwrap();
        let mut refused = 0;
        for i in 0..10_000 {
            let sql = format!("SELECT secret FROM api_keys WHERE id = {}", i % 40);
            limiter.write(&*sink, &statement(&clock, 1, &sql, Outcome::Refused(NyCode::MaskedExpression))).unwrap();
            refused += 1;
        }
        limiter.flush_all(&*sink).unwrap();
        let all = records(&path);
        assert!(all.iter().any(|r| is_marker(r, marker)));
        let written = all.iter().filter(|r| r["kind"] == "statement" && r["outcome"] != "allowed").count() as u64;
        let summaries: Vec<_> = all.iter().filter(|r| r["kind"] == "refusals_suppressed").collect();
        let suppressed: u64 = summaries.iter().map(|s| s["suppressed"].as_u64().unwrap()).sum();
        assert_eq!(written + suppressed, refused);
        assert!(suppressed > 9_000, "{written} written");
        for summary in &summaries {
            let by_code: u64 = summary["by_code"].as_array().unwrap().iter().map(|c| c["count"].as_u64().unwrap()).sum();
            let by_fp: u64 = summary["fingerprints"].as_array().unwrap().iter().map(|f| f["count"].as_u64().unwrap()).sum();
            assert_eq!(by_code, summary["suppressed"].as_u64().unwrap());
            assert_eq!(by_fp + summary["other_fingerprints"].as_u64().unwrap(), by_code);
            assert!(summary["fingerprints"].as_array().unwrap().len() <= SUMMARY_FINGERPRINTS);
        }
        // Quota (64 KiB * 2 / 4 = 32 KiB) bounds refusal records; plus marker and summary.
        let bound = 32 * 1024 + 2 * 1024 + 16 * 1024;
        assert!(total_bytes(&path) < bound, "{} >= {bound}", total_bytes(&path));
        assert!(!PathBuf::from(format!("{}.1", path.display())).exists());
        drop(sink);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn small_log_refusal_flood_is_coalesced_before_the_quota() {
        let dir = temp();
        let path = dir.join("audit");
        let clock = FakeClock::new(START);
        // Quota 64 KiB * 2 / 4 = 32 KiB, below the default 64 KiB refusal burst.
        let config = sink_config(&path, 64 * 1024, 2, ReadLogLimits::default());
        assert_eq!(config.principal_bytes_per_day(), Some(32 * 1024));
        assert_eq!(config.effective_refusal_limits(), (8.0 * 1024.0, 8.0 * 1024.0 / 86_400.0));
        assert_eq!(config.refusal_limit_warning(), None, "defaults are capped silently");
        let limiter = Limiter::new(clock.clone(), &config);
        let sink = open(&config, &limiter);
        let principal = PrincipalId([1; 16]);
        let refuse = |i: u64| {
            let sql = format!("SELECT secret FROM api_keys WHERE id = {}", i % 40);
            statement(&clock, 1, &sql, Outcome::Refused(NyCode::MaskedExpression))
        };
        let mut refused = 0;
        for i in 0..10_000 {
            limiter.admit(&*sink, &principal, "postgres").unwrap();
            limiter.write(&*sink, &refuse(i)).unwrap();
            refused += 1;
        }
        // A sustained flood for a day: one refusal every 10 s and the periodic flush.
        for i in 0..8_640 {
            clock.advance(10_000);
            limiter.admit(&*sink, &principal, "postgres").unwrap();
            limiter.write(&*sink, &refuse(i)).unwrap();
            limiter.flush_due(&*sink).unwrap();
            refused += 1;
        }
        // The flooder is not locked out: an allowed statement still runs and is logged.
        let allowed = "SELECT code_lower FROM coupons WHERE id = 3";
        limiter.admit(&*sink, &principal, "postgres").unwrap();
        limiter.write(&*sink, &statement(&clock, 1, allowed, Outcome::Allowed)).unwrap();
        limiter.flush_all(&*sink).unwrap();
        let all = records(&path);
        assert!(all.iter().any(|r| is_marker(r, allowed)));
        let written = all.iter().filter(|r| r["kind"] == "statement" && r["outcome"] != "allowed").count() as u64;
        let summaries: Vec<_> = all.iter().filter(|r| r["kind"] == "refusals_suppressed").collect();
        let suppressed: u64 = summaries.iter().map(|s| s["suppressed"].as_u64().unwrap()).sum();
        assert_eq!(written + suppressed, refused);
        assert!(suppressed > 18_000, "{written} written");
        assert!(summaries.iter().all(|s| s["by_code"].as_array().unwrap().iter().all(|c| c["code"] != "NY009")));
        assert!(limiter.metrics(&*sink).contains(&("nunya_readlog_quota_refusals_total".into(), 0)));
        // Refusal records and summaries stay within a burst, a day of the capped refill and
        // the overshoot of one summary plus the final forced one: well inside the quota.
        let refusal_bytes: u64 = std::fs::read_to_string(&path).unwrap().lines()
            .filter(|l| !l.contains("\"outcome\":\"allowed\"")).map(|l| l.len() as u64 + 1).sum();
        assert!(refusal_bytes < 22 * 1024, "{refusal_bytes}");
        drop(sink);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn explicit_refusal_limits_over_the_quota_share_warn() {
        let path = Path::new("audit");
        let explicit = ReadLogLimits { principal_bytes_per_day: Some(4_000), ..Default::default() };
        let sink = sink_config(path, 1 << 30, 2, explicit);
        assert_eq!(sink.effective_refusal_limits(), (1_000.0, 1_000.0 / 86_400.0));
        let warning = sink.refusal_limit_warning().unwrap();
        assert!(warning.starts_with("readlog: refusal_burst_bytes 65536 and refusal_bytes_per_second 512 exceed"), "{warning}");
        assert!(warning.contains("using a burst of 1000 bytes"), "{warning}");
        let burst = ReadLogLimits { refusal_burst_bytes: 1 << 20, ..Default::default() };
        assert!(sink_config(path, 64 * 1024, 2, burst).refusal_limit_warning().is_some());
        // Limits inside the share are used as configured, without a warning.
        let fits = ReadLogLimits { refusal_burst_bytes: 100, refusal_bytes_per_second: 1, ..Default::default() };
        let sink = sink_config(path, 1 << 30, 2, fits);
        assert_eq!(sink.effective_refusal_limits(), (100.0, 1.0));
        assert_eq!(sink.refusal_limit_warning(), None);
        let default = sink_config(path, 100 * 1024 * 1024, 10, ReadLogLimits::default());
        assert_eq!(default.effective_refusal_limits(), (65_536.0, 512.0));
        assert_eq!(ReadLogSink::Stdout.effective_refusal_limits(), (65_536.0, 512.0));
        assert_eq!(ReadLogSink::Stdout.refusal_limit_warning(), None);
    }

    #[test]
    fn refusal_bucket_refills_on_the_clock() {
        let dir = temp();
        let path = dir.join("audit");
        let clock = FakeClock::new(START);
        let limits = ReadLogLimits { refusal_burst_bytes: 2000, refusal_bytes_per_second: 1000, ..Default::default() };
        let config = sink_config(&path, 1 << 30, 2, limits);
        let limiter = Limiter::new(clock.clone(), &config);
        let sink = open(&config, &limiter);
        let refuse = || statement(&clock, 1, "SELECT secret FROM api_keys", Outcome::Refused(NyCode::MaskedExpression));
        let len = line(&refuse()).unwrap().len() as u64;
        let count = |kind: &str| records(&path).iter().filter(|r| r["kind"] == kind).count() as u64;
        for _ in 0..20 {
            limiter.write(&*sink, &refuse()).unwrap();
        }
        let burst = 2000 / len;
        assert_eq!(count("statement"), burst);
        // Refill exactly one record's worth on the injected clock.
        clock.advance(len);
        limiter.write(&*sink, &refuse()).unwrap();
        assert_eq!(count("statement"), burst + 1);
        assert_eq!(count("refusals_suppressed"), 1, "summary precedes the next written record");
        limiter.write(&*sink, &refuse()).unwrap();
        assert_eq!(count("statement"), burst + 1);
        // The periodic flush writes pending counts once the period elapses.
        clock.advance(crate::policy::DEFAULT_REFUSAL_SUMMARY_MS);
        limiter.flush_due(&*sink).unwrap();
        assert_eq!(count("refusals_suppressed"), 2);
        drop(sink);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn quota_refills_over_a_day() {
        let clock = FakeClock::new(START);
        let limits = ReadLogLimits { principal_bytes_per_day: Some(1000), ..Default::default() };
        let dir = temp();
        let path = dir.join("audit");
        let config = sink_config(&path, 1 << 30, 2, limits);
        let limiter = Limiter::new(clock.clone(), &config);
        let sink = open(&config, &limiter);
        let principal = PrincipalId([1; 16]);
        while limiter.admit(&*sink, &principal, "postgres").is_ok() {
            limiter.write(&*sink, &statement(&clock, 1, "SELECT 1", Outcome::Allowed)).unwrap();
        }
        let error = limiter.admit(&*sink, &principal, "postgres").unwrap_err();
        assert_eq!((error.code, error.message()), (NyCode::ReadLogUnavailable, READLOG_QUOTA));
        clock.advance(86_400_000);
        limiter.admit(&*sink, &principal, "postgres").unwrap();
        drop(sink);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn allowed_flood_hits_quota_and_markers_survive() {
        let dir = temp();
        let path = dir.join("audit");
        let clock = FakeClock::new(START);
        // A generous explicit quota lets the flooder rotate the files: the floor keeps them.
        let limits = ReadLogLimits { principal_bytes_per_day: Some(64 * 1024), ..Default::default() };
        let config = sink_config(&path, 4 * 1024, 2, limits);
        let limiter = Limiter::new(clock.clone(), &config);
        let sink = open(&config, &limiter);
        let other = "SELECT payload FROM events WHERE id = 7";
        let own = "SELECT code_lower FROM coupons WHERE id = 9";
        limiter.write(&*sink, &statement(&clock, 2, other, Outcome::Allowed)).unwrap();
        limiter.write(&*sink, &statement(&clock, 1, own, Outcome::Allowed)).unwrap();
        let flooder = PrincipalId([1; 16]);
        let mut refused = None;
        for _ in 0..100_000 {
            if let Err(error) = limiter.admit(&*sink, &flooder, "postgres") {
                refused = Some(error);
                break;
            }
            limiter.write(&*sink, &statement(&clock, 1, "SELECT 1", Outcome::Allowed)).unwrap();
        }
        let error = refused.expect("flood refused");
        assert_eq!(error.code, NyCode::ReadLogUnavailable);
        // Files reach the hard stop (2 x max_files) before the 64 KiB quota is spent.
        assert_eq!(error.message(), READLOG_FULL);
        assert!(sink.full());
        let all = records(&path);
        assert!(all.iter().any(|r| is_marker(r, other)));
        assert!(all.iter().any(|r| is_marker(r, own)));
        // Every principal is refused at the hard stop, and the refusal is counted.
        assert!(limiter.admit(&*sink, &PrincipalId([2; 16]), "postgres").is_err());
        assert!(limiter.metrics(&*sink).contains(&("nunya_readlog_full".into(), 1)));
        assert!(limiter.metrics(&*sink).contains(&("nunya_readlog_retention_overflow_total".into(), 2)));
        drop(sink);
        std::fs::remove_dir_all(dir).unwrap();

        // Without the overflow, a default quota stops the flooder well inside the files.
        let dir = temp();
        let path = dir.join("audit");
        let config = sink_config(&path, 4 * 1024, 2, ReadLogLimits::default());
        let limiter = Limiter::new(clock.clone(), &config);
        let sink = open(&config, &limiter);
        limiter.write(&*sink, &statement(&clock, 2, other, Outcome::Allowed)).unwrap();
        limiter.write(&*sink, &statement(&clock, 1, own, Outcome::Allowed)).unwrap();
        let error = loop {
            if let Err(error) = limiter.admit(&*sink, &flooder, "postgres") {
                break error;
            }
            limiter.write(&*sink, &statement(&clock, 1, "SELECT 1", Outcome::Allowed)).unwrap();
        };
        assert_eq!(error.message(), READLOG_QUOTA);
        assert!(!sink.full());
        // The quota refusal is counted, and its NY009 record is not counted twice.
        limiter
            .write(&*sink, &statement(&clock, 1, "SELECT 1", Outcome::Refused(NyCode::ReadLogUnavailable)))
            .unwrap();
        limiter.admit(&*sink, &PrincipalId([2; 16]), "postgres").unwrap();
        limiter.flush_all(&*sink).unwrap();
        let all = records(&path);
        assert!(all.iter().any(|r| is_marker(r, other)));
        assert!(all.iter().any(|r| is_marker(r, own)));
        let summary = all.iter().find(|r| r["kind"] == "refusals_suppressed").unwrap();
        assert_eq!(summary["suppressed"], 1);
        assert_eq!(summary["by_code"][0]["code"], "NY009");
        drop(sink);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn huge_refused_statement_is_capped() {
        let dir = temp();
        let path = dir.join("audit");
        let clock = FakeClock::new(START);
        let config = sink_config(&path, 1 << 30, 2, ReadLogLimits::default());
        let limiter = Limiter::new(clock.clone(), &config);
        let sink = open(&config, &limiter);
        let sql = format!("SELECT 'é{}'", "x".repeat(50 * 1024 * 1024));
        limiter.write(&*sink, &statement(&clock, 1, &sql, Outcome::Refused(NyCode::NotAnalysable))).unwrap();
        let bytes = std::fs::read(&path).unwrap();
        assert!(bytes.len() <= 5 * 1024, "{}", bytes.len());
        let record: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(record["statement_len"], sql.len());
        assert_eq!(record["statement_sha256"].as_str().unwrap().len(), 32);
        assert!(record["statement"].as_str().unwrap().len() <= crate::readlog::MAX_STATEMENT_BYTES);
        drop(sink);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn reload_mid_flood_keeps_buckets_and_flushes_into_old_sink() {
        let dir = temp();
        let path = dir.join("audit");
        let clock = FakeClock::new(START);
        let config = sink_config(&path, 1 << 30, 2, ReadLogLimits { refusal_burst_bytes: 1000, ..Default::default() });
        let limiter = Limiter::new(clock.clone(), &config);
        let sink = open(&config, &limiter);
        let refuse = || statement(&clock, 1, "SELECT secret FROM api_keys", Outcome::Refused(NyCode::MaskedExpression));
        for _ in 0..50 {
            limiter.write(&*sink, &refuse()).unwrap();
        }
        // The reload path: flush into the old sink, apply new limits, then swap.
        limiter.flush_all(&*sink).unwrap();
        let moved = dir.join("moved");
        let reloaded = sink_config(&moved, 1 << 30, 2, ReadLogLimits { refusal_burst_bytes: 2000, ..Default::default() });
        limiter.set_limits(&reloaded);
        drop(sink);
        let sink = open(&reloaded, &limiter);
        for _ in 0..50 {
            limiter.write(&*sink, &refuse()).unwrap();
        }
        let old = records(&path);
        assert_eq!(old.iter().filter(|r| r["kind"] == "refusals_suppressed").count(), 1);
        // The emptied bucket survived the reload: nothing new fits without refill.
        assert!(records(&moved).is_empty());
        drop(sink);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn lifecycle_records_are_written_and_charged() {
        let dir = temp();
        let path = dir.join("audit");
        let clock = FakeClock::new(START);
        let limits = ReadLogLimits { principal_bytes_per_day: Some(100), ..Default::default() };
        let config = sink_config(&path, 1 << 30, 2, limits);
        let limiter = Limiter::new(clock.clone(), &config);
        let sink = open(&config, &limiter);
        let record = LifecycleRecord {
            policy: None, kind: crate::readlog::LifecycleKind::ConnectionEnded, at_ms: clock.unix_ms(),
            principal: PrincipalId([1; 16]).to_hex(), session: None, route: None, connection: Some(1),
            actor: crate::readlog::LifecycleActor::System, reason: "revoked",
        };
        for _ in 0..3 {
            limiter.write_lifecycle(&*sink, &record).unwrap();
        }
        assert_eq!(records(&path).len(), 3);
        assert!(limiter.admit(&*sink, &PrincipalId([1; 16]), "postgres").is_err());
        drop(sink);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
