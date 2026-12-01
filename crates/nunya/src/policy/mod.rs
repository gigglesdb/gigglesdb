//! Shared column policy data model.
use crate::schema::ColumnRef;
use std::{collections::BTreeMap, path::PathBuf};
/// Persisted identity-bound private domains.
pub mod bindings;
/// Compile effective column treatments.
pub mod effective;
/// File.
pub mod file;
/// JSON path policy syntax and types.
pub mod json_path;
/// Normalized JSON path declarations and leaf types.
pub use json_path::{JsonLeafType, JsonPathRule, JsonPathTreatment, JsonTokenType, PathSegment};
/// Validate.
pub mod validate;
#[derive(
    Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
/// Logical token domain name shared by columns with compatible policies.
pub struct DomainName(
    /// Logical domain identifier.
    pub String,
);
/// Treatment.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Treatment {
    /// Explicitly permit plaintext values.
    Show,
    /// Hide values using tokens from this domain.
    Blind {
        /// Domain.
        domain: DomainName,
    },
    /// Substitute the placeholder, with None meaning SQL NULL.
    Masked {
        /// Placeholder.
        placeholder: Option<String>,
    },
}
/// Tokenize setting.
#[derive(Debug, Clone, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
pub enum TokenizeSetting {
    #[default]
    /// Off.
    Off,
    /// Enable explicit tokenization with session and principal limits.
    On {
        /// Maximum explicit tokenizations in one session.
        limit_per_session: u32,
        /// Maximum explicit tokenizations per principal window.
        limit_per_principal: u32,
        /// Fixed window length for the principal limit.
        principal_window: std::time::Duration,
    },
}
/// Inclusive format-preserving encryption range in the units of SqlValue.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TypeRange {
    /// Inclusive lower bound.
    pub min: i64,
    /// Inclusive upper bound.
    pub max: i64,
}
/// Authenticated padding policy for variable-length text tokens.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum TextPadding {
    /// Power-of-two padded payloads, with a configurable minimum.
    Bucket {
        /// Minimum padded payload bytes, including the two-byte length.
        #[serde(default = "default_padding_minimum")]
        minimum: u16,
    },
    /// Fixed maximum UTF-8 text bytes; larger values are refused.
    Fixed {
        /// Maximum text bytes, in 1..=254.
        bytes: u16,
    },
    /// Expose exact UTF-8 byte lengths through token lengths.
    None {},
}
fn default_padding_minimum() -> u16 { 32 }
impl Default for TextPadding {
    fn default() -> Self { Self::Bucket { minimum: 32 } }
}
impl TextPadding {
    /// Validate public settings, including programmatically constructed policies.
    pub fn is_valid(self) -> bool {
        match self {
            Self::Bucket { minimum } => matches!(minimum, 32 | 64 | 128 | 256),
            Self::Fixed { bytes } => (1..=254).contains(&bytes),
            Self::None {} => true,
        }
    }
}
/// Domain settings.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DomainSettings {
    /// Padding for newly encoded variable-length text; decoding is self-describing.
    #[serde(default)]
    pub text_padding: TextPadding,
    /// Tokenize.
    pub tokenize: TokenizeSetting,
    /// Range.
    pub range: Option<TypeRange>,
}
pub(crate) const MAX_READLOG_FILES: usize = 1000;

pub(crate) fn default_readlog_max_files() -> usize {
    10
}

/// Read log sink.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ReadLogSink {
    /// Stdout.
    Stdout,
    /// Append read records to a bounded file.
    File {
        /// Path.
        path: PathBuf,
        /// Max bytes.
        max_bytes: u64,
        /// Number of rotated predecessors to retain.
        #[serde(default = "default_readlog_max_files")]
        max_files: usize,
        /// Per-principal flood limits and the retention floor.
        #[serde(default)]
        limits: ReadLogLimits,
    },
}
impl ReadLogSink {
    /// Flood limits in force for this sink; stdout uses the defaults without a quota.
    pub fn limits(&self) -> ReadLogLimits {
        match self {
            Self::Stdout => ReadLogLimits::default(),
            Self::File { limits, .. } => *limits,
        }
    }
    /// Per-principal daily byte quota: explicit, or a quarter of the retained file budget.
    pub fn principal_bytes_per_day(&self) -> Option<u64> {
        match self {
            Self::Stdout => None,
            Self::File { max_bytes, max_files, limits, .. } => Some(limits.principal_bytes_per_day.unwrap_or_else(|| {
                let files = u64::try_from(*max_files).unwrap_or(u64::MAX);
                (max_bytes.saturating_mul(files) / 4).max(1)
            })),
        }
    }
}
/// Share of the per-principal daily quota that refusal records and summaries may
/// spend: at most a quarter of it as a burst and a quarter of it per day.
const REFUSAL_QUOTA_SHARE: f64 = 4.0;
const SECONDS_PER_DAY: f64 = 86_400.0;
impl ReadLogSink {
    /// Refusal burst in bytes and refill in bytes per second actually in force: the
    /// configured values, capped at a quarter of the principal quota as a burst and a
    /// quarter of it per day, so refusals are coalesced long before they could spend
    /// the quota and lock the principal out with NY009.
    pub fn effective_refusal_limits(&self) -> (f64, f64) {
        let limits = self.limits();
        let (burst, rate) = (limits.refusal_burst_bytes as f64, limits.refusal_bytes_per_second as f64);
        match self.principal_bytes_per_day() {
            Some(quota) => {
                let share = quota as f64 / REFUSAL_QUOTA_SHARE;
                (burst.min(share), rate.min(share / SECONDS_PER_DAY))
            }
            None => (burst, rate),
        }
    }
    /// Names-only warning when explicitly configured flood limits are capped by
    /// [`Self::effective_refusal_limits`]; defaults on small files are capped silently.
    pub fn refusal_limit_warning(&self) -> Option<String> {
        let Self::File { limits, .. } = self else { return None };
        let explicit = limits.principal_bytes_per_day.is_some()
            || limits.refusal_burst_bytes != DEFAULT_REFUSAL_BURST_BYTES
            || limits.refusal_bytes_per_second != DEFAULT_REFUSAL_BYTES_PER_SECOND;
        let (burst, rate) = self.effective_refusal_limits();
        let capped = burst < limits.refusal_burst_bytes as f64 || rate < limits.refusal_bytes_per_second as f64;
        (explicit && capped).then(|| format!(
            "readlog: refusal_burst_bytes {} and refusal_bytes_per_second {} exceed a quarter of principal_bytes_per_day {}; \
             using a burst of {} bytes and {:.3} bytes per second so refusals are coalesced before the quota runs out",
            limits.refusal_burst_bytes, limits.refusal_bytes_per_second, self.principal_bytes_per_day().unwrap_or(0),
            burst.floor(), rate,
        ))
    }
}
/// Default refusal burst, in bytes of refused-statement records per principal.
pub(crate) const DEFAULT_REFUSAL_BURST_BYTES: u64 = 65_536;
/// Default refusal refill rate, in bytes per second per principal.
pub(crate) const DEFAULT_REFUSAL_BYTES_PER_SECOND: u64 = 512;
/// Default period of suppressed-refusal summaries.
pub(crate) const DEFAULT_REFUSAL_SUMMARY_MS: u64 = 60_000;
/// Default minimum age of the newest record in a rotated file before it may be deleted.
pub(crate) const DEFAULT_MIN_RETENTION_S: u64 = 86_400;
/// Read-log flood limits; buckets live with the reloadable read-log wrapper.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(default)]
pub struct ReadLogLimits {
    /// Refused-statement record bytes a principal may write in a burst.
    pub refusal_burst_bytes: u64,
    /// Refused-statement record bytes per second a principal regains.
    pub refusal_bytes_per_second: u64,
    /// Period of suppressed-refusal summaries in milliseconds.
    pub refusal_summary_ms: u64,
    /// Explicit per-principal daily quota over all records; `None` derives it from file size.
    pub principal_bytes_per_day: Option<u64>,
    /// Minimum age in seconds of a rotated file's newest record before deletion; 0 disables.
    pub min_retention_s: u64,
}
impl Default for ReadLogLimits {
    fn default() -> Self {
        Self {
            refusal_burst_bytes: DEFAULT_REFUSAL_BURST_BYTES,
            refusal_bytes_per_second: DEFAULT_REFUSAL_BYTES_PER_SECOND,
            refusal_summary_ms: DEFAULT_REFUSAL_SUMMARY_MS,
            principal_bytes_per_day: None,
            min_retention_s: DEFAULT_MIN_RETENTION_S,
        }
    }
}
/// Service-level defaults resolved with policy file settings.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ServicePolicySettings {
    /// Optional audit destination.
    pub readlog: Option<ReadLogSink>,
    /// Optional maximum schema snapshot age in milliseconds.
    pub snapshot_max_age_ms: Option<u64>,
}
/// Policy.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Policy {
    /// Generated domains retired on this route; their tokens are refused on input.
    #[serde(skip)]
    pub retired_domains: crate::token::RetiredDomains,
    /// Columns released only through a JSON path filter; their treatment stays Masked.
    #[serde(skip)]
    pub json_filters: BTreeMap<ColumnRef, JsonColumnFilter>,
    /// Explicit masked columns whose constraint-related write restriction is waived.
    /// This grants no read or general write permission and is not inherited.
    #[serde(default, skip_serializing_if = "std::collections::BTreeSet::is_empty")]
    pub allow_masked_key_writes: std::collections::BTreeSet<ColumnRef>,
    /// Columns.
    pub columns: BTreeMap<ColumnRef, Treatment>,
    /// Domains.
    pub domains: BTreeMap<DomainName, DomainSettings>,
    /// Maximum permitted schema snapshot age in milliseconds.
    pub snapshot_max_age_ms: u64,
    /// Readlog.
    pub readlog: ReadLogSink,
}
/// Rules and default mode for sanitizing one JSON column.
#[derive(Clone, PartialEq, Eq)]
pub struct JsonColumnFilter {
    /// Path rules in declaration order.
    pub rules: Vec<JsonPathRule>,
    /// Treatment of unlisted members.
    pub mode: crate::json::filter::JsonMode,
}
impl std::fmt::Debug for JsonColumnFilter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mode = match self.mode {
            crate::json::filter::JsonMode::Show => "Show",
            crate::json::filter::JsonMode::Tokenize => "Tokenize",
        };
        f.debug_struct("JsonColumnFilter")
            .field("rules", &self.rules)
            .field("mode", &mode)
            .finish()
    }
}

impl Policy {
    /// Return the required JSON output filter for a column.
    pub fn json_filter(&self, c: &ColumnRef) -> Option<&JsonColumnFilter> {
        self.json_filters.get(c)
    }

    /// Return the treatment of a fully qualified column.
    pub fn treatment(&self, c: &ColumnRef) -> Option<&Treatment> {
        self.columns.get(c)
    }
    /// Whether this explicit masked column accepts constraint-related disclosure.
    pub fn allows_masked_key_writes(&self, c: &ColumnRef) -> bool {
        self.allow_masked_key_writes.contains(c)
            && matches!(self.treatment(c), Some(Treatment::Masked { .. }))
            && self.json_filter(c).is_none()
    }
    /// Return the blind domain of a column, if any.
    pub fn domain_of(&self, c: &ColumnRef) -> Option<&DomainName> {
        match self.treatment(c) {
            Some(Treatment::Blind { domain }) => Some(domain),
            Some(Treatment::Masked { .. }) | Some(Treatment::Show) | None => None,
        }
    }
}

/// Default treatment for columns without an explicit rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteDefault {
    /// Tokenize unlisted columns.
    Tokenize,
    /// Show unlisted columns.
    Show,
}
/// Policy file format generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PolicyVersion {
    /// Original policy format.
    Legacy,
    /// Explicit defaults and JSON path rules.
    V2,
}
/// Columns sharing a linked token domain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinkRule {
    /// Fully qualified linked columns.
    pub fields: Vec<ColumnRef>,
    /// Optional declared domain shared by the fields.
    pub domain: Option<DomainName>,
}
/// Parsed policy together with versioned routing metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PolicyDocument {
    /// Audit destination explicitly declared in the policy file.
    pub file_readlog: Option<ReadLogSink>,
    /// Snapshot age explicitly declared in the policy file.
    pub file_snapshot_max_age_ms: Option<u64>,
    /// Existing column and domain policy.
    pub policy: Policy,
    /// Policy format generation.
    pub version: PolicyVersion,
    /// Treatment of unlisted columns.
    pub route_default: RouteDefault,
    /// Validated JSON path declarations, not yet enforced.
    pub json_paths: Vec<JsonPathRule>,
    /// Linked columns, not yet enforced.
    pub links: Vec<LinkRule>,
}

/// Durable policy revision storage.
pub mod store;
pub use store::{LocalRevisionStore, NewRevision, Owner, PolicyRevision, RevisionKind, RevisionStore, RevisionStoreError, RevisionSummary, WriteOutcome};

/// Value-free policy previews.
pub mod diff;

/// Revision epochs and synchronous release fencing.
pub mod fence;
/// Monotonic serving release gate.
pub mod serving;
/// Per-pod serving confirmation leases.
#[cfg(feature = "kubernetes")]
pub mod kube_serving;
pub use fence::{RevisionFence, ReleaseSlot, column_tightens, tightens};

/// Kubernetes policy revision storage.
#[cfg(feature = "kubernetes")]
pub mod kube_store;

/// Kubernetes Lease election.
#[cfg(feature = "kubernetes")]
pub mod kube_leader;

#[cfg(feature = "kubernetes")]
pub mod kube_activation;
