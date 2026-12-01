//! Shared, reloadable gateway state and data-free counters.
use super::upstream::UpstreamConfig;
use crate::{
    dialect::pg::DiscoveryPgLowering,
    error::{NyCode, Refusal},
    policy::Policy,
    readlog::ReadLog,
    schema::Snapshot,
    token::{StandardCodec, keys::RootKey},
};
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicU64, Ordering},
    },
};
/// Counters shared by all gateway connections.
#[derive(Default)]
pub struct Metrics {
    /// Total accepted connections.
    pub connections: AtomicU64,
    /// Statements accepted by policy.
    pub statements_allowed: AtomicU64,
    /// Refusals indexed in NyCode::ALL order.
    pub statements_refused: [AtomicU64; NyCode::ALL.len()],
    /// Bytes read and written on agent transports.
    pub bytes: AtomicU64,
}
/// Plain counter values suitable for monitoring.
pub struct MetricsSnapshot {
    /// Total accepted connections.
    pub connections: u64,
    /// Total allowed statements.
    pub statements_allowed: u64,
    /// Refusals indexed in NyCode::ALL order.
    pub statements_refused: [u64; NyCode::ALL.len()],
    /// Total agent bytes.
    pub bytes: u64,
}
impl Metrics {
    /// Read counters without locking or exposing client data.
    pub fn snapshot(&self) -> MetricsSnapshot {
        MetricsSnapshot {
            connections: self.connections.load(Ordering::Relaxed),
            statements_allowed: self.statements_allowed.load(Ordering::Relaxed),
            statements_refused: std::array::from_fn(|i| {
                self.statements_refused[i].load(Ordering::Relaxed)
            }),
            bytes: self.bytes.load(Ordering::Relaxed),
        }
    }
    pub(crate) fn refused(&self, code: NyCode) {
        if let Some(i) = NyCode::ALL.iter().position(|c| *c == code) {
            self.statements_refused[i].fetch_add(1, Ordering::Relaxed);
        }
    }
}
type CancelMap = HashMap<(i32, [u8; 4]), (i32, Vec<u8>)>;

/// Shared TLS configuration captured afresh for each handshake.
pub type ReloadableTls = Arc<RwLock<Option<Arc<rustls::ServerConfig>>>>;

/// A consistently captured policy, policy revision and schema snapshot.
pub type PolicyAndSnapshot = (Arc<Policy>, Option<String>, Arc<Snapshot>);

/// Gateway resources and configuration shared by sessions.
pub struct GatewayContext {
    /// Shared policy revision release fence.
    pub fence: Arc<crate::policy::RevisionFence>,
    /// Optional per-pod serving deadline.
    pub serving_gate: Option<Arc<crate::policy::serving::ServingGate>>,
    /// Shared durable session authority.
    pub authority: Arc<crate::state::authority::Authority>,
    /// Optional leader-backed serving cache.
    #[cfg(feature = "kubernetes")]
    pub peer_state: Option<Arc<crate::state::peer::PeerStateCache>>,
    /// Shared live connection registry.
    pub registry: crate::state::runtime::Registry,
    /// Validated route identifier.
    pub route: crate::state::model::RouteId,
    /// Reloadable policy.
    pub policy: RwLock<Arc<Policy>>,
    /// Revision of the currently installed policy.
    pub policy_revision: RwLock<Option<String>>,
    /// Reloadable schema snapshot.
    pub snapshot: RwLock<Arc<Snapshot>>,
    /// Root token encryption key.
    pub root_key: RootKey,
    /// Mandatory audit sink.
    pub readlog: Box<dyn ReadLog>,
    /// Upstream connection settings.
    pub upstream: UpstreamConfig,
    /// SQL lowering implementation.
    pub lowering: DiscoveryPgLowering,
    /// Token codec.
    pub codec: StandardCodec,
    /// Millisecond Unix clock.
    pub clock: Arc<dyn Fn() -> u64 + Send + Sync>,
    /// Random downstream cancellation keys mapped to upstream keys.
    pub cancel_map: Mutex<CancelMap>,
    /// Data-free monitoring counters.
    pub metrics: Metrics,
    /// Optional downstream TLS configuration.
    pub tls: ReloadableTls,
    /// Whether unencrypted agent connections are permitted.
    pub allow_plaintext: bool,
}

impl GatewayContext {
    /// Select the peer cache in cluster mode, otherwise the unchanged local authority.
    pub fn serving_state(&self) -> &dyn crate::state::serving_state::ServingState {
        #[cfg(feature = "kubernetes")]
        if let Some(cache) = &self.peer_state { return cache.as_ref(); }
        self.authority.as_ref()
    }
}

impl GatewayContext {
    /// Capture policy, revision and catalog under the publication lock order.
    pub fn policy_and_snapshot(&self) -> Result<PolicyAndSnapshot, Refusal> {
        let policy = self.policy.read().map_err(|_| {
            Refusal::new(NyCode::ProtocolNotAllowed, "policy unavailable")
        })?;
        let revision = self.policy_revision.read().map_err(|_| {
            Refusal::new(NyCode::ProtocolNotAllowed, "policy unavailable")
        })?;
        let snapshot = self.snapshot.read().map_err(|_| {
            Refusal::new(NyCode::ProtocolNotAllowed, "snapshot unavailable")
        })?;
        Ok((policy.clone(), revision.clone(), snapshot.clone()))
    }
    /// Capture the policy and its revision in one consistent read.
    pub fn policy_snapshot(&self) -> Result<(Arc<Policy>, Option<String>), Refusal> {
        // Lock order: policy guard, then revision; writers retain the policy write guard.
        let policy = self.policy.read().map_err(|_| {
            Refusal::new(NyCode::ProtocolNotAllowed, "policy unavailable")
        })?;
        let revision = self.policy_revision.read().map_err(|_| {
            Refusal::new(NyCode::ProtocolNotAllowed, "policy unavailable")
        })?;
        Ok((policy.clone(), revision.clone()))
    }
}
