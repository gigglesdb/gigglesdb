//! Trusted Spanner information-schema query runner.
use super::proxy::{self, AuthInterceptor, Client, SpannerUpstream};
use crate::{
    error::{NyCode, Refusal},
    schema::spanner_gsql::{DdlResult, QueryResult, SqlRunner},
};
use googleapis_tonic_google_spanner_v1::google::spanner::v1::*;
use prost_types::{Value, value::Kind};
use std::{
    sync::{
        Arc,
        atomic::{AtomicU8, Ordering},
    },
    time::Duration,
};
use tonic::{service::interceptor::InterceptedService, transport::Channel};
fn unavailable() -> Refusal {
    Refusal::new(NyCode::SchemaStale, "catalog snapshot unavailable")
}
/// `google.spanner.admin.database.v1.GetDatabaseDdlRequest`, written by hand
/// so the gateway needs no admin client crate.
#[derive(Clone, PartialEq, prost::Message)]
struct GetDatabaseDdlRequest {
    /// `projects/<project>/instances/<instance>/databases/<database>`.
    #[prost(string, tag = "1")]
    database: String,
}
/// `google.spanner.admin.database.v1.GetDatabaseDdlResponse` (statements only).
#[derive(Clone, PartialEq, prost::Message)]
struct GetDatabaseDdlResponse {
    #[prost(string, repeated, tag = "1")]
    statements: Vec<String>,
}
const GET_DATABASE_DDL: &str = "/google.spanner.admin.database.v1.DatabaseAdmin/GetDatabaseDdl";
/// Bounds the optional DDL read, so a slow admin API never delays a snapshot
/// for long; on expiry the snapshot pairs foreign keys without it.
const DDL_TIMEOUT: Duration = Duration::from_secs(3);
const DATA_SCOPE: &str = "https://www.googleapis.com/auth/spanner.data";
const ADMIN_SCOPE: &str = "https://www.googleapis.com/auth/spanner.admin";
/// Last observed result of a needed DDL read, retained across refreshes.
#[derive(Default)]
struct DdlAvailability(AtomicU8);
impl DdlAvailability {
    /// Some(false) warns of an outage, Some(true) reports recovery.
    fn transition(&self, available: bool) -> Option<bool> {
        let next = if available { 1 } else { 2 };
        let previous = self.0.swap(next, Ordering::Relaxed);
        if previous == next || (previous == 0 && available) {
            None
        } else {
            Some(available)
        }
    }
}
/// Executes catalog SQL with gateway credentials and strong read-only transactions.
pub struct CatalogRunner {
    client: Client,
    channel: Channel,
    provider: Option<Arc<dyn gcp_auth::TokenProvider>>,
    database: String,
    ddl_availability: DdlAvailability,
}
impl CatalogRunner {
    /// Connect using the same trusted transport as the proxy.
    pub async fn new(upstream: &SpannerUpstream, database: String) -> Result<Self, Refusal> {
        let (channel, provider) = proxy::connect(upstream).await.map_err(|_| unavailable())?;
        Ok(Self {
            client: spanner_client::SpannerClient::with_interceptor(
                channel.clone(),
                AuthInterceptor::default(),
            ),
            channel,
            provider,
            database,
            ddl_availability: DdlAvailability::default(),
        })
    }
    /// The interceptor carrying a token for `scope` (none for the emulator).
    async fn auth(&self, scope: &str) -> Result<AuthInterceptor, Refusal> {
        let Some(provider) = &self.provider else {
            return Ok(AuthInterceptor::default());
        };
        let token = provider.token(&[scope]).await.map_err(|_| unavailable())?;
        let token = format!("Bearer {}", token.as_str())
            .parse()
            .map_err(|_| unavailable())?;
        Ok(AuthInterceptor { token: Some(token) })
    }
    async fn client(&self) -> Result<Client, Refusal> {
        if self.provider.is_some() {
            Ok(spanner_client::SpannerClient::with_interceptor(
                self.channel.clone(),
                self.auth(DATA_SCOPE).await?,
            ))
        } else {
            Ok(self.client.clone())
        }
    }
    /// One unary `GetDatabaseDdl` call with an admin-scoped token, which needs
    /// `spanner.databases.getDdl` (in roles/spanner.databaseReader).
    async fn read_ddl(&self) -> Result<Vec<String>, Refusal> {
        let service = InterceptedService::new(self.channel.clone(), self.auth(ADMIN_SCOPE).await?);
        let mut grpc = tonic::client::Grpc::new(service);
        grpc.ready().await.map_err(|_| unavailable())?;
        let mut request = tonic::Request::new(GetDatabaseDdlRequest {
            database: self.database.clone(),
        });
        request.set_timeout(DDL_TIMEOUT);
        let codec: tonic::codec::ProstCodec<GetDatabaseDdlRequest, GetDatabaseDdlResponse> =
            Default::default();
        let response = grpc
            .unary(
                request,
                http::uri::PathAndQuery::from_static(GET_DATABASE_DDL),
                codec,
            )
            .await
            .map_err(|_| unavailable())?;
        Ok(response.into_inner().statements)
    }
}
fn cell(value: Value) -> Result<Option<String>, Refusal> {
    match value.kind {
        Some(Kind::StringValue(v)) => Ok(Some(v)),
        Some(Kind::BoolValue(v)) => Ok(Some(v.to_string())),
        Some(Kind::NumberValue(v)) if v.is_finite() => Ok(Some(v.to_string())),
        Some(Kind::NullValue(_)) => Ok(None),
        _ => Err(unavailable()),
    }
}
impl SqlRunner for CatalogRunner {
    fn ddl_status(&self, available: bool, unpaired_keys: usize) {
        match self.ddl_availability.transition(available) {
            Some(false) => eprintln!("spanner: database DDL unavailable; {unpaired_keys} composite foreign key(s) keep the one-domain rule (needs spanner.databases.getDdl and the spanner.admin or cloud-platform OAuth scope)"),
            Some(true) => eprintln!("spanner: database DDL available again"),
            None => {}
        }
    }
    fn ddl(&self) -> DdlResult<'_> {
        Box::pin(async move {
            tokio::time::timeout(DDL_TIMEOUT, self.read_ddl())
                .await
                .map_err(|_| unavailable())?
        })
    }
    fn query<'a>(&'a self, sql: &'a str) -> QueryResult<'a> {
        Box::pin(async move {
            let mut client = self.client().await?;
            let session = client
                .create_session(CreateSessionRequest {
                    database: self.database.clone(),
                    ..Default::default()
                })
                .await
                .map_err(|_| unavailable())?
                .into_inner()
                .name;
            let result = client
                .execute_sql(ExecuteSqlRequest {
                    session: session.clone(),
                    sql: sql.into(),
                    transaction: Some(TransactionSelector {
                        selector: Some(transaction_selector::Selector::SingleUse(
                            TransactionOptions {
                                mode: Some(transaction_options::Mode::ReadOnly(
                                    transaction_options::ReadOnly {
                                        timestamp_bound: Some(
                                            transaction_options::read_only::TimestampBound::Strong(
                                                true,
                                            ),
                                        ),
                                        ..Default::default()
                                    },
                                )),
                                ..Default::default()
                            },
                        )),
                    }),
                    ..Default::default()
                })
                .await;
            // Catalog sessions never become agent sessions and are deleted after each query.
            let deleted = client
                .delete_session(DeleteSessionRequest { name: session })
                .await;
            let result = result.map_err(|_| unavailable())?.into_inner();
            deleted.map_err(|_| unavailable())?;
            result
                .rows
                .into_iter()
                .map(|r| r.values.into_iter().map(cell).collect())
                .collect()
        })
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ddl_availability_reports_only_outages_and_recoveries() {
        let state = DdlAvailability::default();
        assert_eq!(state.transition(false), Some(false));
        assert_eq!(state.transition(false), None);
        assert_eq!(state.transition(true), Some(true));
        assert_eq!(state.transition(true), None);
        assert_eq!(state.transition(false), Some(false));
        let state = DdlAvailability::default();
        assert_eq!(state.transition(true), None);
        assert_eq!(state.transition(false), Some(false));
    }
    #[test]
    fn cells_are_text_or_null_and_composites_fail_closed() {
        for (kind, expected) in [
            (Kind::StringValue("x".into()), Some("x")),
            (Kind::BoolValue(true), Some("true")),
            (Kind::NumberValue(12.5), Some("12.5")),
            (Kind::NullValue(0), None),
        ] {
            assert_eq!(
                cell(Value { kind: Some(kind) }).unwrap().as_deref(),
                expected
            );
        }
        for kind in [
            Kind::ListValue(Default::default()),
            Kind::StructValue(Default::default()),
            Kind::NumberValue(f64::NAN),
        ] {
            assert_eq!(
                cell(Value { kind: Some(kind) }).unwrap_err().code,
                NyCode::SchemaStale
            );
        }
        assert!(cell(Value::default()).is_err());
    }
}
