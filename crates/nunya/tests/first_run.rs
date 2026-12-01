//! First-start behavior with an in-process Spanner catalog endpoint.
use crate::common::{NativeUpstream, ServeHarness, ServeResult};
use googleapis_tonic_google_spanner_v1::google::spanner::v1::{
    BatchWriteResponse, CreateSessionRequest, DeleteSessionRequest, ExecuteSqlRequest,
    PartialResultSet, ResultSet, Session,
};
use nunya::{
    mgmt::client::{Credentials, MgmtClient},
    policy::{RouteDefault, file::parse_policy_document},
    spanner::server::{SpannerServer, SpannerService},
    state::{model::PrincipalKind, schema::STORE_FILE},
    token::SessionId,
};
use std::{
    fs,
    net::{SocketAddr, TcpListener},
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    time::Duration,
};
use tonic::{Request, Response, Status};
use zeroize::Zeroizing;

const DATABASE: &str = "projects/p/instances/i/databases/d";
const MINIMAL_CONFIG: &str =
    "[spanner_native]\nroute_id = \"data\"\ndatabase = \"projects/p/instances/i/databases/d\"\n";

/// An in-process catalog: empty, or a generic schema with generated columns.
#[derive(Clone, Copy)]
enum Catalog {
    Empty,
    /// `coupons.code_lower = LOWER(code)`, `events.kind = JSON_VALUE(payload, '$.kind')`
    /// and `people.full_name = CONCAT(first_name, ' ', last_name)`.
    Generated,
    /// The generated schema plus a change stream that copies `coupons`.
    GeneratedWithStream,
}

impl Catalog {
    fn rows(self, sql: &str) -> Vec<Vec<Option<&'static str>>> {
        if matches!(self, Self::Empty) {
            return vec![];
        }
        let columns: [(&str, &str, &str, &str, Option<&str>); 10] = [
            ("coupons", "id", "1", "INT64", None),
            ("coupons", "code", "2", "STRING(MAX)", None),
            ("coupons", "code_lower", "3", "STRING(MAX)", Some("LOWER(code)")),
            ("events", "id", "1", "INT64", None),
            ("events", "payload", "2", "JSON", None),
            ("events", "kind", "3", "STRING(MAX)", Some("JSON_VALUE(payload, '$.kind')")),
            ("people", "id", "1", "INT64", None),
            ("people", "first_name", "2", "STRING(MAX)", None),
            ("people", "last_name", "3", "STRING(MAX)", None),
            ("people", "full_name", "4", "STRING(MAX)", Some("CONCAT(first_name, ' ', last_name)")),
        ];
        if sql.contains("INFORMATION_SCHEMA.TABLES") {
            ["coupons", "events", "people"]
                .map(|t| vec![Some(""), Some(t), Some("BASE TABLE")])
                .into()
        } else if sql.contains("INFORMATION_SCHEMA.COLUMNS") {
            columns
                .iter()
                .map(|(table, column, position, ty, expression)| {
                    let generated = if expression.is_some() { "ALWAYS" } else { "NEVER" };
                    vec![Some(""), Some(*table), Some(*column), Some(*position), Some("YES"),
                        Some(*ty), Some(generated), *expression, None]
                })
                .collect()
        } else if sql.contains("INDEX_TYPE = 'PRIMARY_KEY'") {
            ["coupons", "events", "people"]
                .map(|t| vec![Some(""), Some(t), Some("id"), Some("1")])
                .into()
        } else if sql.contains("CHANGE_STREAM_TABLES") && matches!(self, Self::GeneratedWithStream) {
            vec![vec![Some("copies"), Some(""), Some("coupons")]]
        } else {
            vec![]
        }
    }
}

#[tonic::async_trait]
impl SpannerService for Catalog {
    type ExecuteStreamingSqlStream = futures::stream::Empty<Result<PartialResultSet, Status>>;
    type StreamingReadStream = Self::ExecuteStreamingSqlStream;
    type BatchWriteStream = futures::stream::Empty<Result<BatchWriteResponse, Status>>;

    async fn create_session(
        &self,
        request: Request<CreateSessionRequest>,
    ) -> Result<Response<Session>, Status> {
        Ok(Response::new(Session {
            name: format!("{}/sessions/catalog", request.into_inner().database),
            ..Default::default()
        }))
    }

    async fn execute_sql(
        &self,
        request: Request<ExecuteSqlRequest>,
    ) -> Result<Response<ResultSet>, Status> {
        let rows = self
            .rows(&request.into_inner().sql)
            .into_iter()
            .map(|row| prost_types::ListValue {
                values: row
                    .into_iter()
                    .map(|cell| prost_types::Value {
                        kind: Some(match cell {
                            Some(text) => prost_types::value::Kind::StringValue(text.into()),
                            None => prost_types::value::Kind::NullValue(0),
                        }),
                    })
                    .collect(),
            })
            .collect();
        Ok(Response::new(ResultSet { rows, ..Default::default() }))
    }

    async fn delete_session(
        &self,
        _request: Request<DeleteSessionRequest>,
    ) -> Result<Response<()>, Status> {
        Ok(Response::new(()))
    }
}

struct CatalogServer(tokio::task::JoinHandle<()>);

impl CatalogServer {
    async fn start() -> ServeResult<(Self, String)> {
        Self::serve(Catalog::Empty).await
    }

    async fn serve(catalog: Catalog) -> ServeResult<(Self, String)> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        let incoming = futures::stream::unfold(listener, |listener| async move {
            let result = listener.accept().await.map(|(socket, _)| socket);
            Some((result, listener))
        });
        let task = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(SpannerServer::new(catalog))
                .serve_with_incoming(incoming)
                .await
                .unwrap();
        });
        Ok((Self(task), endpoint))
    }
}

impl Drop for CatalogServer {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct TestDir(PathBuf);

impl TestDir {
    fn new() -> ServeResult<Self> {
        let path = std::env::temp_dir().join(format!("nf7-{}", SessionId::random().to_hex()));
        fs::create_dir(&path)?;
        Ok(Self(path))
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct Server(Option<Child>);

impl Server {
    fn start(config: &Path) -> ServeResult<Self> {
        Self::spawn(nunya(config, &["serve"]))
    }

    fn spawn(mut command: Command) -> ServeResult<Self> {
        let child = command
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        Ok(Self(Some(child)))
    }

    fn child(&mut self) -> &mut Child {
        self.0.as_mut().unwrap()
    }

    fn finish(mut self) -> ServeResult<Output> {
        if self.child().try_wait()?.is_none() {
            self.child().kill()?;
        }
        Ok(self.0.take().unwrap().wait_with_output()?)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn nunya(config: &Path, command: &[&str]) -> Command {
    let mut process = Command::new(env!("CARGO_BIN_EXE_nunya"));
    process
        .args(command)
        .arg("--config")
        .arg(config)
        .env_remove("NUNYA_ROOT_KEY");
    process
}

fn operator_client(address: SocketAddr, secret: &str) -> ServeResult<MgmtClient> {
    Ok(MgmtClient::new(
        format!("http://{address}").parse()?,
        None,
        Credentials::Bearer {
            name: "operator".into(),
            secret: Zeroizing::new(secret.into()),
        },
    )?)
}

fn local_cli(dir: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_nunya"));
    command
        .current_dir(dir)
        .env("NUNYA_HOME", dir.join("helper"))
        .env_remove("NUNYA_CONFIG")
        .env_remove("NUNYA_SERVER")
        .env_remove("NUNYA_PRINCIPAL")
        .env_remove("NUNYA_PRINCIPAL_SECRET")
        .env_remove("NUNYA_CA_FILE");
    command
}

fn cli_success(command: &mut Command) -> ServeResult<Output> {
    let output = command.output()?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(output)
}

fn cli_failure(command: &mut Command, diagnostic: &str) -> ServeResult<()> {
    let output = command.output()?;
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    let error = String::from_utf8(output.stderr)?;
    assert!(error.contains(diagnostic), "{error}");
    if !diagnostic.starts_with("session context not found") {
        assert!(!error.contains("session context not found"));
    }
    Ok(())
}

#[test]
fn cli_missing_context_is_actionable() -> ServeResult<()> {
    let dir = TestDir::new()?;
    cli_failure(
        local_cli(&dir.0).args(["session", "revoke", "--context", "never-acquired"]),
        "session context not found; check --context and NUNYA_HOME, or run nunya session acquire first",
    )?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_explicit_root_key_diagnostics_and_generation() -> ServeResult<()> {
    let (_catalog, endpoint) = CatalogServer::start().await?;
    let dir = TestDir::new()?;
    let config = dir.0.join("nunya.toml");
    fs::write(
        &config,
        format!("root_key_file='configured.key'\n{MINIMAL_CONFIG}emulator_endpoint='{endpoint}'\n"),
    )?;
    let configured = dir.0.join("configured.key");
    for command in [&["policy", "check"][..], &["serve"][..]] {
        cli_failure(
            nunya(&config, command).env("NUNYA_ROOT_KEY", "72".repeat(32)),
            "root_key_file: configured file is missing; restore the existing root key, or for a new deployment run nunya key generate and save its output to the configured file",
        )?;
        assert!(!configured.exists());
        assert!(!dir.0.join("state").exists());
    }
    fs::create_dir(&configured)?;
    cli_failure(
        &mut nunya(&config, &["policy", "check"]),
        "root key: missing, unreadable or invalid credential",
    )?;
    fs::remove_dir(&configured)?;
    fs::write(&configured, "invalid-private-key-marker")?;
    let output = nunya(&config, &["policy", "check"]).output()?;
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    assert_eq!(String::from_utf8(output.stderr)?.trim(), "root key: missing, unreadable or invalid credential");
    assert_eq!(fs::read(&configured)?, b"invalid-private-key-marker");

    let generated = cli_success(local_cli(&dir.0).args(["key", "generate"]))?;
    assert!(generated.stderr.is_empty());
    assert_eq!(generated.stdout.len(), 65);
    assert_eq!(generated.stdout[64], b'\n');
    assert!(generated.stdout[..64].iter().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(byte)));
    fs::write(&configured, generated.stdout)?;
    let checked = cli_success(&mut nunya(&config, &["policy", "check"]))?;
    assert_eq!(checked.stdout, b"policy OK\n");
    assert!(checked.stderr.is_empty());
    assert!(!dir.0.join("state").exists());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_revocation_and_notice_streams() -> ServeResult<()> {
    use nunya::cli::session::HelperStore;

    let (_catalog, endpoint) = CatalogServer::start().await?;
    let dir = TestDir::new()?;
    let config = dir.0.join("nunya.toml");
    let ports = (0..3)
        .map(|_| TcpListener::bind("127.0.0.1:0"))
        .collect::<Result<Vec<_>, _>>()?;
    let (management, admin, native) = (
        ports[0].local_addr()?, ports[1].local_addr()?, ports[2].local_addr()?,
    );
    fs::write(&config, format!(
        "admin_listen='{admin}'\n[management]\nlisten='{management}'\n{MINIMAL_CONFIG}listen='{native}'\nemulator_endpoint='{endpoint}'\n"
    ))?;
    drop(ports);
    let mut server = Server::start(&config)?;
    ready(&mut server, native).await?;
    let secret_path = dir.0.join("state/operator.secret");
    let operator_secret = fs::read_to_string(&secret_path)?;
    let operator = operator_client(management, operator_secret.trim())?;

    let created = cli_success(local_cli(&dir.0).args([
        "principal", "create", "cli-agent", "--kind", "agent", "--generate-secret",
    ]))?;
    let data = String::from_utf8(created.stdout)?;
    let lines: Vec<_> = data.lines().collect();
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0].len(), 32);
    assert_eq!(lines[1].len(), 64);
    assert_eq!(String::from_utf8(created.stderr)?.trim(), "Save this secret now; it cannot be shown again.");
    let agent_secret = lines[1].to_owned();
    let credential = cli_success(local_cli(&dir.0).args([
        "principal", "credential", "add", "cli-agent", "--generate-secret",
    ]))?;
    assert_eq!(String::from_utf8(credential.stdout)?.lines().count(), 2);
    assert_eq!(String::from_utf8(credential.stderr)?.trim(), "Save this secret now; it cannot be shown again.");

    cli_success(local_cli(&dir.0).args([
        "principal", "grant", "operator", "--route", "data=read-only",
    ]))?;
    let acquire = cli_success(local_cli(&dir.0).args([
        "session", "acquire", "--context", "to-revoke", "--route", "data",
    ]))?;
    assert!(acquire.stderr.is_empty());
    let store = HelperStore::at(dir.0.join("helper"));
    let context = store.get("to-revoke")?;
    let helper = |verb| {
        let mut command = local_cli(&dir.0);
        command.args(["session", verb, "--context", "to-revoke", "--principal-secret-file"])
            .arg(&secret_path);
        command
    };
    let renewed = cli_success(helper("renew").arg("--rotate"))?;
    assert!(!String::from_utf8(renewed.stdout)?.contains("previous secret"));
    assert_eq!(String::from_utf8(renewed.stderr)?.trim(), "The previous secret keeps working until the session expires.");
    for format in ["sh", "powershell"] {
        let env = cli_success(helper("env").args(["--format", format]))?;
        assert!(env.stderr.is_empty());
        let data = String::from_utf8(env.stdout)?;
        let prefix = if format == "sh" { "export NUNYA_SPANNER_" } else { "$env:NUNYA_SPANNER_" };
        assert_eq!(data.lines().count(), 3);
        assert!(data.lines().all(|line| line.starts_with(prefix)));
    }
    let shown = cli_success(&mut helper("show"))?;
    assert!(shown.stderr.is_empty());
    let shown = String::from_utf8(shown.stdout)?;
    let connect = shown.lines().find_map(|line| line.strip_prefix("connect: ")).unwrap();
    let _: serde_json::Value = serde_json::from_str(connect)?;

    let wrong_secret = dir.0.join("wrong.secret");
    fs::write(&wrong_secret, "wrong-private-secret")?;
    cli_failure(
        local_cli(&dir.0).args(["session", "revoke", "--context", "to-revoke", "--principal-secret-file"])
            .arg(&wrong_secret),
        "management API 401:",
    )?;
    assert!(store.get("to-revoke").is_ok());

    let mut foreign = context.clone();
    foreign.principal = Some("cli-agent".into());
    store.put(&foreign)?;
    let forbidden = local_cli(&dir.0).env("NUNYA_PRINCIPAL_SECRET", &agent_secret)
        .args(["session", "revoke", "--context", "to-revoke"]).output()?;
    assert_eq!(forbidden.status.code(), Some(1));
    assert!(forbidden.stdout.is_empty());
    // The real API conceals a foreign session with 404, rather than disclosing ownership.
    assert!(String::from_utf8(forbidden.stderr)?.contains("management API 404:"));
    assert!(store.get("to-revoke").is_ok());
    store.put(&context)?;

    let mut unknown = context.clone();
    unknown.session_id = "ff".repeat(16);
    store.put(&unknown)?;
    cli_failure(&mut helper("revoke"), "management API 404:")?;
    assert!(store.get("to-revoke").is_ok());
    store.put(&context)?;

    // A management service or gateway can refuse the operation with 403.
    // Preserve that response instead of treating it as a missing local context.
    let refusal = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let mut refused_context = context.clone();
    refused_context.server = format!("http://{}", refusal.local_addr()?);
    store.put(&refused_context)?;
    let refusal = tokio::spawn(async move {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (mut socket, _) = refusal.accept().await.unwrap();
        let mut bytes = [0; 4096];
        let _ = socket.read(&mut bytes).await.unwrap();
        let body = r#"{"error":"forbidden"}"#;
        socket.write_all(format!(
            "HTTP/1.1 403 Forbidden\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()
        ).as_bytes()).await.unwrap();
    });
    cli_failure(&mut helper("revoke"), "management API 403: forbidden")?;
    refusal.await?;
    assert!(store.get("to-revoke").is_ok());
    store.put(&context)?;

    operator.revoke(&context.session_id).await?;
    let revoked = cli_success(&mut helper("revoke"))?;
    assert_eq!(revoked.stdout, b"session revoked\n");
    assert!(revoked.stderr.is_empty());
    assert!(store.get("to-revoke").is_err());
    cli_failure(&mut helper("revoke"), "session context not found; check --context")?;

    cli_success(local_cli(&dir.0).args([
        "session", "acquire", "--context", "to-revoke", "--route", "data",
    ]))?;
    let current = store.get("to-revoke")?;
    let revoked = cli_success(&mut helper("revoke"))?;
    assert_eq!(revoked.stdout, b"session revoked\n");
    assert!(revoked.stderr.is_empty());
    assert_eq!(operator.session(&current.session_id).await?.state, nunya::state::model::SessionState::Revoked);

    cli_success(local_cli(&dir.0).args([
        "session", "acquire", "--context", "to-revoke", "--route", "data",
    ]))?;
    let _ = server.finish()?;
    cli_failure(&mut helper("revoke"), "management transport unavailable")?;
    assert!(store.get("to-revoke").is_ok());
    Ok(())
}

async fn ready(server: &mut Server, native: SocketAddr) -> ServeResult<()> {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(status) = server.child().try_wait()? {
                let output = server.0.take().unwrap().wait_with_output()?;
                let stderr = String::from_utf8_lossy(&output.stderr);
                return Err(format!("serve exited during startup: {status}: {stderr}").into());
            }
            if tokio::net::TcpStream::connect(native).await.is_ok() {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await?
}

fn listing(path: &Path) -> ServeResult<Vec<PathBuf>> {
    let mut entries = fs::read_dir(path)?
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<Result<Vec<_>, _>>()?;
    entries.sort();
    Ok(entries)
}

#[tokio::test]
async fn first_start_persists_credentials_policy_and_principals() -> ServeResult<()> {
    let (_catalog, endpoint) = CatalogServer::start().await?;
    let dir = TestDir::new()?;
    let config = dir.0.join("nunya.toml");
    let ports = (0..3)
        .map(|_| TcpListener::bind("127.0.0.1:0"))
        .collect::<Result<Vec<_>, _>>()?;
    let (management, admin, native) = (
        ports[0].local_addr()?,
        ports[1].local_addr()?,
        ports[2].local_addr()?,
    );
    fs::write(
        &config,
        format!(
            "admin_listen = '{admin}'\n[management]\nlisten = '{management}'\n{MINIMAL_CONFIG}listen = '{native}'\nemulator_endpoint = '{endpoint}'\n"
        ),
    )?;
    drop(ports);
    let state = dir.0.join("state");
    let key_path = state.join("root.key");
    let secret_path = state.join("operator.secret");
    let policy_path = dir.0.join("policy.toml");
    assert!(!state.exists());

    let mut server = Server::start(&config)?;
    ready(&mut server, native).await?;
    let key = fs::read_to_string(&key_path)?;
    let secret = fs::read_to_string(&secret_path)?;
    for line in [&key, &secret] {
        assert_eq!(line.len(), 65);
        assert!(line.ends_with('\n'));
        assert!(line[..64].bytes().all(|byte| byte.is_ascii_hexdigit()));
    }
    let policy = fs::read_to_string(&policy_path)?;
    let document = parse_policy_document(&policy).unwrap();
    assert_eq!(document.route_default, RouteDefault::Tokenize);
    assert!(document.policy.columns.is_empty());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(fs::metadata(&state)?.permissions().mode() & 0o777, 0o700);
        for path in [&key_path, &secret_path] {
            assert_eq!(fs::metadata(path)?.permissions().mode() & 0o777, 0o600);
        }
    }

    let operator = operator_client(management, secret.trim_end())?;
    let principals = operator.principals().await?;
    assert_eq!(principals.len(), 1);
    assert_eq!(principals[0].name, "operator");
    assert!(principals[0].administrator);
    assert_eq!(
        operator
            .principal(&principals[0].id)
            .await?
            .credentials
            .len(),
        1
    );
    let persisted = operator
        .create_principal("existing", PrincipalKind::Person, false, None)
        .await?;
    cli_success(local_cli(&dir.0).args(["connections", "list"]))?;
    cli_success(local_cli(&dir.0).args([
        "principal", "grant", "operator", "--route", "data=read-only",
    ]))?;
    cli_success(local_cli(&dir.0).args([
        "session", "acquire", "--context", "bootstrap", "--route", "data",
    ]))?;
    let output = local_cli(&dir.0)
        .args(["session", "acquire", "--context", "bootstrap", "--route", "data"])
        .output()?;
    assert!(!output.status.success());
    assert!(String::from_utf8(output.stderr)?.contains("principal secret missing"));
    cli_success(
        local_cli(&dir.0)
            .args(["session", "acquire", "--context", "bootstrap", "--principal-secret-file"])
            .arg(&secret_path),
    )?;
    cli_success(local_cli(&dir.0).args([
        "principal", "create", "reporting-agent", "--kind", "agent", "--generate-secret",
        "--secret-out", "principal.secret",
    ]))?;
    cli_success(local_cli(&dir.0).args([
        "principal", "grant", "reporting-agent", "--route", "data=read-only",
    ]))?;
    cli_success(local_cli(&dir.0).args([
        "session", "acquire", "--principal", "reporting-agent", "--principal-secret-file",
        "principal.secret", "--route", "data", "--ttl", "1h", "--label", "reporting",
    ]))?;
    for verb in ["env", "show"] {
        cli_success(local_cli(&dir.0).args(["session", verb]))?;
    }
    for prefix in [&["exec"][..], &["session", "exec"][..]] {
        let run = |opts: &[&str]| {
            local_cli(&dir.0)
                .args(prefix)
                .args(opts)
                .args(["--", env!("CARGO_BIN_EXE_nunya"), "--help"])
                .output()
        };
        for opts in [
            &[][..],
            &["--route", "data", "--mode", "read-only", "--ttl", "60m", "--label", "reporting"],
        ] {
            let output = run(opts)?;
            let error = String::from_utf8(output.stderr)?;
            assert!(output.status.success(), "{error}");
            assert!(error.contains("session not revalidated"));
            assert!(String::from_utf8(output.stdout)?.contains("Usage:"));
        }
        for (flag, value) in [
            ("--route", "postgres"),
            ("--mode", "read-write"),
            ("--ttl", "2h"),
            ("--label", "other"),
        ] {
            let output = run(&[flag, value])?;
            assert!(!output.status.success());
            assert!(output.stdout.is_empty());
            assert!(String::from_utf8(output.stderr)?.contains(&format!(
                "cannot reuse stored session with {flag}: the stored value differs or is unknown, and the principal secret is missing"
            )));
        }
    }
    let output = server.finish()?;
    let logs = [output.stdout, output.stderr].concat();
    let logs = String::from_utf8_lossy(&logs);
    for path in [&key_path, &secret_path, &policy_path] {
        assert!(logs.contains(path.to_str().unwrap()));
    }
    assert!(!logs.contains(key.trim_end()));
    assert!(!logs.contains(secret.trim_end()));

    let mut restarted = Server::start(&config)?;
    ready(&mut restarted, native).await?;
    assert_eq!(fs::read_to_string(&key_path)?, key);
    assert_eq!(fs::read_to_string(&secret_path)?, secret);
    assert_eq!(fs::read_to_string(&policy_path)?, policy);
    assert_eq!(operator.principal(&persisted.id).await?.name, "existing");
    restarted.finish()?;

    fs::remove_file(&secret_path)?;
    let mut restarted = Server::start(&config)?;
    ready(&mut restarted, native).await?;
    assert!(!secret_path.exists());
    assert_eq!(operator.principal(&persisted.id).await?.name, "existing");
    restarted.finish()?;

    fs::remove_file(&key_path)?;
    assert!(state.join(STORE_FILE).is_file());
    let before = (listing(&dir.0)?, listing(&state)?);
    let mut refused = Server::start(&config)?;
    tokio::time::timeout(Duration::from_secs(10), async {
        while refused.child().try_wait()?.is_none() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Ok::<(), std::io::Error>(())
    })
    .await??;
    let output = refused.finish()?;
    assert!(!output.status.success());
    let error = String::from_utf8(output.stderr)?;
    assert!(error.contains(&format!(
        "root key file {} is missing but state in {} already exists; restore the key or set NUNYA_ROOT_KEY / root_key_file",
        key_path.display(), state.display(),
    )));
    assert_eq!((listing(&dir.0)?, listing(&state)?), before);
    Ok(())
}

#[tokio::test]
async fn interrupted_bootstrap_recovers_secret_and_cli_honors_connection_precedence() -> ServeResult<()> {
    let (_catalog, endpoint) = CatalogServer::start().await?;
    let dir = TestDir::new()?;
    let config = dir.0.join("nunya.toml");
    let invalid_config = dir.0.join("invalid.toml");
    fs::write(&invalid_config, "[invalid")?;
    let ports = (0..3)
        .map(|_| TcpListener::bind("127.0.0.1:0"))
        .collect::<Result<Vec<_>, _>>()?;
    let (management, admin, native) = (
        ports[0].local_addr()?,
        ports[1].local_addr()?,
        ports[2].local_addr()?,
    );
    fs::write(
        &config,
        format!(
            "admin_listen = '{admin}'\n[management]\nlisten = '{management}'\n{MINIMAL_CONFIG}listen = '{native}'\n"
        ),
    )?;
    drop(ports);
    let state = dir.0.join("state");
    fs::create_dir(&state)?;
    let secret_path = state.join("operator.secret");
    let secret = "recovered-operator-password";
    let original = format!("{secret}\r\n");
    fs::write(&secret_path, &original)?;
    let mut command = nunya(&config, &["serve"]);
    command.env("SPANNER_EMULATOR_HOST", endpoint.strip_prefix("http://").unwrap());
    let mut server = Server::spawn(command)?;
    ready(&mut server, native).await?;
    let operator = operator_client(management, secret)?;
    assert!(operator.principals().await?[0].administrator);
    assert_eq!(fs::read_to_string(&secret_path)?, original);

    // The environment config wins even when the working directory contains invalid TOML.
    let elsewhere = dir.0.join("elsewhere");
    fs::create_dir(&elsewhere)?;
    fs::copy(&invalid_config, elsewhere.join("nunya.toml"))?;
    cli_success(
        local_cli(&elsewhere)
            .env("NUNYA_CONFIG", &config)
            .args(["principal", "list"]),
    )?;
    cli_success(
        local_cli(&elsewhere)
            .env("NUNYA_CONFIG", &invalid_config)
            .args(["principal", "list", "--config"])
            .arg(&config),
    )?;
    let server_url = format!("http://{management}");
    let different_server = "http://127.0.0.1:1";
    for explicit in [true, false] {
        let mut command = local_cli(&dir.0);
        command.args(["principal", "list"]);
        if explicit {
            command.args(["--server", different_server]);
        } else {
            command.env("NUNYA_SERVER", different_server);
        }
        let output = command.output()?;
        assert!(!output.status.success());
        assert_eq!(
            String::from_utf8(output.stderr)?.trim(),
            "principal name missing: pass --principal or set NUNYA_PRINCIPAL",
        );
    }
    let env_command = || {
        let mut command = local_cli(&dir.0);
        command
            .args(["principal", "list"])
            .env("NUNYA_SERVER", &server_url)
            .env("NUNYA_PRINCIPAL", "operator")
            .env("NUNYA_PRINCIPAL_SECRET", secret);
        command
    };
    let env_override = env_command().env("NUNYA_SERVER", "bad-server").output()?;
    assert!(!env_override.status.success());
    assert!(String::from_utf8(env_override.stderr)?.contains("invalid --server URL"));
    let env_override = env_command().env("NUNYA_PRINCIPAL", "bad-principal").output()?;
    assert!(!env_override.status.success());
    let env_override = env_command().env("NUNYA_PRINCIPAL_SECRET", "bad-secret").output()?;
    assert!(!env_override.status.success());
    cli_success(env_command().env("NUNYA_CONFIG", &invalid_config))?;
    cli_success(
        env_command()
            .env("NUNYA_CONFIG", &invalid_config)
            .env("NUNYA_SERVER", "bad-server")
            .env("NUNYA_PRINCIPAL", "bad-principal")
            .env("NUNYA_PRINCIPAL_SECRET", "bad-secret")
            .args(["--server", &server_url, "--principal", "operator", "--principal-secret-file"])
            .arg(&secret_path),
    )?;

    let output = server.finish()?;
    let logs = String::from_utf8(output.stderr)?;
    assert!(logs.contains(&format!(
        "created administrator operator from existing secret in {}", secret_path.display()
    )));
    assert!(logs.contains(&format!("using Spanner emulator at {endpoint} from SPANNER_EMULATOR_HOST")));
    assert!(!logs.contains(secret));
    Ok(())
}

#[tokio::test]
async fn configured_admin_and_explicit_key_skip_local_credentials() -> ServeResult<()> {
    let (_catalog, endpoint) = CatalogServer::start().await?;
    let mut harness = ServeHarness::new(
        "[readlog]\nsink = 'stdout'\n",
        None,
        None,
        Some(NativeUpstream {
            database: DATABASE,
            emulator_endpoint: &endpoint,
        }),
        "",
    )?;
    harness.start().await?;
    assert!(!harness.state_dir().join("root.key").exists());
    assert!(!harness.state_dir().join("operator.secret").exists());
    assert!(harness.admin().principals().await?.is_empty());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn policy_check_validates_default_without_writing() -> ServeResult<()> {
    let (_catalog, endpoint) = CatalogServer::start().await?;
    let host = endpoint.strip_prefix("http://").unwrap().to_owned();
    let dir = TestDir::new()?;
    let config = dir.0.join("nunya.toml");
    fs::write(&config, MINIMAL_CONFIG)?;
    let before = listing(&dir.0)?;
    let with_catalog = |config: &Path, command: &[&str]| {
        let mut command = nunya(config, command);
        command.env("SPANNER_EMULATOR_HOST", &host);
        command
    };
    let output = with_catalog(&config, &["policy", "check"]).output()?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&output.stdout).trim(), "policy OK");
    assert_eq!(listing(&dir.0)?, before);

    // The built-in default policy is checked against the catalog like any other.
    let output = nunya(&config, &["policy", "check"])
        .env("SPANNER_EMULATOR_HOST", "invalid")
        .output()?;
    assert!(!output.status.success());
    assert!(String::from_utf8(output.stderr)?.contains("SPANNER_EMULATOR_HOST must be host:port"));

    fs::write(
        &config,
        format!("[readlog]\nsink='file'\npath='audit.log'\n{MINIMAL_CONFIG}"),
    )?;
    let output = with_catalog(&config, &["policy", "check"]).output()?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(listing(&dir.0)?, before);

    fs::write(&config, format!("policy='policy.toml'\n{MINIMAL_CONFIG}"))?;
    let output = nunya(&config, &["policy", "check"]).output()?;
    assert!(!output.status.success());
    let policy = dir.0.join("policy.toml");
    assert!(String::from_utf8_lossy(&output.stderr).contains(&format!(
        "policy file unavailable: {}", policy.display()
    )));
    assert_eq!(listing(&dir.0)?, before);
    Ok(())
}

/// Generated columns start cleanly under the zero-step default policy, and
/// `policy check` refuses exactly what serve refuses: a change stream that
/// copies tokenized columns.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn policy_check_and_serve_agree_on_generated_columns() -> ServeResult<()> {
    for (catalog, accepted) in [(Catalog::Generated, true), (Catalog::GeneratedWithStream, false)] {
        let (_catalog, endpoint) = CatalogServer::serve(catalog).await?;
        let dir = TestDir::new()?;
        let config = dir.0.join("nunya.toml");
        let ports = (0..3)
            .map(|_| TcpListener::bind("127.0.0.1:0"))
            .collect::<Result<Vec<_>, _>>()?;
        let (management, admin, native) =
            (ports[0].local_addr()?, ports[1].local_addr()?, ports[2].local_addr()?);
        fs::write(
            &config,
            format!(
                "admin_listen = '{admin}'\n[management]\nlisten = '{management}'\n{MINIMAL_CONFIG}listen = '{native}'\nemulator_endpoint = '{endpoint}'\n"
            ),
        )?;
        drop(ports);
        let check = nunya(&config, &["policy", "check"]).output()?;
        let stderr = String::from_utf8_lossy(&check.stderr).into_owned();
        assert_eq!(check.status.success(), accepted, "{stderr}");
        if !accepted {
            assert!(stderr.contains(
                "table .coupons: rule change_stream:copies reads blind column code; Nunya cannot see what it copies: show code or remove the rule"
            ), "{stderr}");
            assert!(stderr.lines().all(|line| line.len() < 200), "{stderr}");
        }
        let mut server = Server::start(&config)?;
        match ready(&mut server, native).await {
            Ok(()) => assert!(accepted),
            Err(error) => {
                assert!(!accepted, "{error}");
                assert!(error.to_string().contains("change_stream:copies reads blind column code"), "{error}");
            }
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn policy_check_uses_spanner_emulator_without_writing() -> ServeResult<()> {
    let (_catalog, endpoint) = CatalogServer::start().await?;
    let dir = TestDir::new()?;
    let config = dir.0.join("nunya.toml");
    let source = format!("policy='policy.toml'\n{MINIMAL_CONFIG}");
    fs::write(&config, &source)?;
    fs::write(
        dir.0.join("policy.toml"),
        "[readlog]\nsink='file'\npath='audit.log'\n",
    )?;
    let before = listing(&dir.0)?;
    let check = |host| {
        nunya(&config, &["policy", "check"])
            .env("SPANNER_EMULATOR_HOST", host)
            .output()
    };
    let output = check(endpoint.strip_prefix("http://").unwrap())?;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let output = check("invalid")?;
    assert!(!output.status.success());
    assert!(String::from_utf8(output.stderr)?.contains("SPANNER_EMULATOR_HOST must be host:port"));

    fs::write(&config, format!("{source}emulator_endpoint='{endpoint}'\n"))?;
    let output = check("invalid")?;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert_eq!(listing(&dir.0)?, before);
    Ok(())
}

/// Isolated catalog and login role; run only against a disposable PG database.
async fn pg_dependents_fixture() -> ServeResult<(TestDir, tokio_postgres::Client, tokio::task::JoinHandle<()>, String)> {
    let url = std::env::var("NUNYA_TEST_DEPENDENTS_PG")?;
    let (client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls).await?;
    let driver = tokio::spawn(async move { let _ = connection.await; });
    let dir = TestDir::new()?;
    let schema = dir.0.file_name().unwrap().to_string_lossy().replace('-', "_");
    client.batch_execute(&format!(r#"
        CREATE ROLE {schema} LOGIN PASSWORD 'synthetic-dependents-password';
        CREATE SCHEMA {schema};
        CREATE TABLE {schema}.messages(id bigint, tenant text, email text, body text);
        CREATE TABLE {schema}.audit(email text);
        CREATE FUNCTION {schema}.audit_message() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN INSERT INTO {schema}.audit VALUES (NEW.email); RETURN NEW; END $$;
        CREATE TRIGGER audit_message AFTER INSERT ON {schema}.messages
        FOR EACH ROW EXECUTE FUNCTION {schema}.audit_message();
        INSERT INTO {schema}.messages VALUES
            (1, '{schema}', 'visible@example.test', 'visible secret'),
            (2, 'other', 'hidden@example.test', 'hidden secret');
        ALTER TABLE {schema}.messages ENABLE ROW LEVEL SECURITY;
        CREATE POLICY tenant_filter ON {schema}.messages
            USING (tenant = current_user) WITH CHECK (email <> '');
        GRANT USAGE ON SCHEMA {schema} TO {schema};
        GRANT SELECT, INSERT ON ALL TABLES IN SCHEMA {schema} TO {schema};
    "#)).await?;
    Ok((dir, client, driver, schema))
}

#[tokio::test]
#[ignore = "requires disposable PG 18.6 NUNYA_TEST_DEPENDENTS_PG (CREATE ROLE)"]
async fn pg_snapshot_policy_reads_are_precise_including_whole_rows() -> ServeResult<()> {
    use nunya::schema::{DependentKind, pg::{PgSchemaOptions, load_pg_snapshot}};
    let (_dir, client, driver, schema) = pg_dependents_fixture().await?;
    let result: ServeResult<()> = async {
        client.batch_execute(&format!(r#"
            CREATE POLICY constant_filter ON {schema}.messages USING (true);
            CREATE POLICY whole_row ON {schema}.messages USING (to_jsonb(messages) ->> 'body' <> '');
            CREATE POLICY check_whole ON {schema}.messages FOR INSERT WITH CHECK (to_jsonb(messages) ->> 'body' <> '');
            CREATE POLICY cross_table ON {schema}.messages USING
                (EXISTS(SELECT 1 FROM {schema}.audit WHERE audit.email=messages.email));
            CREATE POLICY existence_only ON {schema}.messages USING
                (EXISTS(SELECT 1 FROM {schema}.audit));
            CREATE POLICY joined_row ON {schema}.messages USING
                (EXISTS(SELECT 1 FROM ({schema}.messages m JOIN {schema}.audit a ON m.email=a.email) j
                        WHERE to_jsonb(j) ->> 'body' <> ''));
        "#)).await?;
        let opts = PgSchemaOptions { schemas: vec![schema.clone()], search_path: vec![schema.clone()] };
        let snapshot = load_pg_snapshot(&client, &opts, 1).await?;
        let reads = |name: &str| {
            snapshot.dependents.iter().find(|d| d.kind == DependentKind::Policy && d.name == name)
                .unwrap().reads.iter().map(|c| (c.table.as_str(), c.column.as_str())).collect::<Vec<_>>()
        };
        assert_eq!(reads("tenant_filter"), [("messages", "email"), ("messages", "tenant")]);
        assert_eq!(reads("constant_filter"), []);
        assert_eq!(reads("existence_only"), []);
        assert_eq!(reads("whole_row"), [("messages", "body"), ("messages", "email"), ("messages", "id"), ("messages", "tenant")]);
        assert_eq!(reads("check_whole"), reads("whole_row"));
        assert_eq!(reads("cross_table"), [("audit", "email"), ("messages", "email")]);
        assert_eq!(reads("joined_row"), [("audit", "email"), ("messages", "body"), ("messages", "email"), ("messages", "id"), ("messages", "tenant")]);
        // ALTER POLICY must change both the read-set and the snapshot fingerprint.
        client.batch_execute(&format!("ALTER POLICY tenant_filter ON {schema}.messages USING (id > 0) WITH CHECK (body <> '')")).await?;
        let refreshed = load_pg_snapshot(&client, &opts, 2).await?;
        assert_ne!(snapshot.fingerprint, refreshed.fingerprint);
        let reads = &refreshed.dependents.iter().find(|d| d.name == "tenant_filter").unwrap().reads;
        assert_eq!(reads.iter().map(|c| c.column.as_str()).collect::<Vec<_>>(), ["body", "id"]);
        Ok(())
    }.await;
    client.batch_execute(&format!("DROP SCHEMA {schema} CASCADE; DROP ROLE {schema}")).await?;
    driver.abort();
    result
}

#[tokio::test]
#[ignore = "requires disposable PG 18.6 NUNYA_TEST_DEPENDENTS_PG (CREATE ROLE)"]
async fn pg_first_start_with_trigger_and_rls_keeps_pii_protected() -> ServeResult<()> {
    use nunya::mgmt::client::{AcquireParams, SessionSecret};
    use nunya::state::model::Mode;
    let (dir, direct, driver, schema) = pg_dependents_fixture().await?;
    let result: ServeResult<()> = async {
        let upstream: tokio_postgres::Config = std::env::var("NUNYA_TEST_DEPENDENTS_PG")?.parse()?;
        let host = match upstream.get_hosts().first() {
            Some(tokio_postgres::config::Host::Tcp(host)) => host,
            _ => return Err("TCP upstream required".into()),
        };
        let port = upstream.get_ports()[0];
        let ports = (0..3).map(|_| TcpListener::bind("127.0.0.1:0")).collect::<Result<Vec<_>, _>>()?;
        let (wire, management, admin) = (ports[0].local_addr()?, ports[1].local_addr()?, ports[2].local_addr()?);
        let config = dir.0.join("nunya.toml");
        fs::write(dir.0.join("password"), "synthetic-dependents-password")?;
        fs::write(&config, format!("listen='{wire}'\nadmin_listen='{admin}'\nschemas=['{schema}']\nsearch_path=['{schema}']\nsnapshot_refresh_ms=100\n[management]\nlisten='{management}'\n[upstream]\nhost='{host}'\nport={port}\nuser='{schema}'\ndbname='{}'\npassword_file='password'\n", upstream.get_dbname().unwrap_or("postgres")))?;
        drop(ports);
        assert!(!dir.0.join("policy.toml").exists());
        let mut server = Server::start(&config)?;
        ready(&mut server, wire).await?;
        let document = parse_policy_document(&fs::read_to_string(dir.0.join("policy.toml"))?).unwrap();
        assert_eq!(document.route_default, RouteDefault::Tokenize);
        assert!(document.policy.columns.is_empty(), "no automatic Show exceptions");
        let operator = operator_client(management, fs::read_to_string(dir.0.join("state/operator.secret"))?.trim())?;
        let principal = operator.principals().await?.remove(0);
        operator.set_grants(&principal.id, &[("postgres", Mode::ReadOnly)]).await?;
        let secret = SessionSecret::generate();
        let session = operator.acquire(AcquireParams {
            route: "postgres".into(), mode: Some(Mode::ReadOnly), lifetime: None, isolated: false,
            label: None, verifier: secret.verifier.clone(), secret_sha256: secret.sha256_hex.clone(),
        }).await?;
        let mut pg = tokio_postgres::Config::new();
        pg.host("127.0.0.1").port(wire.port()).dbname("postgres")
            .user(format!("session:{}", session.id)).password(secret.secret.as_bytes());
        let (client, connection) = pg.connect(tokio_postgres::NoTls).await?;
        let connection = tokio::spawn(async move { let _ = connection.await; });
        let rows = client.simple_query("SELECT email, body FROM messages").await?;
        let rows: Vec<_> = rows.iter().filter_map(|r| match r {
            tokio_postgres::SimpleQueryMessage::Row(r) => Some(r), _ => None,
        }).collect();
        assert_eq!(rows.len(), 1, "upstream RLS still filters the hidden row");
        for value in [rows[0].get(0).unwrap(), rows[0].get(1).unwrap()] {
            assert!(value.starts_with("tok_"), "PII must remain tokenized");
        }
        assert!(client.simple_query("SELECT lower(email) FROM messages").await.is_err());
        let audit = client.simple_query("SELECT email FROM audit").await?;
        let audit: Vec<_> = audit.iter().filter_map(|r| match r {
            tokio_postgres::SimpleQueryMessage::Row(r) => r.get(0), _ => None,
        }).collect();
        assert_eq!(audit.len(), 2, "the upstream trigger copied both seeded addresses");
        assert!(audit.iter().all(|v| v.starts_with("tok_")), "trigger destinations remain protected");
        connection.abort();
        // Allow multiple catalog refreshes; warnings must not repeat per column or tick.
        tokio::time::sleep(Duration::from_millis(450)).await;
        let output = server.finish()?;
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(stderr.matches("triggers are trusted upstream schema code").count(), 1, "{stderr}");
        assert_eq!(stderr.matches("RLS policies are trusted upstream authorization").count(), 1, "{stderr}");
        let check = nunya(&config, &["policy", "check"]).output()?;
        assert!(check.status.success(), "{}", String::from_utf8_lossy(&check.stderr));
        Ok(())
    }.await;
    direct.batch_execute(&format!("DROP SCHEMA {schema} CASCADE; DROP ROLE {schema}")).await?;
    driver.abort();
    result
}
