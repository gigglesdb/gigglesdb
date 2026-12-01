//! Opt-in end-to-end gateway session worked example.
use super::common::pg_catalog::{self, Reply};
use super::common::{ServeHarness, ServeResult, file_sink_policy};
use nunya::schema::{ConstraintKind, Snapshot, spanner_pg::load_spanner_pg_snapshot};
use nunya::state::model::Mode;
use std::sync::{Arc, Mutex};
struct Abort<T>(tokio::task::JoinHandle<T>);
impl<T> Drop for Abort<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

const PAIR_DDL: &str = "ALTER TABLE \"Sales\".\"Child\" ADD CONSTRAINT \"FK\"\"pair\" FOREIGN KEY (shop_ref, owner_ref) REFERENCES \"Sales\".\"Parent\" (owner_id, shop_id);";

fn texts(values: &[&str]) -> Vec<Option<String>> {
    values.iter().map(|v| Some((*v).into())).collect()
}

// Synthetic PG-wire catalog: all four FK components are varchar. Catalog child
// ordinals and unordered parent usage deliberately do not reveal the mapping.
fn catalog_reply(sql: &str, scenario: &str) -> Reply {
    let (width, rows) = if sql.contains("FROM information_schema.schemata") {
        (1, vec![texts(&["Sales"])])
    } else if sql.contains("table_type IN") {
        (
            3,
            ["Child", "Parent"]
                .map(|t| texts(&["Sales", t, "BASE TABLE"]))
                .into(),
        )
    } else if sql.contains("FROM information_schema.columns") {
        (
            8,
            [
                ("Child", "owner_ref"),
                ("Child", "shop_ref"),
                ("Parent", "owner_id"),
                ("Parent", "shop_id"),
            ]
            .into_iter()
            .map(|(t, c)| {
                let ty = if scenario == "types" && matches!(c, "owner_ref" | "shop_id") {
                    "bigint"
                } else {
                    "character varying"
                };
                let mut row = texts(&["Sales", t, c, ty, "NO", "NEVER"]);
                row.extend([None, None]);
                row
            })
            .collect(),
        )
    } else if sql.contains("FROM information_schema.table_constraints") {
        (
            6,
            if scenario == "absent" {
                vec![]
            } else {
                let mut row = texts(&["Sales", "Child", "Sales", "FK\"pair", "FOREIGN KEY"]);
                row.push(None);
                vec![row]
            },
        )
    } else if sql.contains("FROM information_schema.key_column_usage") {
        (
            6,
            if matches!(scenario, "absent" | "inexact") {
                vec![]
            } else {
                ["owner_ref", "shop_ref"]
                    .into_iter()
                    .take(if scenario == "single" { 1 } else { 2 })
                    .enumerate()
                    .map(|(i, c)| {
                        texts(&[
                            "Sales",
                            "FK\"pair",
                            "Sales",
                            "Child",
                            c,
                            if i == 0 { "1" } else { "2" },
                        ])
                    })
                    .collect()
            },
        )
    } else if sql.contains("FROM information_schema.constraint_column_usage") {
        (
            5,
            if scenario == "absent" {
                vec![]
            } else {
                ["owner_id", "shop_id"]
                    .into_iter()
                    .take(if scenario == "single" { 1 } else { 2 })
                    .map(|c| texts(&["Sales", "FK\"pair", "Sales", "Parent", c]))
                    .collect()
            },
        )
    } else if sql == "SHOW DATABASE DDL" {
        let rows = match scenario {
            "denied" => Err("42501"),
            "unsupported" => Err("0A000"),
            "unavailable" => Err("XX000"),
            "malformed" => Ok(vec![texts(&["ALTER TABLE \"unfinished"])]),
            "null" => Ok(vec![vec![None]]),
            _ => Ok(vec![
                texts(&["CREATE SCHEMA \"Sales\";"]),
                texts(&[PAIR_DDL]),
            ]),
        };
        return Reply {
            names: vec!["Statement".into()],
            rows,
        };
    } else if sql.contains("FROM information_schema.indexes i LEFT JOIN") {
        (10, vec![])
    } else if sql.contains("FROM information_schema.index_columns ic JOIN") {
        (6, vec![])
    } else if sql.contains("FROM information_schema.views")
        || sql.contains("index_type='PRIMARY_KEY'")
    {
        (3, vec![])
    } else if sql.contains("FROM information_schema.tables WHERE table_schema='information_schema'")
    {
        (1, vec![])
    } else {
        panic!("unexpected public loader query: {sql}")
    };
    Reply {
        names: (0..width).map(|i| format!("c{i}")).collect(),
        rows: if scenario == "required-denied"
            && sql.contains("FROM information_schema.key_column_usage")
        {
            Err("42501")
        } else {
            Ok(rows)
        },
    }
}

async fn synthetic_snapshot(
    scenario: &'static str,
) -> ServeResult<(Result<Snapshot, nunya::error::Refusal>, Vec<String>)> {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let observed = calls.clone();
    let (config, server) = pg_catalog::spawn(move |sql, executing| {
        if executing {
            observed.lock().unwrap().push(sql.to_owned());
        }
        catalog_reply(sql, scenario)
    })
    .await?;
    let mut server = Abort(server);
    let (client, connection) = config.connect(tokio_postgres::NoTls).await?;
    let mut driver = Abort(tokio::spawn(connection));
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        load_spanner_pg_snapshot(&client, &["Sales".into()], &["Sales".into()], 123),
    )
    .await?;
    drop(client);
    (&mut driver.0).await??;
    (&mut server.0).await??;
    let calls = calls.lock().unwrap().clone();
    Ok((result, calls))
}

#[tokio::test]
async fn synthetic_pgadapter_public_loader_pairs_same_type_composite() -> ServeResult<()> {
    let (snapshot, calls) = synthetic_snapshot("paired").await?;
    let snapshot = snapshot?;
    let key = snapshot
        .constraints
        .iter()
        .find(|c| c.kind == ConstraintKind::FkReferencing)
        .unwrap();
    assert!(key.paired);
    assert_eq!(
        (key.schema.as_str(), key.table.as_str(), key.name.as_str()),
        ("Sales", "Child", "FK\"pair")
    );
    assert_eq!(key.columns, ["owner_ref", "shop_ref"]);
    assert_eq!(
        key.other
            .iter()
            .map(|c| (c.schema.as_str(), c.table.as_str(), c.column.as_str()))
            .collect::<Vec<_>>(),
        [
            ("Sales", "Parent", "shop_id"),
            ("Sales", "Parent", "owner_id")
        ]
    );
    assert_eq!(
        calls
            .iter()
            .filter(|sql| *sql == "SHOW DATABASE DDL")
            .count(),
        1
    );
    assert!(
        calls
            .last()
            .unwrap()
            .contains("FROM information_schema.indexes")
    );
    assert!(snapshot.spanner_pg);
    assert_eq!(snapshot.relations.len(), 2);
    // Optional trusted capture must not make database DDL available to agents,
    // even when the route's names-only discovery option is enabled.
    use nunya::dialect::{Lowering, pg::DiscoveryPgLowering};
    let (_, policy) = super::common::harness_fixture();
    for schema_discovery in [false, true] {
        assert!(
            DiscoveryPgLowering { schema_discovery }
                .lower("SHOW DATABASE DDL", &snapshot, &policy, &[])
                .is_err()
        );
    }
    Ok(())
}

#[tokio::test]
async fn synthetic_pgadapter_optional_ddl_falls_back_required_catalog_fails() -> ServeResult<()> {
    for scenario in ["denied", "unsupported", "unavailable", "malformed", "null"] {
        let (snapshot, calls) = synthetic_snapshot(scenario).await?;
        let snapshot = snapshot?;
        assert_eq!(snapshot.relations.len(), 2);
        assert!(snapshot.constraints.iter().all(|c| !c.paired));
        assert_eq!(
            calls
                .iter()
                .filter(|sql| *sql == "SHOW DATABASE DDL")
                .count(),
            1
        );
        assert!(
            calls
                .last()
                .unwrap()
                .contains("FROM information_schema.indexes")
        );
    }
    let (snapshot, calls) = synthetic_snapshot("required-denied").await?;
    assert_eq!(
        snapshot.unwrap_err().code,
        nunya::error::NyCode::SchemaStale
    );
    assert!(!calls.iter().any(|sql| sql == "SHOW DATABASE DDL"));
    Ok(())
}

#[tokio::test]
async fn synthetic_pgadapter_skips_unneeded_ddl() -> ServeResult<()> {
    for scenario in ["absent", "single", "types", "inexact"] {
        let (snapshot, calls) = synthetic_snapshot(scenario).await?;
        snapshot?;
        assert!(
            !calls.iter().any(|sql| sql == "SHOW DATABASE DDL"),
            "{scenario}"
        );
    }
    Ok(())
}
#[tokio::test]
#[ignore = "requires NUNYA_TEST_SPANNER_PGADAPTER pointing at harness database"]
async fn session_worked_example() -> ServeResult<()> {
    let endpoint = std::env::var("NUNYA_TEST_SPANNER_PGADAPTER")?;
    let url = format!("postgresql://nunya:emulator-only@{endpoint}/pgdb?sslmode=disable");
    let mut harness = ServeHarness::new(
        &file_sink_policy(),
        Some(&url),
        Some("spanner-pg"),
        None,
        "",
    )?;
    harness.start().await?;
    let (session, secret, principal_secret) = harness
        .acquire_session("managed-agent", "postgres", Mode::ReadWrite)
        .await?;
    // Neither the management principal nor an old standing-style login is a DB identity.
    for (name, password) in [
        ("managed-agent", principal_secret.secret.as_bytes()),
        ("agent", b"standing-test".as_slice()),
    ] {
        let mut rejected = tokio_postgres::Config::new();
        rejected
            .host("127.0.0.1")
            .port(harness.pg_port())
            .dbname("pgdb")
            .user(name)
            .password(password);
        assert!(
            rejected.connect(tokio_postgres::NoTls).await.is_err(),
            "non-session database login must be refused"
        );
    }
    let (client, driver) = harness.pg_connect(&session, &secret, "pgdb").await?;
    let _driver = Abort(driver);
    let rows = client
        .simple_query("SELECT email, phone FROM customers WHERE id = 1")
        .await?;
    let row = rows
        .iter()
        .find_map(|r| {
            if let tokio_postgres::SimpleQueryMessage::Row(r) = r {
                Some(r)
            } else {
                None
            }
        })
        .ok_or("protected read returned no row")?;
    let token = row.get(0).ok_or("protected read returned no email")?;
    assert!(row.get(1) == Some("[hidden]"), "phone is masked");
    assert!(
        token != "alice@example.test" && token.starts_with("tok_"),
        "email is tokenized"
    );
    let marker = format!(
        "serve-worked-example-{}",
        harness.dir().file_name().unwrap().to_string_lossy()
    );
    let insert = format!(
        "INSERT INTO outbox(to_address, template) VALUES ('{}', '{marker}')",
        token.replace('\'', "''")
    );
    assert!(
        client.simple_query(&insert).await.is_ok(),
        "token transfers across email domain"
    );
    let refusal = client
        .simple_query("SELECT lower(email) FROM customers")
        .await;
    assert!(refusal.is_err(), "blind expression is refused");
    let (direct, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls).await?;
    let _direct_driver = Abort(tokio::spawn(async move {
        let _ = connection.await;
    }));
    let stored = direct.query_one("SELECT to_address = 'alice@example.test' FROM outbox WHERE template = $1 ORDER BY id DESC LIMIT 1", &[&marker]).await;
    direct
        .execute("DELETE FROM outbox WHERE template = $1", &[&marker])
        .await?;
    assert!(
        stored?.try_get::<_, bool>(0)?,
        "upstream stores original value"
    );
    Ok(())
}
