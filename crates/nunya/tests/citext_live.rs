//! Opt-in PostgreSQL citext regression; use a disposable database (DDL is cleaned up).
use super::common::{ServeHarness, ServeResult};
use nunya::{
    dialect::{Lowering, pg::PgLowering},
    error::NyCode,
    policy::{
        Treatment,
        bindings::{TypeFamily, project_fresh},
        effective::served_policy,
        file::{parse_policy, parse_policy_document},
        validate::validate,
    },
    schema::{
        ColumnRef,
        pg::{PgSchemaOptions, load_pg_snapshot},
    },
    state::model::Mode,
    value::ColumnType,
};
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

struct Driver(tokio::task::JoinHandle<()>);
impl Drop for Driver {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn ids(client: &Client, sql: &str) -> ServeResult<Vec<String>> {
    Ok(client
        .simple_query(sql)
        .await?
        .into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => Some(r.get(0).unwrap().to_owned()),
            _ => None,
        })
        .collect())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires NUNYA_TEST_CITEXT_PG pointing at a disposable PostgreSQL database"]
async fn extension_comparisons_do_not_shadow_builtins() -> ServeResult<()> {
    let url = std::env::var("NUNYA_TEST_CITEXT_PG")?;
    let (admin, connection) = tokio_postgres::connect(&url, NoTls).await?;
    let _driver = Driver(tokio::spawn(async move {
        let _ = connection.await;
    }));
    let occupied: bool = admin.query_one("SELECT EXISTS(SELECT 1 FROM pg_extension WHERE extname='citext') OR EXISTS(SELECT 1 FROM pg_namespace WHERE nspname='citext_ext') OR to_regclass('public.nunya_citext_fixture') IS NOT NULL OR to_regtype('public.nunya_citext_domain') IS NOT NULL OR to_regprocedure('public.lower(text)') IS NOT NULL OR to_regprocedure('public.nunya_eq(int,int)') IS NOT NULL", &[]).await?.get(0);
    assert!(
        !occupied,
        "use a disposable database without citext or reserved fixtures"
    );
    for extension_schema in ["public", "citext_ext"] {
        let result: ServeResult<()> = async {
            admin.batch_execute(&format!(
                "CREATE SCHEMA IF NOT EXISTS citext_ext; CREATE EXTENSION citext WITH SCHEMA {extension_schema};
                 CREATE DOMAIN public.nunya_citext_domain AS {extension_schema}.citext;
                 CREATE TABLE public.nunya_citext_fixture(id int, email {extension_schema}.citext,
                   address public.nunya_citext_domain, tags text[], secret text);
                 INSERT INTO public.nunya_citext_fixture VALUES(1, 'Alice', 'Alice', ARRAY['a','b'], 'private');"
            )).await?;
            admin.batch_execute("SET search_path=public,citext_ext").await?;
            let policy_text = "[readlog]\nsink = 'stdout'\n[domains.secret]\n[[column]]\ntable = 'public.nunya_citext_fixture'\nname = 'secret'\nblind = 'secret'\n";
            let policy = parse_policy(policy_text).map_err(|e| format!("policy: {e:?}"))?;
            let mut h = ServeHarness::new(policy_text, Some(&url), None, None, "")?;
            let config_path = h.dir().join("nunya.toml");
            let mut config: toml::Table = toml::from_str(&std::fs::read_to_string(&config_path)?)?;
            config.insert("schemas".into(), vec!["public", "citext_ext"].into());
            config.insert("search_path".into(), vec!["public", "citext_ext"].into());
            std::fs::write(config_path, toml::to_string(&config)?)?;
            h.start().await?;
            let (session, secret, _) = h.acquire_session("citext-agent", "postgres", Mode::ReadOnly).await?;
            let (client, driver) = h.pg_connect(&session, &secret, "postgres").await?;
            let _driver = Driver(driver);
            for sql in [
                "SELECT id FROM nunya_citext_fixture WHERE id = 1",
                "SELECT id FROM nunya_citext_fixture WHERE email = 'ALICE'",
                "SELECT id FROM nunya_citext_fixture WHERE address = 'ALICE'",
                "SELECT id FROM nunya_citext_fixture WHERE tags = '{a,b}'",
                "SELECT id FROM nunya_citext_fixture WHERE email IN ('ALICE', 'Bob')",
                "SELECT id FROM nunya_citext_fixture WHERE email BETWEEN 'alice' AND 'alice'",
                "SELECT id FROM nunya_citext_fixture WHERE email LIKE 'AL%'",
                "SELECT id FROM nunya_citext_fixture WHERE email ~ '^AL'",
            ] {
                assert_eq!(ids(&admin, sql).await?, vec!["1"], "upstream {sql}");
                assert_eq!(ids(&client, sql).await?, vec!["1"], "{extension_schema}: {sql}");
            }
            for sql in [
                "SELECT id FROM nunya_citext_fixture WHERE id = 2",
                "SELECT id FROM nunya_citext_fixture WHERE email = 'Bob'",
            ] {
                assert!(ids(&admin, sql).await?.is_empty(), "upstream {sql}");
                assert!(ids(&client, sql).await?.is_empty(), "{extension_schema}: {sql}");
            }
            assert_eq!(client.query("SELECT id FROM nunya_citext_fixture WHERE id = $1", &[&1i32]).await?.len(), 1);
            let token = ids(&client, "SELECT secret FROM nunya_citext_fixture WHERE id = 1").await?;
            assert!(token[0].starts_with("tok_"));
            assert_eq!(client.query("SELECT id FROM nunya_citext_fixture WHERE secret = $1", &[&token[0]]).await?.len(), 1);
            h.stop()?;

            let opts = PgSchemaOptions {
                schemas: vec!["public".into(), "citext_ext".into()],
                search_path: vec!["public".into(), extension_schema.into()],
            };
            let snapshot = load_pg_snapshot(&admin, &opts, 1).await?;
            let doc = parse_policy_document("version=2\ndefault='tokenize'\n").map_err(|e| format!("policy: {e:?}"))?;
            let default_policy = served_policy(&doc, &snapshot, &project_fresh(&doc, &snapshot));
            for name in ["email", "address", "tags"] {
                let column = ColumnRef { schema: "public".into(), table: "nunya_citext_fixture".into(), column: name.into() };
                let ty = &snapshot.column(&column).unwrap().ty;
                assert!(matches!(ty, ColumnType::Other(_) | ColumnType::Array(_)));
                assert_eq!(TypeFamily::of(ty), None, "no sound blind codec for {name}");
                assert_eq!(default_policy.treatment(&column), Some(&Treatment::Masked { placeholder: None }));
                let mut protected = policy.clone();
                protected.columns.insert(column.clone(), Treatment::Blind { domain: nunya::policy::DomainName("secret".into()) });
                assert!(validate(&protected, &snapshot).is_err(), "blind {name} must be refused");
                protected.columns.insert(column, Treatment::Masked { placeholder: None });
                assert!(validate(&protected, &snapshot).is_ok(), "NULL mask supports {name}");
            }
            let mut masked_policy = policy_text.to_owned();
            for name in ["email", "address", "tags"] {
                masked_policy.push_str(&format!("[[column]]\ntable = 'public.nunya_citext_fixture'\nname = '{name}'\nmasked = true\n"));
            }
            std::fs::write(h.dir().join("policy.toml"), masked_policy)?;
            h.start().await?;
            let (masked_client, driver) = h.pg_connect(&session, &secret, "postgres").await?;
            let _masked_driver = Driver(driver);
            let rows = masked_client.simple_query("SELECT email, address, tags FROM nunya_citext_fixture WHERE id = 1").await?;
            let row = rows.iter().find_map(|r| match r { SimpleQueryMessage::Row(row) => Some(row), _ => None }).unwrap();
            assert!((0..3).all(|i| row.get(i).is_none()), "NULL masks withhold unsupported types");
            let error = masked_client.simple_query("SELECT id FROM nunya_citext_fixture WHERE email = 'ALICE'").await.unwrap_err();
            assert_eq!(error.as_db_error().unwrap().code().code(), "NY005");
            h.stop()?;
            // A user overload in the extension's own namespace is still a shadow.
            admin.batch_execute(&format!(
                "CREATE FUNCTION {extension_schema}.nunya_eq(int,int) RETURNS bool LANGUAGE sql IMMUTABLE AS 'SELECT false';
                 CREATE OPERATOR {extension_schema}.= (LEFTARG=int, RIGHTARG=int, FUNCTION={extension_schema}.nunya_eq);"
            )).await?;
            let shadow = load_pg_snapshot(&admin, &opts, 2).await?;
            assert_ne!(snapshot.fingerprint, shadow.fingerprint);
            assert_eq!(PgLowering.lower("SELECT id FROM nunya_citext_fixture WHERE id = 1", &shadow, &policy, &[]).unwrap_err().code, NyCode::NotAnalysable);
            h.start().await?;
            let (shadow_client, driver) = h.pg_connect(&session, &secret, "postgres").await?;
            let _shadow_driver = Driver(driver);
            let error = shadow_client.simple_query("SELECT id FROM nunya_citext_fixture WHERE id = 1").await.unwrap_err();
            assert_eq!(error.as_db_error().unwrap().code().code(), "NY004");
            h.stop()?;
            admin.batch_execute(&format!("ALTER EXTENSION citext ADD OPERATOR {extension_schema}.=(int,int)")).await?;
            let shadow = load_pg_snapshot(&admin, &opts, 3).await?;
            assert_eq!(PgLowering.lower("SELECT 1 = 1", &shadow, &policy, &[]).unwrap_err().code, NyCode::NotAnalysable);
            admin.batch_execute(&format!("ALTER EXTENSION citext DROP OPERATOR {extension_schema}.=(int,int);
                DROP OPERATOR {extension_schema}.=(int,int); DROP FUNCTION {extension_schema}.nunya_eq(int,int);
                CREATE FUNCTION {extension_schema}.lower(text) RETURNS text LANGUAGE sql AS 'SELECT $1';")).await?;
            let shadow = load_pg_snapshot(&admin, &opts, 4).await?;
            assert_eq!(PgLowering.lower("SELECT lower('A')", &shadow, &policy, &[]).unwrap_err().code, NyCode::NotAnalysable);
            println!("PASS citext in {extension_schema}: simple/extended builtins, case-insensitive predicates, blind text, masks, user operator/routine refusal");
            Ok(())
        }.await;
        admin.batch_execute("DROP TABLE IF EXISTS public.nunya_citext_fixture; DROP DOMAIN IF EXISTS public.nunya_citext_domain; DROP EXTENSION IF EXISTS citext CASCADE; DROP SCHEMA IF EXISTS citext_ext CASCADE; DROP FUNCTION IF EXISTS public.nunya_eq(int,int) CASCADE; DROP FUNCTION IF EXISTS public.lower(text)").await?;
        result?;
    }
    Ok(())
}
