//! Live TLS checks for the `postgres` tool and the Postgres side of `transfer`.
//!
//! Ignored by default.  Needs a server that only accepts `hostssl` and whose
//! certificate is issued for `NOETL_PG_TLS_TEST_HOST` (e.g. `localhost`) by the
//! CA in `NOETL_PG_TLS_TEST_CA`:
//!
//! ```text
//! NOETL_PG_TLS_TEST_HOST / _PORT / _USER / _PASSWORD / _DB / _CA
//! NOETL_PG_TLS_TEST_WRONG_HOST   another name for the same server that the
//!                                certificate does NOT cover (e.g. 127.0.0.1)
//! NOETL_PG_TLS_TEST_PLAIN_DB     optional: a database on the same server that
//!                                accepts only plaintext (`hostnossl`)
//! ```
//!
//! `tests/fixtures/pg-tls/run-live.sh` sets all of this up with a container
//! engine (docker or podman) and runs
//! `cargo test --test postgres_tls_live -- --include-ignored`.  Without the
//! variables every test prints a note and passes.

use noetl_tools::tools::{PostgresTool, TransferTool};
use noetl_tools::{ExecutionContext, Tool, ToolConfig};
use serde_json::json;

struct Env {
    host: String,
    port: String,
    user: String,
    password: String,
    db: String,
    ca: String,
    wrong_host: String,
    plain_db: Option<String>,
}

fn env() -> Option<Env> {
    let get = |k: &str| {
        std::env::var(format!("NOETL_PG_TLS_TEST_{k}"))
            .ok()
            .filter(|v| !v.is_empty())
    };
    let e = Env {
        host: get("HOST")?,
        port: get("PORT").unwrap_or_else(|| "5432".into()),
        user: get("USER")?,
        password: get("PASSWORD").unwrap_or_default(),
        db: get("DB")?,
        ca: get("CA")?,
        wrong_host: get("WRONG_HOST")?,
        plain_db: get("PLAIN_DB"),
    };
    Some(e)
}

macro_rules! env_or_skip {
    () => {
        match env() {
            Some(e) => e,
            None => {
                eprintln!("skipping: NOETL_PG_TLS_TEST_* is not set (see run-live.sh)");
                return;
            }
        }
    };
}

fn enc(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

impl Env {
    /// URL form, TLS parameters appended as a query string.
    fn url(&self, host: &str, params: &str) -> String {
        self.url_db(host, &self.db, params)
    }

    fn url_db(&self, host: &str, db: &str, params: &str) -> String {
        let sep = if params.is_empty() { "" } else { "?" };
        format!(
            "postgresql://{}:{}@{}:{}/{}{sep}{params}",
            enc(&self.user),
            enc(&self.password),
            host,
            self.port,
            enc(db)
        )
    }

    fn ca_param(&self) -> String {
        format!("sslrootcert={}", enc(&self.ca))
    }
}

const SSL_QUERY: &str = "SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()";

async fn ssl_in_use(conn: &str) -> Result<bool, String> {
    let result = PostgresTool::new()
        .execute_query(SSL_QUERY, &[], conn, None, true)
        .await
        .map_err(|e| e.to_string())?;
    Ok(result.data.unwrap()["rows"][0]["ssl"] == json!(true))
}

#[tokio::test]
#[ignore = "needs a TLS-only PostgreSQL (tests/fixtures/pg-tls/run-live.sh)"]
async fn verify_full_with_ca_connects() {
    let e = env_or_skip!();
    let conn = e.url(&e.host, &format!("sslmode=verify-full&{}", e.ca_param()));
    assert!(ssl_in_use(&conn).await.unwrap());
}

#[tokio::test]
#[ignore = "needs a TLS-only PostgreSQL (tests/fixtures/pg-tls/run-live.sh)"]
async fn verify_full_with_wrong_host_fails() {
    let e = env_or_skip!();
    let conn = e.url(
        &e.wrong_host,
        &format!("sslmode=verify-full&{}", e.ca_param()),
    );
    let err = ssl_in_use(&conn).await.unwrap_err();
    eprintln!("expected failure: {err}");
    assert!(err.to_lowercase().contains("certificate"), "{err}");
    if !e.password.is_empty() {
        assert!(!err.contains(&e.password), "error leaks the password");
    }
}

#[tokio::test]
#[ignore = "needs a TLS-only PostgreSQL (tests/fixtures/pg-tls/run-live.sh)"]
async fn require_connects_without_verification() {
    let e = env_or_skip!();
    assert!(ssl_in_use(&e.url(&e.host, "sslmode=require"))
        .await
        .unwrap());
    // No certificate check at all: a name the certificate lacks is fine.
    assert!(ssl_in_use(&e.url(&e.wrong_host, "sslmode=require"))
        .await
        .unwrap());
}

#[tokio::test]
#[ignore = "needs a TLS-only PostgreSQL (tests/fixtures/pg-tls/run-live.sh)"]
async fn verify_ca_ignores_the_hostname() {
    let e = env_or_skip!();
    let conn = e.url(
        &e.wrong_host,
        &format!("sslmode=verify-ca&{}", e.ca_param()),
    );
    assert!(ssl_in_use(&conn).await.unwrap());
}

#[tokio::test]
#[ignore = "needs a TLS-only PostgreSQL (tests/fixtures/pg-tls/run-live.sh)"]
async fn plaintext_is_rejected_by_a_hostssl_only_server() {
    let e = env_or_skip!();
    for params in ["sslmode=disable", ""] {
        let err = ssl_in_use(&e.url(&e.host, params)).await.unwrap_err();
        eprintln!("expected failure ({params:?}): {err}");
        if !e.password.is_empty() {
            assert!(!err.contains(&e.password), "error leaks the password");
        }
    }
}

#[tokio::test]
#[ignore = "needs a TLS-only PostgreSQL (tests/fixtures/pg-tls/run-live.sh)"]
async fn disable_and_default_connect_in_plaintext() {
    let e = env_or_skip!();
    let Some(plain) = e.plain_db.clone() else {
        eprintln!("skipping: NOETL_PG_TLS_TEST_PLAIN_DB is not set");
        return;
    };
    // `sslmode=disable` and no sslmode at all (the unchanged default) both
    // connect without TLS to a database that only accepts plaintext.
    for params in ["sslmode=disable", ""] {
        let conn = e.url_db(&e.host, &plain, params);
        assert!(!ssl_in_use(&conn).await.unwrap(), "{params:?} used TLS");
    }
    // ...and `require` really does use TLS: the plaintext-only entry refuses it.
    let err = ssl_in_use(&e.url_db(&e.host, &plain, "sslmode=require"))
        .await
        .unwrap_err();
    eprintln!("expected failure (require on plaintext-only db): {err}");
    if !e.password.is_empty() {
        assert!(!err.contains(&e.password), "error leaks the password");
    }
}

const PID_SP: &str = "SELECT pg_backend_pid() AS pid, current_setting('search_path') AS sp";

fn first_row(r: &noetl_tools::ToolResult) -> serde_json::Value {
    r.data.clone().unwrap()["rows"][0].clone()
}

#[tokio::test]
#[ignore = "needs a TLS-only PostgreSQL (tests/fixtures/pg-tls/run-live.sh)"]
async fn a_reused_pooled_connection_starts_with_a_clean_session() {
    let e = env_or_skip!();
    let conn = e.url(&e.host, "sslmode=require");
    let tool = PostgresTool::new();
    let first = tool
        .execute_query(PID_SP, &[], &conn, None, true)
        .await
        .unwrap();
    let (pid, default_sp) = (
        first_row(&first)["pid"].clone(),
        first_row(&first)["sp"].clone(),
    );
    // Leave session state behind: a setting (as `schema:` does) and a temp table.
    tool.execute_query(
        "SET search_path TO pg_catalog; CREATE TEMP TABLE leak(x int)",
        &[],
        &conn,
        None,
        false,
    )
    .await
    .expect("setup must leave state behind");
    let next = tool
        .execute_query(
            "SELECT pg_backend_pid() AS pid, current_setting('search_path') AS sp, \
             to_regclass('pg_temp.leak') IS NULL AS no_temp",
            &[],
            &conn,
            None,
            true,
        )
        .await
        .unwrap();
    let r = first_row(&next);
    assert_eq!(r["pid"], pid, "the pooled connection was not reused");
    assert_eq!(r["sp"], default_sp, "search_path leaked");
    assert_eq!(r["no_temp"], json!(true), "temp table leaked");
}

#[tokio::test]
#[ignore = "needs a TLS-only PostgreSQL (tests/fixtures/pg-tls/run-live.sh)"]
async fn open_or_aborted_transactions_never_reach_the_next_query() {
    let e = env_or_skip!();
    let conn = e.url(&e.host, "sslmode=require");
    let tool = PostgresTool::new();
    // An open transaction holding an uncommitted table: the same session
    // would still see the table, a fresh one must not.
    tool.execute_query(
        "BEGIN; CREATE TABLE public.leak_tx(x int)",
        &[],
        &conn,
        None,
        false,
    )
    .await
    .expect("setup must leave a transaction open");
    let r = tool
        .execute_query(
            "SELECT to_regclass('public.leak_tx') IS NULL AS no_open_tx",
            &[],
            &conn,
            None,
            true,
        )
        .await
        .unwrap();
    assert_eq!(
        first_row(&r)["no_open_tx"],
        json!(true),
        "transaction leaked"
    );

    // The same with a comment before BEGIN.
    tool.execute_query(
        "-- load batch\nBEGIN; CREATE TABLE public.leak_tx2(x int)",
        &[],
        &conn,
        None,
        false,
    )
    .await
    .expect("setup must leave a transaction open");
    let r = tool
        .execute_query(
            "SELECT to_regclass('public.leak_tx2') IS NULL AS no_open_tx",
            &[],
            &conn,
            None,
            true,
        )
        .await
        .unwrap();
    assert_eq!(
        first_row(&r)["no_open_tx"],
        json!(true),
        "commented transaction leaked"
    );

    // An aborted transaction: the next query must still work.
    assert!(tool
        .execute_query("BEGIN; SELECT 1/0", &[], &conn, None, false)
        .await
        .is_err());
    assert!(tool
        .execute_query(PID_SP, &[], &conn, None, true)
        .await
        .is_ok());
    // A failing statement outside an explicit transaction is discarded too.
    assert!(tool
        .execute_query("SELECT 1/0", &[], &conn, None, true)
        .await
        .is_err());
    assert!(tool
        .execute_query(PID_SP, &[], &conn, None, true)
        .await
        .is_ok());
}

#[tokio::test]
#[ignore = "needs a TLS-only PostgreSQL (tests/fixtures/pg-tls/run-live.sh)"]
async fn tool_config_fields_and_key_value_dsn() {
    let e = env_or_skip!();
    let ctx = ExecutionContext::default();
    // Component fields + explicit TLS fields.
    let config: ToolConfig = serde_json::from_value(json!({
        "kind": "postgres",
        "query": SSL_QUERY,
        "host": e.host,
        "port": e.port.parse::<u16>().unwrap(),
        "user": e.user,
        "password": e.password,
        "database": e.db,
        "sslmode": "verify-full",
        "sslrootcert": e.ca,
    }))
    .unwrap();
    let result = PostgresTool::new().execute(&config, &ctx).await.unwrap();
    assert_eq!(result.data.unwrap()["rows"][0]["ssl"], json!(true));

    // key=value DSN with libpq-only parameters.
    let q = |s: &str| format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'"));
    let dsn = format!(
        "host={} port={} user={} password={} dbname={} sslmode=verify-full sslrootcert={}",
        q(&e.host),
        e.port,
        q(&e.user),
        q(&e.password),
        q(&e.db),
        q(&e.ca)
    );
    assert!(ssl_in_use(&dsn).await.unwrap());
}

#[tokio::test]
#[ignore = "needs a TLS-only PostgreSQL (tests/fixtures/pg-tls/run-live.sh)"]
async fn transfer_postgres_side_uses_verify_full() {
    let e = env_or_skip!();
    let ok = e.url(&e.host, &format!("sslmode=verify-full&{}", e.ca_param()));
    let suffix = std::process::id();
    let (src, dst) = (format!("tls_src_{suffix}"), format!("tls_dst_{suffix}"));
    let pg = PostgresTool::new();
    pg.execute_query(
        &format!(
            "DROP TABLE IF EXISTS {src}; DROP TABLE IF EXISTS {dst}; \
             CREATE TABLE {src} (id INT PRIMARY KEY, name TEXT); \
             CREATE TABLE {dst} (id INT PRIMARY KEY, name TEXT); \
             INSERT INTO {src} VALUES (1, 'a'), (2, 'b')"
        ),
        &[],
        &ok,
        None,
        true,
    )
    .await
    .unwrap();

    let transfer = |target: String| {
        serde_json::from_value::<ToolConfig>(json!({
            "kind": "transfer",
            "source": {"type": "postgres", "connection": ok,
                       "query": format!("SELECT id, name FROM {src} ORDER BY id")},
            "target": {"type": "postgres", "connection": target, "table": dst},
        }))
        .unwrap()
    };
    let ctx = ExecutionContext::default();
    let result = TransferTool::new()
        .execute(&transfer(ok.clone()), &ctx)
        .await;
    let wrong = e.url(
        &e.wrong_host,
        &format!("sslmode=verify-full&{}", e.ca_param()),
    );
    let refused = TransferTool::new().execute(&transfer(wrong), &ctx).await;
    let count = pg
        .execute_query(
            &format!("SELECT count(*) AS n FROM {dst}"),
            &[],
            &ok,
            None,
            true,
        )
        .await;
    let _ = pg
        .execute_query(
            &format!("DROP TABLE IF EXISTS {src}; DROP TABLE IF EXISTS {dst}"),
            &[],
            &ok,
            None,
            true,
        )
        .await;

    let result = result.unwrap();
    assert!(result.is_success(), "{:?}", result.error);
    assert_eq!(count.unwrap().data.unwrap()["rows"][0]["n"], json!(2));
    // The target write connects itself (not through the pool): a host the
    // certificate does not cover must fail there too.
    let refused = match refused {
        Ok(r) => r.error.unwrap_or_default(),
        Err(err) => err.to_string(),
    };
    assert!(refused.to_lowercase().contains("certificate"), "{refused}");
}
