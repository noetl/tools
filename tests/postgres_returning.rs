//! Real PostgreSQL: the `postgres` tool returns rows for every statement that
//! produces them (asked of the server, not sniffed from the SQL text), and
//! `affected_rows` for the rest.  Row-returning statements other than
//! SELECT/WITH also carry `affected_rows` (= `row_count`), so callers that
//! read it after `INSERT ... RETURNING` keep working.
//! Run with NOETL_TEST_POSTGRES_URL pointing at an isolated database:
//! cargo test --test postgres_returning -- --ignored
//! It creates one uniquely named table and drops it at the end.
use noetl_tools::tools::PostgresTool;
use serde_json::{json, Value};

async fn run(tool: &PostgresTool, url: &str, sql: &str, params: &[Value]) -> Value {
    tool.execute_query(sql, params, url, None, true)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .data
        .unwrap()
}

#[tokio::test]
#[ignore = "requires an explicitly configured isolated PostgreSQL database"]
async fn statements_that_produce_rows_return_them() {
    let url = std::env::var("NOETL_TEST_POSTGRES_URL")
        .expect("set NOETL_TEST_POSTGRES_URL to an isolated PostgreSQL database");
    let tool = PostgresTool::new();
    let table = format!(
        "noetl_returning_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .subsec_nanos()
    );
    let create = format!("CREATE TABLE {table} (id text PRIMARY KEY, status text NOT NULL)");
    assert_eq!(run(&tool, &url, &create, &[]).await, json!({"affected_rows": 0}));

    let outcome = async {
        // INSERT ... RETURNING with bound parameters.
        let r = run(
            &tool,
            &url,
            &format!("INSERT INTO {table} (id, status) VALUES ($1, $2) RETURNING id, status"),
            &[json!("AB-1"), json!("paid")],
        )
        .await;
        assert_eq!(
            r,
            json!({"columns": ["id", "status"], "rows": [{"id": "AB-1", "status": "paid"}], "row_count": 1, "affected_rows": 1})
        );
        // Upsert ... RETURNING.
        let r = run(
            &tool,
            &url,
            &format!(
                "insert into {table} (id, status) values ($1, $2) \
                 on conflict (id) do update set status = excluded.status returning status"
            ),
            &[json!("AB-1"), json!("shipped")],
        )
        .await;
        assert_eq!(r["rows"], json!([{"status": "shipped"}]));
        // ON CONFLICT DO NOTHING ... RETURNING that inserts nothing: the empty
        // rows shape, and still `affected_rows: 0` as before this change.
        let r = run(
            &tool,
            &url,
            &format!(
                "INSERT INTO {table} (id, status) VALUES ($1, $2) \
                 ON CONFLICT DO NOTHING RETURNING id"
            ),
            &[json!("AB-1"), json!("dup")],
        )
        .await;
        assert_eq!(
            r,
            json!({"columns": [], "rows": [], "row_count": 0, "affected_rows": 0})
        );
        // Plain INSERT: no row description, the affected row count.
        let r = run(
            &tool,
            &url,
            &format!("INSERT INTO {table} (id, status) VALUES ('AB-2', 'paid'), ('AB-3', 'paid')"),
            &[],
        )
        .await;
        assert_eq!(r, json!({"affected_rows": 2}));
        // UPDATE ... RETURNING (several rows), DELETE ... RETURNING (none).
        let r = run(
            &tool,
            &url,
            &format!("UPDATE {table} SET status = 'void' WHERE status = 'paid' RETURNING id"),
            &[],
        )
        .await;
        assert_eq!(r["row_count"], json!(2), "{r}");
        let r = run(
            &tool,
            &url,
            &format!("UPDATE {table} SET status = 'final' WHERE status = 'void' RETURNING id"),
            &[],
        )
        .await;
        assert_eq!(r["row_count"], json!(2), "{r}");
        let r = run(
            &tool,
            &url,
            &format!("DELETE FROM {table} WHERE id = 'nope' RETURNING id"),
            &[],
        )
        .await;
        assert_eq!(
            r,
            json!({"columns": [], "rows": [], "row_count": 0, "affected_rows": 0})
        );
        // Plain UPDATE: affected rows.
        let r = run(&tool, &url, &format!("UPDATE {table} SET status = 'x'"), &[]).await;
        assert_eq!(r, json!({"affected_rows": 3}));
        // SELECT/WITH keep their exact historical shape (no `affected_rows`).
        let r = run(&tool, &url, "SELECT 1 AS one", &[]).await;
        assert_eq!(r, json!({"columns": ["one"], "rows": [{"one": 1}], "row_count": 1}));
        let r = run(&tool, &url, &format!("SELECT id FROM {table} WHERE false"), &[]).await;
        assert_eq!(r, json!({"columns": [], "rows": [], "row_count": 0}));
        // A leading comment, VALUES, SHOW, TABLE: rows, whatever the prefix.
        let r = run(&tool, &url, "-- a comment first\nSELECT 1 AS one", &[]).await;
        assert_eq!(r["rows"], json!([{"one": 1}]));
        let r = run(&tool, &url, "VALUES (1, 'a'), (2, 'b')", &[]).await;
        assert_eq!(r["row_count"], json!(2));
        assert_eq!(r["columns"], json!(["column1", "column2"]));
        let r = run(&tool, &url, "SHOW server_version_num", &[]).await;
        assert_eq!(r["row_count"], json!(1), "{r}");
        let r = run(&tool, &url, &format!("TABLE {table}"), &[]).await;
        assert_eq!(r["row_count"], json!(3));
        // Multi-statement: the last statement decides the shape.
        let r = run(
            &tool,
            &url,
            &format!(
                "DELETE FROM {table} WHERE id = 'AB-3'; \
                 INSERT INTO {table} (id, status) VALUES ('AB-4', 'new') RETURNING id"
            ),
            &[],
        )
        .await;
        assert_eq!(r["rows"], json!([{"id": "AB-4"}]));
        // Error prefixes stay as before: "Execute failed" for non-SELECT,
        // "Query failed" for SELECT, also when the prepare step fails.
        let e = tool
            .execute_query("INSERT INTO noetl_no_such_table VALUES (1)", &[], &url, None, true)
            .await
            .unwrap_err()
            .to_string();
        assert!(e.contains("Execute failed"), "{e}");
        // ... and when execution (not prepare) fails: a duplicate key on
        // INSERT ... RETURNING.
        let e = tool
            .execute_query(
                &format!("INSERT INTO {table} (id, status) VALUES ('AB-4', 'x') RETURNING id"),
                &[],
                &url,
                None,
                true,
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(e.contains("Execute failed"), "{e}");
        let e = tool
            .execute_query("SELECT * FROM noetl_no_such_table", &[], &url, None, true)
            .await
            .unwrap_err()
            .to_string();
        assert!(e.contains("Query failed"), "{e}");
        // DDL: affected_rows 0, as before.
        let r = run(
            &tool,
            &url,
            &format!("ALTER TABLE {table} ADD COLUMN note text"),
            &[],
        )
        .await;
        assert_eq!(r, json!({"affected_rows": 0}));
        // Arrays shape.
        let arrays = tool
            .execute_query(
                &format!("DELETE FROM {table} WHERE id = 'AB-4' RETURNING id, status"),
                &[],
                &url,
                None,
                false,
            )
            .await
            .unwrap()
            .data
            .unwrap();
        assert_eq!(arrays["rows"], json!([["AB-4", "new"]]));
    };
    // Drop the table whatever happened.
    let result = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(outcome)).await;
    run(&tool, &url, &format!("DROP TABLE IF EXISTS {table}"), &[]).await;
    if let Err(p) = result {
        std::panic::resume_unwind(p);
    }
}
