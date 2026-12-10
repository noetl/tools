//! PostgreSQL query execution tool.

use async_trait::async_trait;
use base64::Engine as _;
use deadpool_postgres::{Manager, ManagerConfig, Pool, RecyclingMethod, Runtime};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use tokio_postgres::types::{FromSql, ToSql, Type};

use crate::context::ExecutionContext;
use crate::error::ToolError;
use crate::registry::{Tool, ToolConfig};
use crate::result::ToolResult;
use crate::template::TemplateEngine;
use crate::tools::postgres_tls::{append_ssl_params, component_url, PgTarget, PgTlsOptions};

/// PostgreSQL tool configuration.
///
/// TLS: `sslmode` / `sslrootcert` / `sslcert` / `sslkey` follow libpq (see
/// `postgres_tls`).  They may also be given as `connection_string` parameters;
/// the fields here win.  With no `sslmode` anywhere the connection stays
/// plaintext, as it always has.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PostgresConfig {
    /// SQL to execute. Canonical v10 playbooks use `command:`; `query:`
    /// is accepted as an alias for the same field so both shapes parse.
    #[serde(alias = "command")]
    pub query: String,

    /// Query parameters.
    #[serde(default)]
    pub params: Vec<serde_json::Value>,

    /// Connection string (e.g., "postgresql://user:pass@host/db").
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connection_string: Option<String>,

    /// Host (alternative to connection_string).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,

    /// Port (default: 5432).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub port: Option<u16>,

    /// Database name.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,

    /// Username.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user: Option<String>,

    /// Password (or credential name).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub password: Option<String>,

    /// Schema to set search_path.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schema: Option<String>,

    /// libpq `sslmode`: disable | allow | prefer | require | verify-ca |
    /// verify-full.  Unset = plaintext (the historical behaviour).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sslmode: Option<String>,

    /// PEM file of trusted roots (or `system`: bundled webpki + OS store).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sslrootcert: Option<String>,

    /// PEM client certificate (with `sslkey`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sslcert: Option<String>,

    /// PEM client private key (PKCS#1, PKCS#8 or SEC1).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sslkey: Option<String>,

    /// Whether to return results as JSON objects (default: true).
    #[serde(default = "default_as_objects")]
    pub as_objects: bool,
}

fn default_as_objects() -> bool {
    true
}

/// Match a PostgreSQL dollar-quote tag starting at `chars[i]` (which must be
/// `$`). Returns the full opening/closing tag (e.g. `$$` or `$func$`) when the
/// `$` begins a valid dollar-quote delimiter — a `$`, optional identifier
/// (letters / digits / `_`, not starting with a digit), then a closing `$`.
/// Returns `None` for a bare `$` or a positional parameter like `$1`.
fn match_dollar_tag(chars: &[char], i: usize) -> Option<String> {
    if chars.get(i) != Some(&'$') {
        return None;
    }
    let mut j = i + 1;
    // A tag identifier may not start with a digit (so `$1` is a param, not a tag).
    if let Some(&first) = chars.get(j) {
        if first.is_ascii_digit() {
            return None;
        }
    }
    while let Some(&c) = chars.get(j) {
        if c.is_alphanumeric() || c == '_' {
            j += 1;
        } else {
            break;
        }
    }
    if chars.get(j) == Some(&'$') {
        Some(chars[i..=j].iter().collect())
    } else {
        None
    }
}

/// Split a SQL string into individual statements on top-level semicolons,
/// ignoring semicolons inside single-quoted string literals (and the `''`
/// escape sequence) and inside dollar-quoted blocks (`$$ … $$` / `$tag$ … $tag$`,
/// e.g. a plpgsql function body or a `DO` block). Trailing empty fragments are
/// dropped. Used to support canonical v10 multi-statement `command:` blocks on
/// tools whose normal execution path only accepts a single prepared statement.
fn split_sql_statements(sql: &str) -> Vec<String> {
    let chars: Vec<char> = sql.chars().collect();
    let mut statements = Vec::new();
    let mut current = String::new();
    let mut in_single = false;
    let mut dollar_tag: Option<String> = None;
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        // Inside a dollar-quoted block: only the matching close tag ends it;
        // semicolons and single quotes are inert.
        if let Some(tag) = &dollar_tag {
            if c == '$' {
                if let Some(close) = match_dollar_tag(&chars, i) {
                    if &close == tag {
                        current.push_str(&close);
                        i += close.chars().count();
                        dollar_tag = None;
                        continue;
                    }
                }
            }
            current.push(c);
            i += 1;
            continue;
        }
        match c {
            '\'' => {
                // `''` inside a string literal is an escaped quote, not a close.
                if in_single && chars.get(i + 1) == Some(&'\'') {
                    current.push('\'');
                    current.push('\'');
                    i += 2;
                    continue;
                }
                in_single = !in_single;
                current.push(c);
                i += 1;
            }
            '$' if !in_single => {
                if let Some(open) = match_dollar_tag(&chars, i) {
                    current.push_str(&open);
                    i += open.chars().count();
                    dollar_tag = Some(open);
                } else {
                    current.push(c);
                    i += 1;
                }
            }
            // `-- line comment` (outside a string / dollar block): copy the
            // comment verbatim through end-of-line WITHOUT interpreting its
            // characters.  Without this, an apostrophe in a comment (e.g.
            // `-- reset this facility's rows`) flips `in_single` and every
            // later `;` is swallowed as if inside a string literal, merging
            // statements into one — which then fails the extended protocol
            // with "cannot insert multiple commands into a prepared statement".
            '-' if !in_single && chars.get(i + 1) == Some(&'-') => {
                while i < chars.len() && chars[i] != '\n' {
                    current.push(chars[i]);
                    i += 1;
                }
            }
            ';' if !in_single => {
                if !current.trim().is_empty() {
                    statements.push(current.trim().to_string());
                }
                current.clear();
                i += 1;
            }
            _ => {
                current.push(c);
                i += 1;
            }
        }
    }
    if !current.trim().is_empty() {
        statements.push(current.trim().to_string());
    }
    statements
}

/// Pool-map key: SHA-256 of the normalized connection parameters, password
/// and TLS options included ([`PgTarget::pool_key`]).  The map never holds a
/// connection string or password.
type PoolKey = [u8; 32];

struct PoolEntry {
    pool: Pool,
    last_used: Instant,
    /// Access counter value at the last use (LRU order).
    seq: u64,
}

/// Connection pools by [`PoolKey`], optionally bounded (LRU) and expiring
/// pools idle for longer than a TTL.  Times are passed in so tests can drive
/// the clock.
///
/// Expiry is lazy: idle pools are dropped when the cache is accessed (a pool
/// lookup or [`PoolCache::len`]), not by a background sweep.
///
/// Evicted (and cleared) pools are only removed and dropped, never
/// `close()`d: a task that already took a clone (e.g. waiting in
/// `pool.get()`) finishes normally, and the pool's connections are released
/// when its last clone is dropped.
#[derive(Default)]
struct PoolCache {
    entries: HashMap<PoolKey, PoolEntry>,
    max_pools: Option<usize>,
    idle_ttl: Option<Duration>,
    seq: u64,
}

impl PoolCache {
    fn evict_idle(&mut self, now: Instant) {
        if let Some(ttl) = self.idle_ttl {
            self.entries
                .retain(|_, e| now.saturating_duration_since(e.last_used) <= ttl);
        }
    }

    fn get(&mut self, key: &PoolKey, now: Instant) -> Option<Pool> {
        self.evict_idle(now);
        self.seq += 1;
        let e = self.entries.get_mut(key)?;
        e.last_used = now;
        e.seq = self.seq;
        Some(e.pool.clone())
    }

    /// Insert `pool` unless another task got there first (then `pool`, which
    /// nobody else holds, is closed and the existing one returned).  Evicts
    /// LRU pools past the cap.
    fn insert(&mut self, key: PoolKey, pool: Pool, now: Instant) -> Pool {
        if let Some(existing) = self.get(&key, now) {
            pool.close();
            return existing;
        }
        if let Some(max) = self.max_pools {
            while self.entries.len() >= max.max(1) {
                let Some(lru) = self
                    .entries
                    .iter()
                    .min_by_key(|(_, e)| e.seq)
                    .map(|(k, _)| *k)
                else {
                    break;
                };
                self.entries.remove(&lru);
            }
        }
        self.seq += 1;
        self.entries.insert(
            key,
            PoolEntry {
                pool: pool.clone(),
                last_used: now,
                seq: self.seq,
            },
        );
        pool
    }

    fn clear(&mut self) {
        self.entries.clear();
    }

    /// Number of pools still live at `now` (expired ones are evicted first).
    fn len(&mut self, now: Instant) -> usize {
        self.evict_idle(now);
        self.entries.len()
    }
}

/// Pools recycle with deadpool's `Clean` method: before a pooled connection
/// is handed out again it runs `CLOSE ALL; SET SESSION AUTHORIZATION DEFAULT;
/// RESET ALL; UNLISTEN *; SELECT pg_advisory_unlock_all(); DISCARD TEMP;
/// DISCARD SEQUENCES`, so settings (e.g. `search_path` from `schema:`), role,
/// open cursors, LISTEN, advisory locks and temp tables never leak from one
/// query (or step, or run) to the next.  A connection that may still be inside
/// a transaction (the query failed, or it contains `BEGIN` / `START
/// TRANSACTION`) is not returned to the pool at all; see `execute_query`.
fn pool_manager_config() -> ManagerConfig {
    ManagerConfig {
        recycling_method: RecyclingMethod::Clean,
    }
}

/// Whether `query` may leave the session inside a transaction block.
///
/// Deliberately fail-safe: any `BEGIN` or `START TRANSACTION` word anywhere in
/// the text counts, whatever comments, quoting or `DO` blocks surround it, so
/// it never misses one.  A false positive only costs a reconnect (the
/// connection is dropped instead of being returned to the pool), as does any
/// `BEGIN … COMMIT` command.
fn may_open_transaction(query: &str) -> bool {
    let words: Vec<String> = query
        .split(|c: char| !(c.is_alphanumeric() || c == '_' || c == '$'))
        .filter(|w| !w.is_empty())
        .map(str::to_ascii_uppercase)
        .collect();
    words.iter().enumerate().any(|(i, w)| {
        w == "BEGIN" || (w == "START" && words.get(i + 1).is_some_and(|n| n == "TRANSACTION"))
    })
}

/// A pooled connection that goes back to the pool only when `reuse` was set
/// (the query finished and cannot have left a transaction open).  Otherwise,
/// including when the caller cancels the query future, it is taken out of
/// the pool and dropped, which closes it.
struct PooledConn {
    client: Option<deadpool_postgres::Object>,
    reuse: bool,
}

impl Drop for PooledConn {
    fn drop(&mut self) {
        if let Some(client) = self.client.take() {
            if !self.reuse {
                drop(deadpool_postgres::Object::take(client));
            }
        }
    }
}

/// PostgreSQL query execution tool.
///
/// `Clone` is cheap and clones share the pool cache, so one tool can be handed
/// to many tasks (it is `Send + Sync`).
#[derive(Clone)]
pub struct PostgresTool {
    pools: Arc<Mutex<PoolCache>>,
    template_engine: Arc<TemplateEngine>,
}

impl PostgresTool {
    /// Create a new PostgreSQL tool.  The pool cache is unbounded and pools
    /// never expire.
    pub fn new() -> Self {
        Self {
            pools: Arc::default(),
            template_engine: Arc::new(TemplateEngine::new()),
        }
    }

    /// A tool whose pool cache keeps at most `max_pools` pools (least recently
    /// used evicted first; a value of 0 is treated as 1) and drops pools not
    /// used for longer than `idle_ttl`.  Expiry happens on access (each pool
    /// lookup and [`Self::pool_count`]), not via a background sweep, so an
    /// idle pool lingers until the tool is next used.
    /// Evicted pools are dropped from the cache, not closed: queries already
    /// holding one finish, and its connections go away with its last user.
    pub fn with_pool_cache(max_pools: usize, idle_ttl: Option<Duration>) -> Self {
        let tool = Self::new();
        {
            let mut cache = tool.cache();
            cache.max_pools = Some(max_pools);
            cache.idle_ttl = idle_ttl;
        }
        tool
    }

    /// Forget every cached pool (dropped, not closed: queries in flight
    /// finish; new queries create fresh pools, re-reading certificate files).
    pub fn clear_pools(&self) {
        self.cache().clear();
    }

    /// Number of cached pools, after evicting any past their idle TTL.
    pub fn pool_count(&self) -> usize {
        self.cache().len(Instant::now())
    }

    fn cache(&self) -> MutexGuard<'_, PoolCache> {
        // No code path panics while holding the lock, but a poisoned cache is
        // still usable.
        self.pools.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Get or create a connection pool for the given connection string.
    async fn get_pool(&self, connection_string: &str) -> Result<Pool, ToolError> {
        let target = PgTarget::parse(connection_string)?;
        let key = target.pool_key();
        if let Some(pool) = self.cache().get(&key, Instant::now()) {
            return Ok(pool);
        }

        // Built outside the lock: the TLS connector may read certificate files.
        let tls = target.tls.connector()?;
        let manager = Manager::from_config(target.config, tls, pool_manager_config());
        let pool = Pool::builder(manager)
            .runtime(Runtime::Tokio1)
            .build()
            .map_err(|e| ToolError::Database(format!("Failed to create pool: {}", e)))?;

        Ok(self.cache().insert(key, pool, Instant::now()))
    }

    /// Build connection string from config.
    fn build_connection_string(
        &self,
        config: &PostgresConfig,
        ctx: &ExecutionContext,
    ) -> Result<String, ToolError> {
        let tls = PgTlsOptions {
            sslmode: config.sslmode.clone(),
            sslrootcert: config.sslrootcert.clone(),
            sslcert: config.sslcert.clone(),
            sslkey: config.sslkey.clone(),
        };
        if let Some(ref conn_str) = config.connection_string {
            return append_ssl_params(conn_str, &tls);
        }

        let host = config.host.as_deref().unwrap_or("localhost");
        let port = config.port.unwrap_or(5432);
        let database = config.database.as_deref().unwrap_or("postgres");
        let user = config.user.as_deref().unwrap_or("postgres");

        // Try to get password from secrets or config
        let password = if let Some(ref pw) = config.password {
            // Check if it's a credential reference
            ctx.get_secret(pw)
                .map(|s| s.to_string())
                .unwrap_or_else(|| pw.clone())
        } else {
            String::new()
        };

        // Components are percent-encoded, so `@ / : ? #` in a password survive.
        let conn_str = component_url(user, &password, host, port.into(), database);
        append_ssl_params(&conn_str, &tls)
    }

    /// Execute a query and return results.
    pub async fn execute_query(
        &self,
        query: &str,
        params: &[serde_json::Value],
        connection_string: &str,
        schema: Option<&str>,
        as_objects: bool,
    ) -> Result<ToolResult, ToolError> {
        let start = std::time::Instant::now();

        let pool = self.get_pool(connection_string).await?;
        let client = pool.get().await.map_err(|e| match e {
            // Surface the cause (e.g. the TLS certificate error) from the
            // source chain; none of it carries the connection string.
            deadpool_postgres::PoolError::Backend(pg) => {
                ToolError::Database(format_pg_error("Failed to get connection", &pg))
            }
            other => ToolError::Database(format!("Failed to get connection: {other}")),
        })?;
        let mut conn = PooledConn {
            client: Some(client),
            reuse: false,
        };
        let client = conn.client.as_ref().expect("set above");

        let outcome = async {
            // Set search_path if schema specified
            if let Some(schema) = schema {
                client
                    .execute(&format!("SET search_path TO {}", schema), &[])
                    .await
                    .map_err(|e| ToolError::Database(format!("Failed to set schema: {}", e)))?;
            }

            // Convert params
            let pg_params: Vec<Box<dyn ToSql + Sync + Send>> =
                params.iter().map(|v| json_to_pg_param(v)).collect();

            let param_refs: Vec<&(dyn ToSql + Sync)> = pg_params
                .iter()
                .map(|p| p.as_ref() as &(dyn ToSql + Sync))
                .collect();

            // Multi-statement support (canonical v10: `CREATE …; INSERT …; SELECT …`
            // in a single `command:`). The extended protocol used by query()/execute()
            // rejects multiple statements ("cannot insert multiple commands into a
            // prepared statement"), so run every statement except the final one via
            // the simple protocol (batch_execute) and let the existing single-statement
            // path handle the last one (which may be a SELECT that returns rows).
            // Bound parameters can't ride the simple protocol, so this only fires when
            // there are none — multi-statement fixtures inline their values.
            let statements = if params.is_empty() {
                split_sql_statements(query)
            } else {
                vec![query.to_string()]
            };
            let effective_query: String = if statements.len() > 1 {
                let (last, leading) = statements.split_last().unwrap();
                let leading_sql = format!("{};", leading.join(";\n"));
                client.batch_execute(&leading_sql).await.map_err(|e| {
                    ToolError::Database(format_pg_error("Batch execute failed", &e))
                })?;
                last.clone()
            } else {
                query.to_string()
            };
            let query = effective_query.as_str();

            // Ask the server whether the statement produces rows (its row
            // description) instead of sniffing the SQL text: `INSERT/UPDATE/
            // DELETE ... RETURNING`, `VALUES`, `SHOW`, `TABLE t`, `EXPLAIN`
            // and a leading comment all return rows; DDL and plain DML do
            // not.  `query(&str)`/`execute(&str)` prepare the statement
            // themselves anyway, so preparing it here first costs no extra
            // round trip.  (A zero-column `SELECT FROM t` has an empty row
            // description and so reports `affected_rows`.)
            //
            // `leading_select` is the old text sniff.  It only keeps two
            // things stable for existing callers: the error prefix
            // ("Query failed" for SELECT/WITH, "Execute failed" otherwise,
            // whether prepare or execution fails), and the exact result
            // shape of a SELECT/WITH that returns rows.  (A WITH ... DELETE
            // without RETURNING or `SELECT ... INTO` has no row description
            // and now reports `affected_rows`.)
            // Every other statement that returns rows also carries
            // `affected_rows` (= `row_count`, which is what Postgres reports
            // for RETURNING), so callers that read `affected_rows` after an
            // `INSERT ... RETURNING` keep working.
            let leading_select = is_leading_select(query);
            let label = if leading_select {
                "Query failed"
            } else {
                "Execute failed"
            };
            let statement = client
                .prepare(query)
                .await
                .map_err(|e| ToolError::Database(format_pg_error(label, &e)))?;

            let result = if !statement.columns().is_empty() {
                let rows = client
                    .query(&statement, &param_refs)
                    .await
                    .map_err(|e| ToolError::Database(format_pg_error(label, &e)))?;
                let columns: Vec<String> = statement
                    .columns()
                    .iter()
                    .map(|c| c.name().to_string())
                    .collect();
                let values: Vec<Vec<serde_json::Value>> = rows
                    .iter()
                    .map(|row| {
                        (0..columns.len())
                            .map(|i| pg_value_to_json(row, i))
                            .collect()
                    })
                    .collect();
                let mut result = rows_result(&columns, values, as_objects);
                if !leading_select {
                    result["affected_rows"] = serde_json::json!(rows.len());
                }
                result
            } else {
                // No row description: report the affected row count.
                let affected = client
                    .execute(&statement, &param_refs)
                    .await
                    .map_err(|e| ToolError::Database(format_pg_error(label, &e)))?;

                serde_json::json!({
                    "affected_rows": affected
                })
            };
            Ok::<_, ToolError>(result)
        }
        .await;

        // A failed query may have left the session in an (aborted)
        // transaction, and an explicit BEGIN may still be open: never hand
        // such a connection to the next user (`PooledConn` drops it instead).
        conn.reuse = outcome.is_ok() && !may_open_transaction(query);
        drop(conn);
        let result = outcome?;

        let duration_ms = start.elapsed().as_millis() as u64;

        Ok(ToolResult::success(result).with_duration(duration_ms))
    }

    /// Parse PostgreSQL config from tool config.
    fn parse_config(
        &self,
        config: &ToolConfig,
        ctx: &ExecutionContext,
    ) -> Result<PostgresConfig, ToolError> {
        let template_ctx = ctx.to_template_context();
        let rendered_config = self
            .template_engine
            .render_value(&config.config, &template_ctx)?;

        serde_json::from_value(rendered_config)
            .map_err(|e| ToolError::Configuration(format!("Invalid postgres config: {}", e)))
    }
}

impl Default for PostgresTool {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Tool for PostgresTool {
    fn name(&self) -> &'static str {
        "postgres"
    }

    async fn execute(
        &self,
        config: &ToolConfig,
        ctx: &ExecutionContext,
    ) -> Result<ToolResult, ToolError> {
        let pg_config = self.parse_config(config, ctx)?;
        let connection_string = self.build_connection_string(&pg_config, ctx)?;

        tracing::debug!(
            // Length only: the rendered query may embed secrets (F5).
            query_len = pg_config.query.len(),
            params_count = pg_config.params.len(),
            schema = ?pg_config.schema,
            "Executing PostgreSQL query"
        );

        self.execute_query(
            &pg_config.query,
            &pg_config.params,
            &connection_string,
            pg_config.schema.as_deref(),
            pg_config.as_objects,
        )
        .await
    }
}

/// The pre-row-description text sniff: does the statement start with
/// `SELECT` or `WITH`?  Kept only for the error prefix and the exact
/// SELECT/WITH result shape (see `execute_query`).
fn is_leading_select(query: &str) -> bool {
    let q = query.trim_start();
    let head = q.chars().take(6).collect::<String>().to_uppercase();
    head.starts_with("SELECT") || head.starts_with("WITH")
}

/// The result of a statement that produces rows: `columns`, `rows` (objects
/// keyed by column name, or arrays in column order) and `row_count`.  No rows
/// keep the historical shape, `columns: []`.
fn rows_result(
    columns: &[String],
    rows: Vec<Vec<serde_json::Value>>,
    as_objects: bool,
) -> serde_json::Value {
    if rows.is_empty() {
        return serde_json::json!({ "columns": [], "rows": [], "row_count": 0 });
    }
    let row_count = rows.len();
    let json_rows: Vec<serde_json::Value> = rows
        .into_iter()
        .map(|values| {
            if as_objects {
                let obj: serde_json::Map<String, serde_json::Value> =
                    columns.iter().cloned().zip(values).collect();
                serde_json::Value::Object(obj)
            } else {
                serde_json::Value::Array(values)
            }
        })
        .collect();
    serde_json::json!({ "columns": columns, "rows": json_rows, "row_count": row_count })
}

/// Format a `tokio_postgres::Error` so the real server-side message
/// reaches the caller.
///
/// `tokio_postgres::Error`'s `Display` is terse — for a server-side
/// failure it renders just `"db error"`, hiding the actual SQLSTATE +
/// message (e.g. `syntax error at or near ")"`).  The detail lives in
/// the attached `DbError`.  Surface `severity: message (SQLSTATE code)`
/// plus `DETAIL` / `HINT` when present so operators see the real cause
/// in the event log instead of an opaque "Execute failed: db error".
fn format_pg_error(context: &str, e: &tokio_postgres::Error) -> String {
    if let Some(db) = e.as_db_error() {
        let mut msg = format!(
            "{}: {}: {} (SQLSTATE {})",
            context,
            db.severity(),
            db.message(),
            db.code().code()
        );
        if let Some(detail) = db.detail() {
            msg.push_str(&format!(" | DETAIL: {detail}"));
        }
        if let Some(hint) = db.hint() {
            msg.push_str(&format!(" | HINT: {hint}"));
        }
        msg
    } else {
        // Connection / protocol / type errors carry no DbError — the
        // Display + source chain is the most informative we have.
        let mut msg = format!("{context}: {e}");
        let mut src = std::error::Error::source(e);
        while let Some(inner) = src {
            msg.push_str(&format!(": {inner}"));
            src = inner.source();
        }
        msg
    }
}

/// Convert JSON value to PostgreSQL parameter.
fn json_to_pg_param(value: &serde_json::Value) -> Box<dyn ToSql + Sync + Send> {
    match value {
        serde_json::Value::Null => Box::new(Option::<String>::None),
        serde_json::Value::Bool(b) => Box::new(*b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Box::new(i)
            } else if let Some(f) = n.as_f64() {
                Box::new(f)
            } else {
                Box::new(n.to_string())
            }
        }
        serde_json::Value::String(s) => Box::new(s.clone()),
        _ => Box::new(value.to_string()),
    }
}

/// ISO-8601 string for a `timestamp without time zone` value.
///
/// No offset is appended — a tz-naive value carries no zone, so
/// stamping it `+00:00` (as `DateTime<Utc>::to_rfc3339` would) is a
/// lie.  `%.f` prints fractional seconds only when present, so a
/// whole-second value renders `2026-06-14T12:00:00` and a fractional
/// one `2026-06-14T12:00:00.500`.
fn naive_datetime_to_json(dt: chrono::NaiveDateTime) -> serde_json::Value {
    serde_json::json!(dt.format("%Y-%m-%dT%H:%M:%S%.f").to_string())
}

/// ISO-8601 date (`YYYY-MM-DD`).  `NaiveDate`'s `Display` already
/// emits the ISO shape.
fn naive_date_to_json(d: chrono::NaiveDate) -> serde_json::Value {
    serde_json::json!(d.to_string())
}

/// ISO-8601 time (`HH:MM:SS[.fff]`).  `NaiveTime`'s `Display` emits
/// the ISO shape, including fractional seconds when present.
fn naive_time_to_json(t: chrono::NaiveTime) -> serde_json::Value {
    serde_json::json!(t.to_string())
}

/// Decode the PostgreSQL `numeric` binary wire format into an exact
/// decimal string.
///
/// `tokio-postgres` has no built-in `FromSql` for `numeric` without a
/// `rust_decimal` / `bigdecimal` feature (neither is wired here), and
/// the binary form is lossless, so we decode it directly.  Layout
/// (all big-endian): `ndigits: i16`, `weight: i16`, `sign: u16`,
/// `dscale: u16`, then `ndigits` base-10000 digit groups (`i16`
/// each).  The reconstructed value is
/// `sign * Σ digit[i] * 10000^(weight - i)`, rendered with `dscale`
/// fractional decimal places.  Returns the string convention duckdb
/// already uses for `Value::Decimal` (decimal-as-string) so result
/// payloads stay consistent across tool kinds.
fn decode_pg_numeric(buf: &[u8]) -> Option<String> {
    if buf.len() < 8 {
        return None;
    }
    let ndigits = i16::from_be_bytes([buf[0], buf[1]]);
    let weight = i16::from_be_bytes([buf[2], buf[3]]);
    let sign = u16::from_be_bytes([buf[4], buf[5]]);
    let dscale = u16::from_be_bytes([buf[6], buf[7]]) as usize;

    // 0xC000 = NaN.  (0xD000/0xF000 = +/-Inf in PG 14+; surface as text.)
    match sign {
        0xC000 => return Some("NaN".to_string()),
        0xD000 => return Some("Infinity".to_string()),
        0xF000 => return Some("-Infinity".to_string()),
        _ => {}
    }

    let ndigits = ndigits as usize;
    if buf.len() < 8 + ndigits * 2 {
        return None;
    }
    let digits: Vec<i16> = (0..ndigits)
        .map(|i| {
            let off = 8 + i * 2;
            i16::from_be_bytes([buf[off], buf[off + 1]])
        })
        .collect();

    // Integer part: groups whose power (weight - i) >= 0.
    let mut int_str = String::new();
    if weight < 0 {
        int_str.push('0');
    } else {
        for i in 0..=weight {
            let g = digits.get(i as usize).copied().unwrap_or(0);
            if i == 0 {
                int_str.push_str(&g.to_string());
            } else {
                int_str.push_str(&format!("{g:04}"));
            }
        }
    }

    // Fractional part: groups whose power (weight - i) < 0.  When the
    // first stored group already sits below the point (weight < 0),
    // prepend the implied zero groups.
    let mut frac_str = String::new();
    let start_idx = if weight >= 0 {
        (weight + 1) as usize
    } else {
        for _ in 0..(-weight - 1) {
            frac_str.push_str("0000");
        }
        0
    };
    for d in digits.iter().skip(start_idx) {
        frac_str.push_str(&format!("{d:04}"));
    }
    // dscale is the authoritative display scale: pad or trim to it.
    if frac_str.len() < dscale {
        frac_str.push_str(&"0".repeat(dscale - frac_str.len()));
    }
    frac_str.truncate(dscale);

    let sign_str = if sign == 0x4000 { "-" } else { "" };
    if dscale == 0 {
        Some(format!("{sign_str}{int_str}"))
    } else {
        Some(format!("{sign_str}{int_str}.{frac_str}"))
    }
}

/// `FromSql` adapter that reads a `numeric`/`decimal` column as its
/// exact decimal string via [`decode_pg_numeric`].
struct PgNumericString(String);

impl<'a> FromSql<'a> for PgNumericString {
    fn from_sql(
        _ty: &Type,
        raw: &'a [u8],
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        decode_pg_numeric(raw)
            .map(PgNumericString)
            .ok_or_else(|| "failed to decode postgres numeric wire format".into())
    }

    fn accepts(ty: &Type) -> bool {
        matches!(*ty, Type::NUMERIC)
    }
}

/// Convert PostgreSQL row value to JSON.
///
/// The probe order is type-driven: `try_get` consults each candidate's
/// `FromSql::accepts` against the column's real OID before
/// deserializing, so a mismatched arm returns `Err(WrongType)` and
/// falls through cleanly.  A genuine SQL `NULL` is only `Ok(None)` on
/// the arm whose type matches the column, so NULL still renders
/// `Value::Null` rather than masking a missing arm.  Anything with no
/// matching arm lands on the trailing `Null` — that fall-through was
/// the bug behind noetl/ai-meta#95 for the temporal types below.
fn pg_value_to_json(row: &tokio_postgres::Row, idx: usize) -> serde_json::Value {
    // Try different types
    // tokio-postgres decoders are type-specific: i32/i64 do not accept INT2.
    // Without this arm every non-null SMALLINT silently became JSON null.
    if let Ok(v) = row.try_get::<_, Option<i16>>(idx) {
        return v
            .map(|n| serde_json::json!(n))
            .unwrap_or(serde_json::Value::Null);
    }
    if let Ok(v) = row.try_get::<_, Option<i64>>(idx) {
        return v
            .map(|n| serde_json::json!(n))
            .unwrap_or(serde_json::Value::Null);
    }
    if let Ok(v) = row.try_get::<_, Option<i32>>(idx) {
        return v
            .map(|n| serde_json::json!(n))
            .unwrap_or(serde_json::Value::Null);
    }
    if let Ok(v) = row.try_get::<_, Option<f64>>(idx) {
        return v
            .map(|n| serde_json::json!(n))
            .unwrap_or(serde_json::Value::Null);
    }
    if let Ok(v) = row.try_get::<_, Option<bool>>(idx) {
        return v
            .map(|b| serde_json::json!(b))
            .unwrap_or(serde_json::Value::Null);
    }
    if let Ok(v) = row.try_get::<_, Option<String>>(idx) {
        return v
            .map(|s| serde_json::json!(s))
            .unwrap_or(serde_json::Value::Null);
    }
    if let Ok(v) = row.try_get::<_, Option<serde_json::Value>>(idx) {
        return v.unwrap_or(serde_json::Value::Null);
    }
    // `timestamptz` — keeps the UTC offset (`+00:00`).
    if let Ok(v) = row.try_get::<_, Option<chrono::DateTime<chrono::Utc>>>(idx) {
        return v
            .map(|dt| serde_json::json!(dt.to_rfc3339()))
            .unwrap_or(serde_json::Value::Null);
    }
    // `timestamp without time zone` — the noetl/ai-meta#95 root cause:
    // a tz-naive value previously fell through to `Null` because only
    // the `DateTime<Utc>` arm above existed.
    if let Ok(v) = row.try_get::<_, Option<chrono::NaiveDateTime>>(idx) {
        return v.map(naive_datetime_to_json).unwrap_or(serde_json::Value::Null);
    }
    // `date`.
    if let Ok(v) = row.try_get::<_, Option<chrono::NaiveDate>>(idx) {
        return v.map(naive_date_to_json).unwrap_or(serde_json::Value::Null);
    }
    // `time`.
    if let Ok(v) = row.try_get::<_, Option<chrono::NaiveTime>>(idx) {
        return v.map(naive_time_to_json).unwrap_or(serde_json::Value::Null);
    }
    // `uuid` → hyphenated lowercase string.
    if let Ok(v) = row.try_get::<_, Option<uuid::Uuid>>(idx) {
        return v
            .map(|u| serde_json::json!(u.to_string()))
            .unwrap_or(serde_json::Value::Null);
    }
    // `numeric`/`decimal` → exact decimal string (no precision loss).
    if let Ok(v) = row.try_get::<_, Option<PgNumericString>>(idx) {
        return v
            .map(|n| serde_json::json!(n.0))
            .unwrap_or(serde_json::Value::Null);
    }
    // `bytea` → base64 string.
    if let Ok(v) = row.try_get::<_, Option<Vec<u8>>>(idx) {
        return v
            .map(|b| serde_json::json!(base64::engine::general_purpose::STANDARD.encode(b)))
            .unwrap_or(serde_json::Value::Null);
    }

    serde_json::Value::Null
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn is_leading_select_matches_the_old_sniff() {
        assert!(is_leading_select("  select 1"));
        assert!(is_leading_select("WITH x AS (SELECT 1) SELECT * FROM x"));
        assert!(!is_leading_select("INSERT INTO t VALUES (1) RETURNING id"));
        assert!(!is_leading_select("-- c\nSELECT 1"));
        assert!(!is_leading_select("VALUES (1)"));
        assert!(!is_leading_select(""));
    }

    #[test]
    fn rows_result_shapes_objects_arrays_and_no_rows() {
        let cols = vec!["id".to_string(), "status".to_string()];
        let rows = vec![
            vec![serde_json::json!(1), serde_json::json!("paid")],
            vec![serde_json::json!(2), serde_json::Value::Null],
        ];
        assert_eq!(
            rows_result(&cols, rows.clone(), true),
            serde_json::json!({
                "columns": ["id", "status"],
                "rows": [{"id": 1, "status": "paid"}, {"id": 2, "status": null}],
                "row_count": 2
            })
        );
        assert_eq!(
            rows_result(&cols, rows, false),
            serde_json::json!({
                "columns": ["id", "status"],
                "rows": [[1, "paid"], [2, null]],
                "row_count": 2
            })
        );
        assert_eq!(
            rows_result(&cols, vec![], true),
            serde_json::json!({"columns": [], "rows": [], "row_count": 0})
        );
    }

    #[test]
    fn rows_result_keeps_duplicate_column_names_in_arrays() {
        // `SELECT 1 AS a, 2 AS a`: objects keep the last value (as before),
        // arrays keep both.
        let cols = vec!["a".to_string(), "a".to_string()];
        let rows = vec![vec![serde_json::json!(1), serde_json::json!(2)]];
        assert_eq!(
            rows_result(&cols, rows.clone(), true)["rows"],
            serde_json::json!([{"a": 2}])
        );
        assert_eq!(
            rows_result(&cols, rows, false)["rows"],
            serde_json::json!([[1, 2]])
        );
    }

    #[test]
    fn test_postgres_config_deserialization() {
        let json = serde_json::json!({
            "query": "SELECT * FROM users WHERE id = $1",
            "params": [42],
            "connection_string": "postgresql://user:pass@localhost/db"
        });

        let config: PostgresConfig = serde_json::from_value(json).unwrap();
        assert_eq!(config.query, "SELECT * FROM users WHERE id = $1");
        assert_eq!(config.params.len(), 1);
        assert!(config.connection_string.is_some());
    }

    #[test]
    fn test_temporal_value_to_json() {
        // noetl/ai-meta#95: tz-naive temporal types previously fell
        // through to Null.  Pin each one's JSON shape.
        use chrono::{NaiveDate, NaiveTime};

        // `timestamp without time zone` — ISO-8601, NO offset suffix.
        let dt = NaiveDate::from_ymd_opt(2026, 6, 14)
            .unwrap()
            .and_hms_opt(12, 30, 45)
            .unwrap();
        assert_eq!(
            naive_datetime_to_json(dt),
            serde_json::json!("2026-06-14T12:30:45")
        );

        // Fractional seconds are preserved when present.
        let dt_frac = NaiveDate::from_ymd_opt(2026, 6, 14)
            .unwrap()
            .and_hms_milli_opt(12, 30, 45, 500)
            .unwrap();
        assert_eq!(
            naive_datetime_to_json(dt_frac),
            serde_json::json!("2026-06-14T12:30:45.500")
        );

        // `date`.
        assert_eq!(
            naive_date_to_json(NaiveDate::from_ymd_opt(2026, 6, 14).unwrap()),
            serde_json::json!("2026-06-14")
        );

        // `time`.
        assert_eq!(
            naive_time_to_json(NaiveTime::from_hms_opt(23, 59, 1).unwrap()),
            serde_json::json!("23:59:01")
        );
    }

    /// Build a PostgreSQL `numeric` binary wire buffer from its parts.
    fn pg_numeric_bytes(weight: i16, sign: u16, dscale: u16, digits: &[i16]) -> Vec<u8> {
        let mut b = Vec::new();
        b.extend_from_slice(&(digits.len() as i16).to_be_bytes());
        b.extend_from_slice(&weight.to_be_bytes());
        b.extend_from_slice(&sign.to_be_bytes());
        b.extend_from_slice(&dscale.to_be_bytes());
        for d in digits {
            b.extend_from_slice(&d.to_be_bytes());
        }
        b
    }

    #[test]
    fn test_decode_pg_numeric() {
        // Zero: ndigits=0.
        assert_eq!(decode_pg_numeric(&pg_numeric_bytes(0, 0, 0, &[])).unwrap(), "0");
        // 1.
        assert_eq!(decode_pg_numeric(&pg_numeric_bytes(0, 0, 0, &[1])).unwrap(), "1");
        // -1.
        assert_eq!(
            decode_pg_numeric(&pg_numeric_bytes(0, 0x4000, 0, &[1])).unwrap(),
            "-1"
        );
        // 1234.5678 — one integer group (weight 0) + one fraction group.
        assert_eq!(
            decode_pg_numeric(&pg_numeric_bytes(0, 0, 4, &[1234, 5678])).unwrap(),
            "1234.5678"
        );
        // 100000 — weight 1, single group 10 (10 * 10000^1).
        assert_eq!(
            decode_pg_numeric(&pg_numeric_bytes(1, 0, 0, &[10])).unwrap(),
            "100000"
        );
        // 0.5 — weight -1, group 5000, dscale 1.
        assert_eq!(
            decode_pg_numeric(&pg_numeric_bytes(-1, 0, 1, &[5000])).unwrap(),
            "0.5"
        );
        // 0.00005 — weight -2, group 5000, dscale 5.
        assert_eq!(
            decode_pg_numeric(&pg_numeric_bytes(-2, 0, 5, &[5000])).unwrap(),
            "0.00005"
        );
        // Trailing-zero padding to dscale: 100 stored at dscale 2 → "100.00".
        assert_eq!(
            decode_pg_numeric(&pg_numeric_bytes(0, 0, 2, &[100])).unwrap(),
            "100.00"
        );
        // NaN sentinel.
        assert_eq!(
            decode_pg_numeric(&pg_numeric_bytes(0, 0xC000, 0, &[])).unwrap(),
            "NaN"
        );
        // Truncated buffer → None, not a panic.
        assert!(decode_pg_numeric(&[0, 1, 0, 0]).is_none());
    }

    #[test]
    fn test_postgres_config_command_alias() {
        // Canonical v10 postgres steps use `command:` instead of `query:`.
        // The serde alias must accept it and map it to the same field.
        let json = serde_json::json!({
            "command": "DROP TABLE IF EXISTS t; CREATE TABLE t (id INT);"
        });
        let config: PostgresConfig = serde_json::from_value(json).unwrap();
        assert_eq!(
            config.query,
            "DROP TABLE IF EXISTS t; CREATE TABLE t (id INT);"
        );
    }

    #[test]
    fn test_split_sql_statements() {
        assert_eq!(split_sql_statements("SELECT 1").len(), 1);
        assert_eq!(split_sql_statements("SELECT 1;").len(), 1);
        let s = split_sql_statements(
            "DROP TABLE IF EXISTS t; CREATE TABLE t (id INT); INSERT INTO t VALUES (1);",
        );
        assert_eq!(s.len(), 3);
        assert!(s[0].starts_with("DROP"));
        // Semicolons inside single-quoted literals stay put.
        let s = split_sql_statements("INSERT INTO t VALUES ('a;b'); SELECT 1");
        assert_eq!(s.len(), 2);
        assert!(s[0].contains("'a;b'"));
        // Semicolons inside a dollar-quoted block (plpgsql body) are NOT splits.
        let s = split_sql_statements(
            "CREATE FUNCTION f() RETURNS void AS $$ BEGIN PERFORM 1; PERFORM 2; END; $$ LANGUAGE plpgsql; SELECT f();",
        );
        assert_eq!(s.len(), 2);
        assert!(s[0].contains("$$ BEGIN PERFORM 1; PERFORM 2; END; $$"));
        assert!(s[1].starts_with("SELECT f()"));
        // Tagged dollar-quote ($tag$ … $tag$) with inner semicolons.
        let s = split_sql_statements("DO $do$ BEGIN; END $do$; SELECT 1");
        assert_eq!(s.len(), 2);
        // A positional parameter `$1` is not a dollar-quote opener.
        let s = split_sql_statements("UPDATE t SET a = $1 WHERE id = 2; SELECT 1");
        assert_eq!(s.len(), 2);
        // A `--` line comment with an apostrophe must NOT flip string state —
        // otherwise the trailing `;` are swallowed and statements merge (the
        // PFT setup_facility_work failure).  noetl/ai-meta#100.
        let s = split_sql_statements(
            "INSERT INTO t VALUES (1);\n-- reset this facility's rows\nDELETE FROM t;\nSELECT count(*) FROM t;",
        );
        assert_eq!(s.len(), 3, "{s:?}");
        assert!(s[0].starts_with("INSERT"));
        assert!(s[1].contains("DELETE FROM t"));
        assert!(s[2].starts_with("-- reset") || s[2].contains("SELECT count"));
    }

    #[test]
    fn test_postgres_config_with_components() {
        let json = serde_json::json!({
            "query": "SELECT 1",
            "host": "db.example.com",
            "port": 5433,
            "database": "mydb",
            "user": "admin",
            "schema": "public"
        });

        let config: PostgresConfig = serde_json::from_value(json).unwrap();
        assert_eq!(config.host, Some("db.example.com".to_string()));
        assert_eq!(config.port, Some(5433));
        assert_eq!(config.database, Some("mydb".to_string()));
    }

    #[test]
    fn test_postgres_config_defaults() {
        let json = serde_json::json!({
            "query": "SELECT 1"
        });

        let config: PostgresConfig = serde_json::from_value(json).unwrap();
        assert!(config.params.is_empty());
        assert!(config.connection_string.is_none());
        assert!(config.as_objects);
    }

    #[test]
    fn test_build_connection_string() {
        let tool = PostgresTool::new();
        let ctx = ExecutionContext::default();

        let config = PostgresConfig {
            query: "SELECT 1".to_string(),
            params: vec![],
            connection_string: None,
            host: Some("localhost".to_string()),
            port: Some(5432),
            database: Some("testdb".to_string()),
            user: Some("testuser".to_string()),
            password: Some("testpass".to_string()),
            schema: None,
            sslmode: None,
            sslrootcert: None,
            sslcert: None,
            sslkey: None,
            as_objects: true,
        };

        let conn_str = tool.build_connection_string(&config, &ctx).unwrap();
        assert!(conn_str.contains("localhost"));
        assert!(conn_str.contains("testdb"));
        assert!(conn_str.contains("testuser"));
    }

    #[test]
    fn test_build_connection_string_encodes_credentials_and_tls() {
        let tool = PostgresTool::new();
        let ctx = ExecutionContext::default();
        let mut config: PostgresConfig = serde_json::from_value(serde_json::json!({
            "query": "SELECT 1",
            "host": "db.internal",
            "user": "svc",
            "password": "p@ss/w:rd?#",
            "database": "app",
            "sslmode": "verify-full",
            "sslrootcert": "/etc/ca.pem"
        }))
        .unwrap();
        let conn_str = tool.build_connection_string(&config, &ctx).unwrap();
        let target = PgTarget::parse(&conn_str).unwrap();
        assert_eq!(target.config.get_password(), Some(&b"p@ss/w:rd?#"[..]));
        assert_eq!(target.config.get_user(), Some("svc"));
        assert_eq!(target.config.get_dbname(), Some("app"));
        assert_eq!(target.config.get_ports(), &[5432]);
        assert_eq!(
            target.config.get_ssl_mode(),
            tokio_postgres::config::SslMode::Require
        );

        // Explicit fields override the connection string's own sslmode.
        config.connection_string =
            Some("postgresql://u:p@h/db?sslmode=disable&application_name=x".to_string());
        let target =
            PgTarget::parse(&tool.build_connection_string(&config, &ctx).unwrap()).unwrap();
        assert_eq!(
            target.config.get_ssl_mode(),
            tokio_postgres::config::SslMode::Require
        );
        assert_eq!(target.config.get_application_name(), Some("x"));

        // No sslmode anywhere: plaintext, as before.
        config.sslmode = None;
        config.sslrootcert = None;
        config.connection_string = Some("postgresql://u:p@h/db".to_string());
        let target =
            PgTarget::parse(&tool.build_connection_string(&config, &ctx).unwrap()).unwrap();
        assert_eq!(
            target.config.get_ssl_mode(),
            tokio_postgres::config::SslMode::Disable
        );
    }

    fn dummy_pool() -> Pool {
        let cfg: tokio_postgres::Config = "host=127.0.0.1 port=1 user=u".parse().unwrap();
        let manager = Manager::from_config(cfg, tokio_postgres::NoTls, ManagerConfig::default());
        Pool::builder(manager).build().unwrap()
    }

    #[test]
    fn pool_cache_evicts_least_recently_used() {
        let mut cache = PoolCache {
            max_pools: Some(2),
            ..Default::default()
        };
        let t = Instant::now();
        let p1 = cache.insert([1; 32], dummy_pool(), t);
        let p2 = cache.insert([2; 32], dummy_pool(), t);
        // Touch 1, so 2 is the least recently used.
        assert!(cache.get(&[1; 32], t).is_some());
        cache.insert([3; 32], dummy_pool(), t);
        assert_eq!(cache.entries.len(), 2);
        assert!(cache.entries.contains_key(&[1; 32]));
        assert!(!cache.entries.contains_key(&[2; 32]));
        // Evicted, not closed: a task still holding it keeps working.
        assert!(!p2.is_closed());
        assert_eq!(p2.status().max_size, p1.status().max_size);
        assert!(!p1.is_closed());

        // A racing insert for a cached key returns the cached pool.
        let dup = dummy_pool();
        let got = cache.insert([1; 32], dup.clone(), t);
        assert!(dup.is_closed());
        assert!(!got.is_closed());
        assert_eq!(cache.entries.len(), 2);
    }

    #[test]
    fn pool_cache_expires_idle_pools() {
        let mut cache = PoolCache {
            idle_ttl: Some(Duration::from_secs(10)),
            ..Default::default()
        };
        let t0 = Instant::now();
        let p1 = cache.insert([1; 32], dummy_pool(), t0);
        cache.insert([2; 32], dummy_pool(), t0 + Duration::from_secs(8));
        assert!(cache.get(&[2; 32], t0 + Duration::from_secs(10)).is_some());
        assert!(cache.entries.contains_key(&[1; 32]), "exactly at the TTL");
        assert!(cache.get(&[2; 32], t0 + Duration::from_secs(15)).is_some());
        assert!(!cache.entries.contains_key(&[1; 32]));
        assert!(!p1.is_closed(), "expired pools are dropped, not closed");
        assert!(cache.get(&[2; 32], t0 + Duration::from_secs(40)).is_none());
        assert!(cache.entries.is_empty());
    }

    #[test]
    fn transaction_openers_are_detected() {
        for q in [
            "BEGIN",
            "begin; insert into t values (1)",
            "SELECT 1; START TRANSACTION ISOLATION LEVEL SERIALIZABLE",
            "  Begin Work",
            "-- load batch\nBEGIN; INSERT INTO t VALUES (1)",
            "/* c */ BEGIN",
            "/* a /* b */ */ begin",
            "SELECT 1; -- c\nSTART TRANSACTION",
            "SELECT 1 AS \"it's\"; BEGIN",
            "SELECT E'a\\'b'; BEGIN",
            // Fail-safe false positives (cost: a reconnect).
            "DO $$ BEGIN PERFORM 1; END $$",
            "SELECT 'BEGIN'",
        ] {
            assert!(may_open_transaction(q), "{q}");
        }
        for q in [
            "INSERT INTO beginnings VALUES (1)",
            "START_REPLICATION",
            "SELECT begin_date FROM t",
            "COMMIT",
        ] {
            assert!(!may_open_transaction(q), "{q}");
        }
    }

    #[test]
    fn pool_cache_len_evicts_expired_pools() {
        let mut cache = PoolCache {
            idle_ttl: Some(Duration::from_secs(10)),
            ..Default::default()
        };
        let t0 = Instant::now();
        cache.insert([1; 32], dummy_pool(), t0);
        cache.insert([2; 32], dummy_pool(), t0 + Duration::from_secs(5));
        assert_eq!(cache.len(t0 + Duration::from_secs(10)), 2);
        assert_eq!(cache.len(t0 + Duration::from_secs(11)), 1);
        assert!(!cache.entries.contains_key(&[1; 32]));
        assert_eq!(cache.len(t0 + Duration::from_secs(16)), 0);
    }

    /// A pool dropped from the cache is not closed: `get()` still tries to
    /// connect (and fails only because nothing listens on port 1).
    async fn assert_still_usable(pool: &Pool) {
        assert!(!pool.is_closed());
        let got = tokio::time::timeout(Duration::from_secs(30), pool.get())
            .await
            .expect("pool.get() timed out");
        assert!(
            matches!(got, Err(deadpool_postgres::PoolError::Backend(_))),
            "{:?}",
            got.err()
        );
    }

    #[tokio::test]
    async fn pool_cache_keys_by_digest_and_clears() {
        fn assert_send_sync<T: Send + Sync + Clone + 'static>() {}
        assert_send_sync::<PostgresTool>();

        let tool = PostgresTool::new();
        // Pools are lazy: no server needed.
        let a = "postgresql://u:secret-a@127.0.0.1:1/db";
        tool.get_pool(a).await.unwrap();
        tool.get_pool(a).await.unwrap();
        assert_eq!(tool.pool_count(), 1);
        tool.get_pool("postgresql://u:secret-b@127.0.0.1:1/db")
            .await
            .unwrap();
        tool.get_pool("postgresql://u:secret-a@127.0.0.1:1/db?sslmode=require")
            .await
            .unwrap();
        assert_eq!(tool.pool_count(), 3);

        // Clones share the cache.
        let clone = tool.clone();
        clone.get_pool(a).await.unwrap();
        assert_eq!(clone.pool_count(), 3);

        let held = tool.get_pool(a).await.unwrap();
        tool.clear_pools();
        assert_eq!(clone.pool_count(), 0);
        assert_still_usable(&held).await;

        let bounded = PostgresTool::with_pool_cache(1, Some(Duration::from_secs(60)));
        let first = bounded.get_pool(a).await.unwrap();
        bounded
            .get_pool("postgresql://u:secret-b@127.0.0.1:1/db")
            .await
            .unwrap();
        assert_eq!(bounded.pool_count(), 1);
        assert_still_usable(&first).await;

        // Invalid sslmode is a configuration error that names no secret.
        let err = tool
            .get_pool("postgresql://u:secret-a@127.0.0.1:1/db?sslmode=strict")
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("sslmode") && !err.contains("secret-a"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn test_postgres_tool_interface() {
        let tool = PostgresTool::new();
        assert_eq!(tool.name(), "postgres");
    }
}
