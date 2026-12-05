//! Data transfer tool for moving data between database systems.
//!
//! # Write semantics
//!
//! * **Column order.**  Values bind positionally in *transfer column order*:
//!   the source `SELECT` column order for Postgres / DuckDB / Snowflake
//!   sources, and the target column names sorted alphabetically for HTTP
//!   sources (the `mapping` keys, or the first JSON row's keys).  `mapping` is
//!   a map with no order of its own, so the sort is what keeps the order (and
//!   therefore a custom `target.query`'s placeholders) deterministic.
//! * **`target.query`** replaces the generated statement (and may replace
//!   `target.table`).  Placeholders use the documented `%s` form, bound in
//!   transfer column order: Postgres gets `$1..$n` binds, DuckDB `?` binds, and
//!   Snowflake (no bind params over the SQL API) SQL-escaped literals.  `%%`
//!   is a literal `%`.  Explicit `$n` placeholders are also accepted (not
//!   mixed with `%s`).
//! * **`mode: upsert`** needs `target.key_columns` (alias `target.key`) or a
//!   custom `target.query`.  Postgres / DuckDB generate
//!   `INSERT ... ON CONFLICT (keys) DO UPDATE SET c = EXCLUDED.c`; Snowflake
//!   generates one `MERGE INTO ... USING (SELECT ...)` per chunk.
//! * **`mode: replace`** clears `target.table` even when the source returns no
//!   rows.  On Postgres (`TRUNCATE`) and DuckDB (`DELETE FROM`, the table is
//!   kept) the clear and every insert run in one transaction.  Snowflake runs
//!   `TRUNCATE TABLE` before the first chunk; it is not transactional there.
//! * **Append / upsert** commit one transaction per chunk on Postgres / DuckDB.

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

use crate::auth::AuthResolver;
use crate::context::ExecutionContext;
use crate::error::ToolError;
use crate::registry::{Tool, ToolConfig};
use crate::result::ToolResult;
use crate::template::TemplateEngine;

/// Transfer source type.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum SourceType {
    Snowflake,
    Postgres,
    #[serde(alias = "HTTP")]
    Http,
    DuckDb,
}

/// Transfer target type.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum TargetType {
    Snowflake,
    Postgres,
    DuckDb,
}

/// Transfer mode.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum TransferMode {
    /// Append to existing data.
    #[default]
    Append,
    /// Replace all data in target.
    Replace,
    /// Upsert on `target.key_columns` (or via a custom `target.query`).
    Upsert,
}

/// Source configuration for data transfer.
///
/// Credential fields (Snowflake `account`/`user`/`private_key`/`public_key`/…,
/// Postgres `host`/`port`/`user`/`password`/`database`) are NOT declared
/// explicitly — the worker's credential-alias resolver injects them into the
/// `source` object before this deserializes, and `#[serde(flatten)] extra`
/// captures whatever it injected.  Each per-backend transfer arm reads what it
/// needs from `extra` (e.g. by building a `SnowflakeConfig` / connection
/// string).  A leftover `auth:` / `credential:` key (if resolution was skipped)
/// also lands in `extra` and is ignored.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceConfig {
    /// Source type (snowflake, postgres, http, duckdb).
    #[serde(alias = "tool", alias = "kind")]
    #[serde(rename = "type")]
    pub source_type: SourceType,

    /// SQL query to fetch data from source.
    #[serde(default)]
    pub query: String,

    /// URL for HTTP sources.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,

    /// HTTP method for HTTP sources.
    #[serde(default = "default_http_method")]
    pub method: String,

    /// HTTP headers for HTTP sources.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub headers: Option<HashMap<String, String>>,

    /// JSON path for extracting data from HTTP response.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data_path: Option<String>,

    /// Connection string (for postgres/duckdb).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connection: Option<String>,

    /// Resolver-injected credential fields + any other backend-specific keys.
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

fn default_http_method() -> String {
    "GET".to_string()
}

/// Render a JSON value as a SQL literal for an inlined `INSERT ... VALUES`
/// (used writing to Snowflake, whose SQL API statements are generated rather
/// than parameterised).  Strings are single-quoted with `'` doubled; objects /
/// arrays are emitted as quoted JSON text (Snowflake parses these into VARIANT
/// on insert).
fn sql_literal(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::Null => "NULL".to_string(),
        serde_json::Value::Bool(b) => {
            if *b {
                "TRUE".to_string()
            } else {
                "FALSE".to_string()
            }
        }
        serde_json::Value::Number(n) => n.to_string(),
        serde_json::Value::String(s) => format!("'{}'", s.replace('\'', "''")),
        other => format!("'{}'", other.to_string().replace('\'', "''")),
    }
}

/// Coerce a Snowflake SQL-API cell (always a JSON string, or null) into the
/// text param the typed `$n::text::<udt>` cast expects.  Snowflake timestamps
/// arrive in an internal `<epoch_seconds>.<nanos> <tz_offset_minutes>` shape
/// that Postgres can't parse, so for timestamp columns we reformat to RFC3339
/// first.  Non-string values (from non-Snowflake callers) are stringified.
fn coerce_snowflake_value(udt: Option<&String>, value: serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Null => serde_json::Value::Null,
        serde_json::Value::String(s) => {
            if udt.map(|u| u.starts_with("timestamp")).unwrap_or(false) {
                if let Some(iso) = snowflake_timestamp_to_rfc3339(&s) {
                    return serde_json::Value::String(iso);
                }
            }
            serde_json::Value::String(s)
        }
        other => serde_json::Value::String(other.to_string()),
    }
}

/// Coerce a native JSON value from an HTTP source into the text param a typed
/// `$n::text::<udt>` cast expects.  HTTP JSON integers deserialize to Rust
/// `i64` (int8); tokio-postgres refuses to implicitly narrow `i64` -> `int4`,
/// so a source integer can't bind to an `INTEGER` target column.  Binding the
/// value as text and letting Postgres cast it (`'42'::text::int4`) sidesteps
/// the mismatch and generalises to numeric / bool / jsonb / timestamptz target
/// columns.  Strings pass through unchanged; objects / arrays stringify to JSON
/// text (which `::jsonb` parses); null stays null.
fn coerce_http_value(value: serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Null => serde_json::Value::Null,
        serde_json::Value::String(s) => serde_json::Value::String(s),
        other => serde_json::Value::String(other.to_string()),
    }
}

/// Convert Snowflake's internal timestamp string (`"<epoch_seconds>.<nanos>
/// <tz_offset_minutes>"`, e.g. `"1781494755.203000000 1020"`) to an RFC3339
/// UTC string a Postgres `timestamptz` accepts.  Returns `None` when the input
/// doesn't match that shape (already-ISO values pass through unchanged).
fn snowflake_timestamp_to_rfc3339(s: &str) -> Option<String> {
    let first = s.split_whitespace().next()?;
    let (secs_str, nanos_str) = match first.split_once('.') {
        Some((a, b)) => (a, b),
        None => (first, ""),
    };
    let secs: i64 = secs_str.parse().ok()?;
    let nanos: u32 = if nanos_str.is_empty() {
        0
    } else {
        let take = nanos_str.len().min(9);
        format!("{:0<9}", &nanos_str[..take]).parse().ok()?
    };
    chrono::DateTime::from_timestamp(secs, nanos).map(|dt| dt.to_rfc3339())
}

/// Build a Postgres connection string for a transfer endpoint from the explicit
/// `connection` string, an injected `connection_string`, or the discrete
/// host/port/user/password/database fields the credential resolver injects
/// (`apply_postgres` in the worker).  Mirrors `PostgresTool`'s own
/// connection-string shape.
fn pg_connection_string(
    connection: Option<&String>,
    extra: &serde_json::Map<String, serde_json::Value>,
) -> Result<String, ToolError> {
    if let Some(conn) = connection {
        return Ok(conn.clone());
    }
    let s = |k: &str| extra.get(k).and_then(|v| v.as_str());
    if let Some(conn) = s("connection_string") {
        return Ok(conn.to_string());
    }
    let host = s("host").ok_or_else(|| {
        ToolError::Configuration(
            "Postgres target requires a host or a connection string".to_string(),
        )
    })?;
    let user =
        s("user").ok_or_else(|| ToolError::Configuration("Postgres target requires a user".to_string()))?;
    let database = s("database")
        .or_else(|| s("dbname"))
        .ok_or_else(|| ToolError::Configuration("Postgres target requires a database".to_string()))?;
    // `port` may arrive as a JSON number or a string (keychain values are strings).
    let port = extra
        .get("port")
        .and_then(|v| v.as_u64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))
        .unwrap_or(5432);
    let conn = match s("password") {
        Some(pw) if !pw.is_empty() => {
            format!("postgresql://{}:{}@{}:{}/{}", user, pw, host, port, database)
        }
        _ => format!("postgresql://{}@{}:{}/{}", user, host, port, database),
    };
    Ok(conn)
}

/// Accept `"id"`, `"id, tenant"` or `["id", "tenant"]` for a column list.
fn deserialize_string_or_list<'de, D>(deserializer: D) -> Result<Option<Vec<String>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum OneOrMany {
        One(String),
        Many(Vec<String>),
    }
    let cols: Vec<String> = match Option::<OneOrMany>::deserialize(deserializer)? {
        None => return Ok(None),
        Some(OneOrMany::One(s)) => s.split(',').map(|c| c.trim().to_string()).collect(),
        Some(OneOrMany::Many(v)) => v.into_iter().map(|c| c.trim().to_string()).collect(),
    };
    let cols: Vec<String> = cols.into_iter().filter(|c| !c.is_empty()).collect();
    Ok(if cols.is_empty() { None } else { Some(cols) })
}

/// The user-supplied `target.query`, if set and non-blank.
fn custom_write_query(target: &TargetConfig) -> Option<&str> {
    target.query.as_deref().filter(|q| !q.trim().is_empty())
}

/// The configured `target.table`, if set and non-blank.
fn target_table(target: &TargetConfig) -> Option<&str> {
    target.table.as_deref().filter(|t| !t.trim().is_empty())
}

/// Reject configs the writers cannot honour.  Runs before any source read or
/// target write, so e.g. an upsert never silently degrades to a plain append.
fn validate_write_config(config: &TransferConfig) -> Result<(), ToolError> {
    if config.chunk_size == 0 {
        return Err(ToolError::Configuration(
            "Transfer chunk_size must be at least 1".to_string(),
        ));
    }
    let query = custom_write_query(&config.target);
    let table = target_table(&config.target);
    if query.is_none() && table.is_none() {
        return Err(ToolError::Configuration(
            "Transfer target requires target.table or a custom target.query".to_string(),
        ));
    }
    match config.mode {
        TransferMode::Upsert if query.is_none() && config.target.key_columns.is_none() => {
            Err(ToolError::Configuration(
                "Transfer mode 'upsert' requires target.key_columns (alias target.key) or a custom target.query"
                    .to_string(),
            ))
        }
        TransferMode::Replace if table.is_none() => Err(ToolError::Configuration(
            "Transfer mode 'replace' requires target.table (the table cleared before the load)"
                .to_string(),
        )),
        _ => Ok(()),
    }
}

/// Resolve the key columns for a generated upsert (None for other modes),
/// checking every key column is among the transferred columns.
fn resolve_key_columns<'a>(
    config: &'a TransferConfig,
    columns: &[String],
) -> Result<Option<&'a [String]>, ToolError> {
    if !matches!(config.mode, TransferMode::Upsert) {
        return Ok(None);
    }
    let keys = config.target.key_columns.as_deref().ok_or_else(|| {
        ToolError::Configuration(
            "Transfer mode 'upsert' requires target.key_columns (alias target.key) or a custom target.query"
                .to_string(),
        )
    })?;
    for k in keys {
        if !columns.iter().any(|c| c.eq_ignore_ascii_case(k)) {
            return Err(ToolError::Configuration(format!(
                "Upsert key column '{}' is not among the transferred columns ({})",
                k,
                columns.join(", ")
            )));
        }
    }
    Ok(Some(keys))
}

/// A positional placeholder in a custom `target.query`.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Placeholder {
    /// The documented `%s` form, carrying its 0-based position.
    Percent(usize),
    /// An explicit `$n` (1-based).
    Dollar(usize),
}

/// Walk `query` and hand every placeholder outside single- / double-quoted
/// text to `f`: `Some(s)` replaces it, `None` keeps it verbatim.  `%%` outside
/// quotes is the escaped literal `%` (psycopg convention).  Returns the
/// rewritten SQL plus the number of `%s` and `$n` placeholders seen.
fn rewrite_placeholders(
    query: &str,
    mut f: impl FnMut(Placeholder) -> Option<String>,
) -> (String, usize, usize) {
    let mut out = String::with_capacity(query.len());
    let mut chars = query.chars().peekable();
    let mut quote: Option<char> = None;
    let (mut percents, mut dollars) = (0usize, 0usize);
    while let Some(ch) = chars.next() {
        if let Some(q) = quote {
            if ch == q {
                quote = None;
            }
            out.push(ch);
            continue;
        }
        match ch {
            '\'' | '"' => {
                quote = Some(ch);
                out.push(ch);
            }
            '%' if chars.peek() == Some(&'%') => {
                chars.next();
                out.push('%');
            }
            '%' if chars.peek() == Some(&'s') => {
                chars.next();
                match f(Placeholder::Percent(percents)) {
                    Some(s) => out.push_str(&s),
                    None => out.push_str("%s"),
                }
                percents += 1;
            }
            '$' if chars.peek().is_some_and(|c| c.is_ascii_digit()) => {
                let mut digits = String::new();
                while let Some(&d) = chars.peek() {
                    if !d.is_ascii_digit() {
                        break;
                    }
                    digits.push(d);
                    chars.next();
                }
                dollars += 1;
                match digits.parse::<usize>().ok().and_then(|n| f(Placeholder::Dollar(n))) {
                    Some(s) => out.push_str(&s),
                    None => {
                        out.push('$');
                        out.push_str(&digits);
                    }
                }
            }
            _ => out.push(ch),
        }
    }
    (out, percents, dollars)
}

/// `%s` placeholders must not be mixed with `$n`, and there must be exactly
/// one `%s` per transferred column.
fn check_placeholder_counts(
    percents: usize,
    dollars: usize,
    columns: &[String],
) -> Result<(), ToolError> {
    if percents > 0 && dollars > 0 {
        return Err(ToolError::Configuration(
            "target.query mixes %s and $n placeholders; use one form".to_string(),
        ));
    }
    if percents > 0 && percents != columns.len() {
        return Err(ToolError::Configuration(format!(
            "target.query has {} %s placeholder(s) but the source returned {} column(s) ({}); \
             placeholders bind in source column order",
            percents,
            columns.len(),
            columns.join(", ")
        )));
    }
    Ok(())
}

/// How a backend binds positional parameters.
#[derive(Debug, Clone, Copy, PartialEq)]
enum BindStyle {
    /// Postgres: `$1..$n`.
    Dollar,
    /// DuckDB: `?` (DuckDB also accepts `$n`, which is passed through).
    Question,
}

/// Convert a custom `target.query`'s `%s` placeholders to the backend's bind
/// form.  Explicit `$n` placeholders are left as they are.
fn bind_custom_query(
    query: &str,
    style: BindStyle,
    columns: &[String],
) -> Result<String, ToolError> {
    let (sql, percents, dollars) = rewrite_placeholders(query, |ph| match ph {
        Placeholder::Percent(i) => Some(match style {
            BindStyle::Dollar => format!("${}", i + 1),
            BindStyle::Question => "?".to_string(),
        }),
        Placeholder::Dollar(_) => None,
    });
    check_placeholder_counts(percents, dollars, columns)?;
    Ok(sql)
}

/// Substitute a custom Snowflake statement's `%s` / `$n` placeholders with the
/// row's SQL literals (the Snowflake SQL API path has no bind params).
/// Placeholders inside quoted text and out-of-range `$n` are left alone.
fn substitute_literals(
    query: &str,
    columns: &[String],
    literals: &[String],
) -> Result<String, ToolError> {
    let (sql, percents, dollars) = rewrite_placeholders(query, |ph| match ph {
        Placeholder::Percent(i) => literals.get(i).cloned(),
        Placeholder::Dollar(n) => n.checked_sub(1).and_then(|i| literals.get(i)).cloned(),
    });
    check_placeholder_counts(percents, dollars, columns)?;
    Ok(sql)
}

/// Build the per-row write statement for a Postgres or DuckDB target (both
/// accept `ON CONFLICT ... DO UPDATE SET col = EXCLUDED.col`).  `placeholders`
/// are the already-rendered bind expressions, one per column.
fn build_insert_statement(
    target_table: &str,
    columns: &[String],
    placeholders: &[String],
    key_columns: Option<&[String]>,
) -> String {
    let mut stmt = format!(
        "INSERT INTO {} ({}) VALUES ({})",
        target_table,
        columns.join(", "),
        placeholders.join(", ")
    );
    if let Some(keys) = key_columns {
        let updates: Vec<String> = columns
            .iter()
            .filter(|c| !keys.iter().any(|k| k.eq_ignore_ascii_case(c)))
            .map(|c| format!("{c} = EXCLUDED.{c}"))
            .collect();
        stmt.push_str(&format!(" ON CONFLICT ({})", keys.join(", ")));
        if updates.is_empty() {
            stmt.push_str(" DO NOTHING");
        } else {
            stmt.push_str(&format!(" DO UPDATE SET {}", updates.join(", ")));
        }
    }
    stmt
}

/// The per-row statement a Postgres / DuckDB writer prepares: the custom
/// `target.query` (with `%s` converted to `style`), or a generated `INSERT` /
/// `INSERT ... ON CONFLICT` on `target.table`.  Fails (before any write) on a
/// bad key column or a placeholder-count mismatch.
fn row_statement(
    config: &TransferConfig,
    columns: &[String],
    placeholders: &[String],
    style: BindStyle,
) -> Result<String, ToolError> {
    if let Some(q) = custom_write_query(&config.target) {
        return bind_custom_query(q, style, columns);
    }
    let table = target_table(&config.target).ok_or_else(|| {
        ToolError::Configuration(
            "Transfer target requires target.table or a custom target.query".to_string(),
        )
    })?;
    let keys = resolve_key_columns(config, columns)?;
    Ok(build_insert_statement(table, columns, placeholders, keys))
}

/// `$1..$n` placeholders for a Postgres target.  A column with a known target
/// type gets `$n::text::<udt>` (its value is bound as text); others bind
/// natively as `$n`.
fn pg_placeholders(columns: &[String], col_types: &HashMap<String, String>) -> Vec<String> {
    columns
        .iter()
        .enumerate()
        .map(|(i, col)| match col_types.get(&col.to_lowercase()) {
            Some(udt) => format!("${}::text::{}", i + 1, udt),
            None => format!("${}", i + 1),
        })
        .collect()
}

/// Build one Snowflake `MERGE` upserting a chunk of rows (SQL literals) on
/// `keys`.  Rows repeating a key within the chunk keep only the last one, so
/// the MERGE never matches one target row twice.
fn build_snowflake_merge(
    target_table: &str,
    columns: &[String],
    rows: &[Vec<String>],
    keys: &[String],
) -> String {
    let key_idx: Vec<usize> = keys
        .iter()
        .filter_map(|k| columns.iter().position(|c| c.eq_ignore_ascii_case(k)))
        .collect();
    let mut seen = std::collections::HashSet::new();
    let mut deduped: Vec<&Vec<String>> = rows
        .iter()
        .rev()
        .filter(|r| seen.insert(key_idx.iter().map(|&i| r[i].clone()).collect::<Vec<_>>()))
        .collect();
    deduped.reverse();

    let selects: Vec<String> = deduped
        .iter()
        .map(|row| {
            let cols: Vec<String> = columns
                .iter()
                .zip(row.iter())
                .map(|(c, v)| format!("{v} AS {c}"))
                .collect();
            format!("SELECT {}", cols.join(", "))
        })
        .collect();
    let on: Vec<String> = keys.iter().map(|k| format!("tgt.{k} = src.{k}")).collect();
    let updates: Vec<String> = columns
        .iter()
        .filter(|c| !keys.iter().any(|k| k.eq_ignore_ascii_case(c)))
        .map(|c| format!("{c} = src.{c}"))
        .collect();
    let src_cols: Vec<String> = columns.iter().map(|c| format!("src.{c}")).collect();
    let mut stmt = format!(
        "MERGE INTO {} AS tgt USING ({}) AS src ON {}",
        target_table,
        selects.join(" UNION ALL "),
        on.join(" AND ")
    );
    if !updates.is_empty() {
        stmt.push_str(&format!(
            " WHEN MATCHED THEN UPDATE SET {}",
            updates.join(", ")
        ));
    }
    stmt.push_str(&format!(
        " WHEN NOT MATCHED THEN INSERT ({}) VALUES ({})",
        columns.join(", "),
        src_cols.join(", ")
    ));
    stmt
}

/// Build one multi-row Snowflake `INSERT` for a chunk of rows (SQL literals).
fn build_snowflake_insert(target_table: &str, columns: &[String], rows: &[Vec<String>]) -> String {
    let values: Vec<String> = rows
        .iter()
        .map(|r| format!("({})", r.join(", ")))
        .collect();
    format!(
        "INSERT INTO {} ({}) VALUES {}",
        target_table,
        columns.join(", "),
        values.join(", ")
    )
}

/// The statement batches a Snowflake target runs, in order.  For `replace`
/// the first batch is `TRUNCATE TABLE` (emitted even when the source is
/// empty); every following batch is one chunk: a single `MERGE` (upsert), a
/// single multi-row `INSERT`, or one custom `target.query` per row.  All
/// statements are built — and validated — before anything is executed.
fn snowflake_write_batches(
    config: &TransferConfig,
    columns: &[String],
    rows: &[Vec<String>],
) -> Result<Vec<Vec<String>>, ToolError> {
    let mut batches = Vec::new();
    let table = target_table(&config.target);
    if matches!(config.mode, TransferMode::Replace) {
        let table = table.ok_or_else(|| {
            ToolError::Configuration(
                "Transfer mode 'replace' requires target.table (the table cleared before the load)"
                    .to_string(),
            )
        })?;
        batches.push(vec![format!("TRUNCATE TABLE {table}")]);
    }
    if rows.is_empty() {
        return Ok(batches);
    }
    let chunk_size = config.chunk_size.max(1);
    if let Some(q) = custom_write_query(&config.target) {
        for chunk in rows.chunks(chunk_size) {
            batches.push(
                chunk
                    .iter()
                    .map(|r| substitute_literals(q, columns, r))
                    .collect::<Result<Vec<_>, _>>()?,
            );
        }
        return Ok(batches);
    }
    let table = table.ok_or_else(|| {
        ToolError::Configuration(
            "Transfer target requires target.table or a custom target.query".to_string(),
        )
    })?;
    let keys = resolve_key_columns(config, columns)?;
    for chunk in rows.chunks(chunk_size) {
        batches.push(vec![match keys {
            Some(k) => build_snowflake_merge(table, columns, chunk, k),
            None => build_snowflake_insert(table, columns, chunk),
        }]);
    }
    Ok(batches)
}

/// Pull `columns` out of a source row (via `mapping` target->source field
/// names when given), null for missing fields.
fn row_values(
    row: &serde_json::Value,
    columns: &[String],
    mapping: Option<&HashMap<String, String>>,
) -> Vec<serde_json::Value> {
    columns
        .iter()
        .map(|col| {
            let field = mapping
                .and_then(|m| m.get(col))
                .map(|s| s.as_str())
                .unwrap_or(col);
            row.get(field).cloned().unwrap_or(serde_json::Value::Null)
        })
        .collect()
}

/// Column names from a `PostgresTool` / `DuckdbTool` result.
fn result_columns(data: &serde_json::Value) -> Vec<String> {
    data["columns"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(|s| s.to_string()))
                .collect()
        })
        .unwrap_or_default()
}

/// JSON value -> Postgres bind param (same mapping `PostgresTool` uses).
fn json_to_pg_param(
    value: &serde_json::Value,
) -> Box<dyn tokio_postgres::types::ToSql + Sync + Send> {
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

/// Describe a tokio-postgres error (server message + SQLSTATE, or the source
/// chain for client-side errors).  Never includes the connection string.
fn pg_error(context: &str, e: &tokio_postgres::Error) -> ToolError {
    let msg = match e.as_db_error() {
        Some(db) => {
            let mut m = format!("{context}: {} (SQLSTATE {})", db.message(), db.code().code());
            if let Some(detail) = db.detail() {
                m.push_str(&format!(" | DETAIL: {detail}"));
            }
            m
        }
        None => {
            let mut m = format!("{context}: {e}");
            let mut src = std::error::Error::source(e);
            while let Some(inner) = src {
                m.push_str(&format!(": {inner}"));
                src = inner.source();
            }
            m
        }
    };
    ToolError::Database(msg)
}

/// Write `rows` to a Postgres target on one dedicated connection.  `replace`
/// truncates and inserts inside a single transaction (so an empty source still
/// clears the table, and a failed load leaves the old rows in place); append /
/// upsert commit one transaction per chunk.  `statement` is `None` only when
/// there are no rows.
async fn write_postgres(
    conn_str: &str,
    config: &TransferConfig,
    statement: Option<&str>,
    rows: &[Vec<serde_json::Value>],
) -> Result<(usize, usize), ToolError> {
    let (mut client, connection) = tokio_postgres::connect(conn_str, tokio_postgres::NoTls)
        .await
        .map_err(|e| pg_error("Failed to connect to the Postgres target", &e))?;
    let conn_task = tokio::spawn(async move {
        if let Err(e) = connection.await {
            tracing::warn!(error = %e, "transfer: Postgres target connection error");
        }
    });
    let result = write_postgres_on(&mut client, config, statement, rows).await;
    drop(client);
    let _ = conn_task.await;
    result
}

async fn write_postgres_on(
    client: &mut tokio_postgres::Client,
    config: &TransferConfig,
    statement: Option<&str>,
    rows: &[Vec<serde_json::Value>],
) -> Result<(usize, usize), ToolError> {
    async fn exec_row(
        tx: &tokio_postgres::Transaction<'_>,
        stmt: &tokio_postgres::Statement,
        row: &[serde_json::Value],
    ) -> Result<(), ToolError> {
        let params: Vec<_> = row.iter().map(json_to_pg_param).collect();
        let refs: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = params
            .iter()
            .map(|p| p.as_ref() as &(dyn tokio_postgres::types::ToSql + Sync))
            .collect();
        tx.execute(stmt, &refs)
            .await
            .map_err(|e| pg_error("Transfer write failed", &e))?;
        Ok(())
    }

    let chunk_size = config.chunk_size.max(1);
    let (mut rows_written, mut chunks) = (0, 0);
    if matches!(config.mode, TransferMode::Replace) {
        let table = target_table(&config.target).ok_or_else(|| {
            ToolError::Configuration("Transfer mode 'replace' requires target.table".to_string())
        })?;
        let tx = client
            .transaction()
            .await
            .map_err(|e| pg_error("Failed to begin transaction", &e))?;
        tx.batch_execute(&format!("TRUNCATE TABLE {table}"))
            .await
            .map_err(|e| pg_error("Failed to truncate the target table", &e))?;
        if let Some(sql) = statement {
            let stmt = tx
                .prepare(sql)
                .await
                .map_err(|e| pg_error("Failed to prepare the write statement", &e))?;
            for chunk in rows.chunks(chunk_size) {
                for row in chunk {
                    exec_row(&tx, &stmt, row).await?;
                }
                rows_written += chunk.len();
                chunks += 1;
            }
        }
        tx.commit()
            .await
            .map_err(|e| pg_error("Failed to commit the replace", &e))?;
    } else if let Some(sql) = statement {
        let stmt = client
            .prepare(sql)
            .await
            .map_err(|e| pg_error("Failed to prepare the write statement", &e))?;
        for chunk in rows.chunks(chunk_size) {
            let tx = client
                .transaction()
                .await
                .map_err(|e| pg_error("Failed to begin transaction", &e))?;
            for row in chunk {
                exec_row(&tx, &stmt, row).await?;
            }
            tx.commit()
                .await
                .map_err(|e| pg_error("Failed to commit a chunk", &e))?;
            rows_written += chunk.len();
            chunks += 1;
        }
    }
    Ok((rows_written, chunks))
}

/// JSON value -> DuckDB bind param (same mapping `DuckdbTool` uses).
#[cfg(feature = "duckdb-integration")]
fn json_to_duckdb_param(value: &serde_json::Value) -> Box<dyn duckdb::ToSql> {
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

/// Write `rows` to a DuckDB target.  `replace` runs `DELETE FROM` (the table
/// and its schema are kept) and every insert in one transaction, so an empty
/// source still clears the table; append / upsert commit one transaction per
/// chunk.  `statement` is `None` only when there are no rows.
#[cfg(feature = "duckdb-integration")]
fn write_duckdb(
    conn: &mut duckdb::Connection,
    config: &TransferConfig,
    statement: Option<&str>,
    rows: &[Vec<serde_json::Value>],
) -> Result<(usize, usize), ToolError> {
    fn db_err(context: &'static str) -> impl Fn(duckdb::Error) -> ToolError {
        move |e| ToolError::Database(format!("{context}: {e}"))
    }
    fn exec_rows(
        tx: &duckdb::Transaction<'_>,
        sql: &str,
        rows: &[Vec<serde_json::Value>],
    ) -> Result<(), ToolError> {
        let mut stmt = tx
            .prepare(sql)
            .map_err(db_err("Failed to prepare the write statement"))?;
        for row in rows {
            let params: Vec<Box<dyn duckdb::ToSql>> = row.iter().map(json_to_duckdb_param).collect();
            let refs: Vec<&dyn duckdb::ToSql> = params.iter().map(|p| p.as_ref()).collect();
            stmt.execute(refs.as_slice())
                .map_err(db_err("Transfer write failed"))?;
        }
        Ok(())
    }

    let chunk_size = config.chunk_size.max(1);
    let (mut rows_written, mut chunks) = (0, 0);
    if matches!(config.mode, TransferMode::Replace) {
        let table = target_table(&config.target).ok_or_else(|| {
            ToolError::Configuration("Transfer mode 'replace' requires target.table".to_string())
        })?;
        let tx = conn
            .transaction()
            .map_err(db_err("Failed to begin transaction"))?;
        tx.execute_batch(&format!("DELETE FROM {table}"))
            .map_err(db_err("Failed to clear the target table"))?;
        if let Some(sql) = statement {
            for chunk in rows.chunks(chunk_size) {
                exec_rows(&tx, sql, chunk)?;
                rows_written += chunk.len();
                chunks += 1;
            }
        }
        tx.commit().map_err(db_err("Failed to commit the replace"))?;
    } else if let Some(sql) = statement {
        for chunk in rows.chunks(chunk_size) {
            let tx = conn
                .transaction()
                .map_err(db_err("Failed to begin transaction"))?;
            exec_rows(&tx, sql, chunk)?;
            tx.commit().map_err(db_err("Failed to commit a chunk"))?;
            rows_written += chunk.len();
            chunks += 1;
        }
    }
    Ok((rows_written, chunks))
}

/// Target configuration for data transfer.  See [`SourceConfig`] for how
/// resolver-injected credential fields flow through `extra`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TargetConfig {
    /// Target type (snowflake, postgres, duckdb).
    #[serde(alias = "tool", alias = "kind")]
    #[serde(rename = "type")]
    pub target_type: TargetType,

    /// Target table name.  Optional when a custom `query` is given (required
    /// for `mode: replace`, which clears it).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub table: Option<String>,

    /// Custom per-row write statement (INSERT / UPSERT / MERGE / ...).  When
    /// set it replaces the generated statement for every `mode`, and may
    /// replace `table`.  Use the documented `%s` placeholders (`%%` for a
    /// literal `%`), one per transferred column, bound in transfer column
    /// order (the source SELECT order; sorted column names for HTTP sources):
    /// `$1..$n` binds on Postgres, `?` binds on DuckDB, and SQL-escaped
    /// literals on Snowflake.  Explicit `$n` placeholders also work.  On the
    /// HTTP/Snowflake -> Postgres paths typed columns bind as text, so give
    /// those placeholders an explicit cast (`%s::int4`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub query: Option<String>,

    /// Conflict key column(s) for `mode: upsert` when no custom `query` is
    /// given: `"id"`, `"id, tenant"` or a list.  Every key must be one of the
    /// transferred columns.  Postgres/DuckDB generate
    /// `INSERT ... ON CONFLICT (<keys>) DO UPDATE SET ...`; Snowflake
    /// generates a per-chunk `MERGE`.
    #[serde(
        default,
        alias = "key",
        deserialize_with = "deserialize_string_or_list",
        skip_serializing_if = "Option::is_none"
    )]
    pub key_columns: Option<Vec<String>>,

    /// Column mapping from target column to source field.  A map, so it has
    /// no order: HTTP-sourced columns are sorted by name.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mapping: Option<HashMap<String, String>>,

    /// Connection string (for postgres/duckdb).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connection: Option<String>,

    /// Resolver-injected credential fields + any other backend-specific keys.
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

/// Transfer tool configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransferConfig {
    /// Source configuration.
    pub source: SourceConfig,

    /// Target configuration.
    pub target: TargetConfig,

    /// Number of rows per batch (must be at least 1).
    #[serde(default = "default_chunk_size")]
    pub chunk_size: usize,

    /// Transfer mode.
    #[serde(default)]
    pub mode: TransferMode,
}

fn default_chunk_size() -> usize {
    1000
}

/// Transfer result data.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransferResultData {
    /// Transfer direction description.
    pub direction: String,

    /// Source type.
    pub source_type: String,

    /// Target type.
    pub target_type: String,

    /// Transfer mode used.
    pub mode: String,

    /// Number of rows transferred.
    pub rows_transferred: usize,

    /// Number of chunks processed.
    pub chunks_processed: usize,

    /// Target table name.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_table: Option<String>,

    /// Columns transferred.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub columns: Option<Vec<String>>,
}

impl TransferResultData {
    fn new(
        config: &TransferConfig,
        source: &str,
        target: &str,
        columns: Option<Vec<String>>,
        (rows_transferred, chunks_processed): (usize, usize),
    ) -> Self {
        Self {
            direction: format!("{source}_to_{target}"),
            source_type: source.to_string(),
            target_type: target.to_string(),
            mode: format!("{:?}", config.mode).to_lowercase(),
            rows_transferred,
            chunks_processed,
            target_table: config.target.table.clone(),
            columns,
        }
    }
}

/// Data transfer tool.
pub struct TransferTool {
    http_client: reqwest::Client,
    #[allow(dead_code)]
    auth_resolver: AuthResolver,
    template_engine: TemplateEngine,
}

impl TransferTool {
    /// Create a new transfer tool.
    pub fn new() -> Self {
        Self {
            http_client: crate::http_client::shared(),
            auth_resolver: AuthResolver::new(),
            template_engine: TemplateEngine::new(),
        }
    }

    /// Execute data transfer.
    pub async fn execute_transfer(
        &self,
        config: &TransferConfig,
        ctx: &ExecutionContext,
    ) -> Result<ToolResult, ToolError> {
        let start = std::time::Instant::now();

        // Validate before reading the source or touching the target.
        self.validate_transfer_direction(&config.source.source_type, &config.target.target_type)?;
        validate_write_config(config)?;

        // Execute transfer based on source/target types
        let result_data = match (&config.source.source_type, &config.target.target_type) {
            (SourceType::Postgres, TargetType::Postgres) => {
                self.transfer_postgres_to_postgres(config, ctx).await?
            }
            (SourceType::Http, TargetType::Postgres) => {
                self.transfer_http_to_postgres(config, ctx).await?
            }
            (SourceType::DuckDb, TargetType::Postgres) => {
                self.transfer_duckdb_to_postgres(config, ctx).await?
            }
            (SourceType::Postgres, TargetType::DuckDb) => {
                self.transfer_postgres_to_duckdb(config, ctx).await?
            }
            (SourceType::Snowflake, TargetType::Postgres) => {
                self.transfer_snowflake_to_postgres(config, ctx).await?
            }
            (SourceType::Postgres, TargetType::Snowflake) => {
                self.transfer_postgres_to_snowflake(config, ctx).await?
            }
            _ => {
                return Err(ToolError::Configuration(format!(
                    "Transfer from {:?} to {:?} is not yet implemented",
                    config.source.source_type, config.target.target_type
                )));
            }
        };

        let duration_ms = start.elapsed().as_millis() as u64;

        Ok(
            ToolResult::success(serde_json::to_value(&result_data).unwrap())
                .with_duration(duration_ms),
        )
    }

    /// Validate that the transfer direction is supported.
    fn validate_transfer_direction(
        &self,
        source: &SourceType,
        target: &TargetType,
    ) -> Result<(), ToolError> {
        let supported = matches!(
            (source, target),
            (SourceType::Postgres, TargetType::Postgres)
                | (SourceType::Http, TargetType::Postgres)
                | (SourceType::DuckDb, TargetType::Postgres)
                | (SourceType::Postgres, TargetType::DuckDb)
                | (SourceType::Snowflake, TargetType::Postgres)
                | (SourceType::Postgres, TargetType::Snowflake)
        );

        if !supported {
            return Err(ToolError::Configuration(format!(
                "Unsupported transfer direction: {:?} to {:?}",
                source, target
            )));
        }

        Ok(())
    }

    /// Read a Postgres source query: (rows, columns in SELECT order).
    async fn read_postgres_source(
        pg_tool: &crate::tools::postgres::PostgresTool,
        query: &str,
        conn: &str,
    ) -> Result<(Vec<serde_json::Value>, Vec<String>), ToolError> {
        let source_result = pg_tool.execute_query(query, &[], conn, None, true).await?;
        let data = source_result
            .data
            .ok_or_else(|| ToolError::Database("No data returned from source".to_string()))?;
        let rows = data["rows"]
            .as_array()
            .cloned()
            .ok_or_else(|| ToolError::Database("Invalid source data format".to_string()))?;
        Ok((rows, result_columns(&data)))
    }

    /// Transfer data from PostgreSQL to PostgreSQL.
    async fn transfer_postgres_to_postgres(
        &self,
        config: &TransferConfig,
        _ctx: &ExecutionContext,
    ) -> Result<TransferResultData, ToolError> {
        use crate::tools::postgres::PostgresTool;

        let source_conn = config.source.connection.as_ref().ok_or_else(|| {
            ToolError::Configuration("Source connection string required".to_string())
        })?;
        let target_conn = config.target.connection.as_ref().ok_or_else(|| {
            ToolError::Configuration("Target connection string required".to_string())
        })?;

        let pg_tool = PostgresTool::new();
        let (rows, columns) =
            Self::read_postgres_source(&pg_tool, &config.source.query, source_conn).await?;
        let params: Vec<Vec<serde_json::Value>> =
            rows.iter().map(|r| row_values(r, &columns, None)).collect();

        // Build (and validate) the write statement before touching the target.
        let statement = if params.is_empty() {
            None
        } else {
            let ph = pg_placeholders(&columns, &HashMap::new());
            Some(row_statement(config, &columns, &ph, BindStyle::Dollar)?)
        };
        let counts = write_postgres(target_conn, config, statement.as_deref(), &params).await?;
        Ok(TransferResultData::new(
            config,
            "postgres",
            "postgres",
            Some(columns),
            counts,
        ))
    }

    /// Transfer data from HTTP to PostgreSQL.
    async fn transfer_http_to_postgres(
        &self,
        config: &TransferConfig,
        _ctx: &ExecutionContext,
    ) -> Result<TransferResultData, ToolError> {
        use crate::tools::postgres::PostgresTool;

        let pg_tool = PostgresTool::new();

        // Get HTTP URL
        let url = config.source.url.as_ref().ok_or_else(|| {
            ToolError::Configuration("Source URL required for HTTP transfer".to_string())
        })?;

        // Assemble the target connection from the explicit `connection` string
        // or the credential fields the worker's alias resolver injects into
        // `target.extra` (host/port/user/password/database), mirroring the
        // snowflake->postgres path.  An alias-based `auth:` (e.g. `pg_local`)
        // never sets a literal `connection`, so requiring one here made every
        // aliased http->postgres transfer fail with "Target connection string
        // required".
        let target_conn =
            pg_connection_string(config.target.connection.as_ref(), &config.target.extra)?;

        // Fetch data from HTTP source
        let mut request = match config.source.method.to_uppercase().as_str() {
            "POST" => self.http_client.post(url),
            _ => self.http_client.get(url),
        };

        // Add headers
        if let Some(ref headers) = config.source.headers {
            for (k, v) in headers {
                request = request.header(k, v);
            }
        }

        let response = request
            .send()
            .await
            .map_err(|e| ToolError::Http(format!("HTTP request failed: {}", e)))?;

        let json_data: serde_json::Value = response
            .json()
            .await
            .map_err(|e| ToolError::Http(format!("Failed to parse JSON response: {}", e)))?;

        // Extract data using data_path if provided
        let data = if let Some(ref path) = config.source.data_path {
            extract_json_path(&json_data, path)?
        } else {
            json_data
        };

        // Convert to array
        let rows = match data {
            serde_json::Value::Array(arr) => arr,
            obj @ serde_json::Value::Object(_) => vec![obj],
            _ => {
                return Err(ToolError::Http(
                    "HTTP response data must be an array or object".to_string(),
                ))
            }
        };

        // Columns from mapping or first row, sorted so the column (and
        // positional bind) order is deterministic: `mapping` is a HashMap,
        // and a custom `target.query` binds its placeholders in this order.
        let mut columns: Vec<String> = if let Some(ref mapping) = config.target.mapping {
            mapping.keys().cloned().collect()
        } else {
            match rows.first() {
                Some(serde_json::Value::Object(obj)) => obj.keys().cloned().collect(),
                Some(_) => {
                    return Err(ToolError::Configuration(
                        "Cannot determine columns from HTTP data".to_string(),
                    ))
                }
                None => Vec::new(),
            }
        };
        columns.sort();

        // HTTP JSON values are natively typed (numbers -> i64, etc.).  Look up
        // the target column types so each placeholder can carry an explicit
        // `$n::text::<udt>` cast (text -> int4 / numeric / bool / jsonb /
        // timestamptz), mirroring the Snowflake->Postgres writer.  Without this
        // a JSON integer binds as `i64` and tokio-postgres rejects an `int4`
        // target column ("cannot convert between the Rust type `i64` and the
        // Postgres type `int4`").  Columns absent from the lookup fall back to a
        // plain `$n` native bind, preserving prior behaviour.
        let col_types = match target_table(&config.target) {
            Some(table) if !rows.is_empty() => {
                self.fetch_pg_column_types(&pg_tool, &target_conn, table)
                    .await?
            }
            _ => HashMap::new(),
        };

        let mapping = config.target.mapping.as_ref();
        let params: Vec<Vec<serde_json::Value>> = rows
            .iter()
            .map(|row| {
                columns
                    .iter()
                    .zip(row_values(row, &columns, mapping))
                    // Coerce to a text param only for columns we cast; leave
                    // untyped columns as a native bind.
                    .map(|(col, raw)| match col_types.get(&col.to_lowercase()) {
                        Some(_) => coerce_http_value(raw),
                        None => raw,
                    })
                    .collect()
            })
            .collect();

        let statement = if params.is_empty() {
            None
        } else {
            let ph = pg_placeholders(&columns, &col_types);
            Some(row_statement(config, &columns, &ph, BindStyle::Dollar)?)
        };
        let counts = write_postgres(&target_conn, config, statement.as_deref(), &params).await?;
        Ok(TransferResultData::new(
            config,
            "http",
            "postgres",
            Some(columns),
            counts,
        ))
    }

    /// Transfer data from Snowflake to PostgreSQL.
    ///
    /// Reads the source via the Snowflake tool (key-pair JWT auth + the SQL
    /// REST API), then writes the rows to Postgres with the shared
    /// transactional writer.  Credentials for both ends are injected into
    /// `source.extra` / `target.extra` by the worker's alias resolver.
    async fn transfer_snowflake_to_postgres(
        &self,
        config: &TransferConfig,
        _ctx: &ExecutionContext,
    ) -> Result<TransferResultData, ToolError> {
        use crate::tools::postgres::PostgresTool;
        use crate::tools::snowflake::{SnowflakeConfig, SnowflakeTool};

        // Build a SnowflakeConfig from the resolver-injected source fields +
        // the source query as the command.
        let mut sf_map = config.source.extra.clone();
        sf_map.insert(
            "command".to_string(),
            serde_json::Value::String(config.source.query.clone()),
        );
        let sf_config: SnowflakeConfig =
            serde_json::from_value(serde_json::Value::Object(sf_map)).map_err(|e| {
                ToolError::Configuration(format!("invalid Snowflake source config: {e}"))
            })?;

        let (rows, columns) = SnowflakeTool::new().query_rows(&sf_config).await?;

        let conn = pg_connection_string(config.target.connection.as_ref(), &config.target.extra)?;
        let pg_tool = PostgresTool::new();

        // Snowflake's SQL API returns every cell as a STRING.  Look up the
        // target column types so the INSERT can coerce each value with an
        // explicit `$n::text::<udt>` cast (text -> int4 / numeric / jsonb /
        // timestamptz, etc.); Snowflake timestamps need a Rust-side reformat
        // first (their internal `<epoch>.<nanos> <tzmin>` shape doesn't parse
        // as a Postgres timestamptz literal).
        let col_types = match target_table(&config.target) {
            Some(table) if !rows.is_empty() => {
                self.fetch_pg_column_types(&pg_tool, &conn, table).await?
            }
            _ => HashMap::new(),
        };

        let mapping = config.target.mapping.as_ref();
        let params: Vec<Vec<serde_json::Value>> = rows
            .iter()
            .map(|row| {
                columns
                    .iter()
                    .zip(row_values(row, &columns, mapping))
                    .map(|(col, raw)| coerce_snowflake_value(col_types.get(&col.to_lowercase()), raw))
                    .collect()
            })
            .collect();

        let statement = if params.is_empty() {
            None
        } else {
            let ph = pg_placeholders(&columns, &col_types);
            Some(row_statement(config, &columns, &ph, BindStyle::Dollar)?)
        };
        let counts = write_postgres(&conn, config, statement.as_deref(), &params).await?;
        Ok(TransferResultData::new(
            config,
            "snowflake",
            "postgres",
            Some(columns),
            counts,
        ))
    }

    /// Look up `column_name -> udt_name` (the Postgres internal type name, e.g.
    /// `int4` / `numeric` / `timestamptz` / `jsonb`) for a target table, so the
    /// Snowflake->Postgres writer can build typed casts.  Returns an empty map
    /// if the lookup yields nothing (the writer then falls back to plain `$n`).
    async fn fetch_pg_column_types(
        &self,
        pg_tool: &crate::tools::postgres::PostgresTool,
        conn: &str,
        target_table: &str,
    ) -> Result<HashMap<String, String>, ToolError> {
        let (schema, table) = match target_table.split_once('.') {
            Some((s, t)) => (
                Some(s.trim().trim_matches('"').to_string()),
                t.trim().trim_matches('"').to_string(),
            ),
            None => (None, target_table.trim().trim_matches('"').to_string()),
        };
        // Table/schema names are config values inlined the same way the INSERT
        // inlines `target_table`; single-quote-escape for safety.
        let esc = |s: &str| s.replace('\'', "''");
        let query = format!(
            "SELECT column_name, udt_name FROM information_schema.columns WHERE table_name = '{}'{}",
            esc(&table),
            schema
                .as_ref()
                .map(|s| format!(" AND table_schema = '{}'", esc(s)))
                .unwrap_or_default(),
        );
        let res = pg_tool.execute_query(&query, &[], conn, None, true).await?;
        let mut map = HashMap::new();
        if let Some(data) = res.data {
            if let Some(rows) = data["rows"].as_array() {
                for r in rows {
                    if let (Some(c), Some(u)) =
                        (r["column_name"].as_str(), r["udt_name"].as_str())
                    {
                        map.insert(c.to_lowercase(), u.to_string());
                    }
                }
            }
        }
        Ok(map)
    }

    /// Transfer data from PostgreSQL to Snowflake.
    ///
    /// Reads the source via the Postgres tool, then writes to Snowflake with
    /// generated statements carrying SQL-escaped literals (the Snowflake SQL
    /// REST API is not parameterised): one multi-row `INSERT` or `MERGE` per
    /// chunk, or the custom `target.query` once per row.  `replace` runs
    /// `TRUNCATE TABLE` first.  Each batch is its own request and a failed
    /// batch stops the transfer.  Credentials for both ends are injected into
    /// `source.extra` / `target.extra` by the worker.
    async fn transfer_postgres_to_snowflake(
        &self,
        config: &TransferConfig,
        _ctx: &ExecutionContext,
    ) -> Result<TransferResultData, ToolError> {
        use crate::tools::postgres::PostgresTool;
        use crate::tools::snowflake::{SnowflakeConfig, SnowflakeTool};

        let conn =
            pg_connection_string(config.source.connection.as_ref(), &config.source.extra)?;
        let pg_tool = PostgresTool::new();
        let (rows, columns) =
            Self::read_postgres_source(&pg_tool, &config.source.query, &conn).await?;

        let mapping = config.target.mapping.as_ref();
        let literal_rows: Vec<Vec<String>> = rows
            .iter()
            .map(|row| row_values(row, &columns, mapping).iter().map(sql_literal).collect())
            .collect();

        // Build (and validate) every statement before running any of them.
        let batches = snowflake_write_batches(config, &columns, &literal_rows)?;

        let sf_tool = SnowflakeTool::new();
        for (i, batch) in batches.into_iter().enumerate() {
            let mut sf_map = config.target.extra.clone();
            sf_map.insert(
                "commands".to_string(),
                serde_json::Value::Array(batch.into_iter().map(serde_json::Value::String).collect()),
            );
            let sf_config: SnowflakeConfig =
                serde_json::from_value(serde_json::Value::Object(sf_map)).map_err(|e| {
                    ToolError::Configuration(format!("invalid Snowflake target config: {e}"))
                })?;
            let sf_result = sf_tool.execute_commands(&sf_config).await?;
            if let Some(err) = sf_result.error {
                return Err(ToolError::Database(format!(
                    "Snowflake write failed in batch {}: {} ({})",
                    i + 1,
                    err,
                    sf_result
                        .data
                        .map(|d| d.to_string())
                        .unwrap_or_default()
                )));
            }
        }

        let chunks = literal_rows.len().div_ceil(config.chunk_size.max(1));
        Ok(TransferResultData::new(
            config,
            "postgres",
            "snowflake",
            Some(columns),
            (literal_rows.len(), chunks),
        ))
    }

    /// Transfer data from DuckDB to PostgreSQL.
    async fn transfer_duckdb_to_postgres(
        &self,
        config: &TransferConfig,
        _ctx: &ExecutionContext,
    ) -> Result<TransferResultData, ToolError> {
        use crate::tools::duckdb::DuckdbTool;

        let duckdb_tool = DuckdbTool::new();

        let db_path = config.source.connection.as_deref();
        let target_conn = config.target.connection.as_ref().ok_or_else(|| {
            ToolError::Configuration("Target connection string required".to_string())
        })?;

        // Fetch data from DuckDB
        let source_result = duckdb_tool.execute_query(&config.source.query, &[], db_path, true)?;
        let source_data = source_result
            .data
            .ok_or_else(|| ToolError::Database("No data returned from source".to_string()))?;
        let rows = source_data["rows"]
            .as_array()
            .ok_or_else(|| ToolError::Database("Invalid source data format".to_string()))?;
        let columns = result_columns(&source_data);
        let params: Vec<Vec<serde_json::Value>> =
            rows.iter().map(|r| row_values(r, &columns, None)).collect();

        let statement = if params.is_empty() {
            None
        } else {
            let ph = pg_placeholders(&columns, &HashMap::new());
            Some(row_statement(config, &columns, &ph, BindStyle::Dollar)?)
        };
        let counts = write_postgres(target_conn, config, statement.as_deref(), &params).await?;
        Ok(TransferResultData::new(
            config,
            "duckdb",
            "postgres",
            Some(columns),
            counts,
        ))
    }

    /// Transfer data from PostgreSQL to DuckDB.
    async fn transfer_postgres_to_duckdb(
        &self,
        config: &TransferConfig,
        _ctx: &ExecutionContext,
    ) -> Result<TransferResultData, ToolError> {
        use crate::tools::postgres::PostgresTool;

        let source_conn = config.source.connection.as_ref().ok_or_else(|| {
            ToolError::Configuration("Source connection string required".to_string())
        })?;

        let pg_tool = PostgresTool::new();
        let (rows, columns) =
            Self::read_postgres_source(&pg_tool, &config.source.query, source_conn).await?;
        let params: Vec<Vec<serde_json::Value>> =
            rows.iter().map(|r| row_values(r, &columns, None)).collect();

        let statement = if params.is_empty() {
            None
        } else {
            let ph = vec!["?".to_string(); columns.len()];
            Some(row_statement(config, &columns, &ph, BindStyle::Question)?)
        };

        #[cfg(feature = "duckdb-integration")]
        {
            let mut conn = match config.target.connection.as_deref() {
                Some(path) => duckdb::Connection::open(path),
                None => duckdb::Connection::open_in_memory(),
            }
            .map_err(|e| ToolError::Database(format!("Failed to open DuckDB target: {e}")))?;
            let counts = write_duckdb(&mut conn, config, statement.as_deref(), &params)?;
            Ok(TransferResultData::new(
                config,
                "postgres",
                "duckdb",
                Some(columns),
                counts,
            ))
        }
        #[cfg(not(feature = "duckdb-integration"))]
        {
            let _ = statement;
            // The stub returns the "rebuild with duckdb-integration" error.
            crate::tools::duckdb::DuckdbTool::new().execute_query("", &[], None, false)?;
            Err(ToolError::Configuration(
                "DuckDB transfer targets need the duckdb-integration feature".to_string(),
            ))
        }
    }

    /// Parse transfer config from tool config.
    fn parse_config(
        &self,
        config: &ToolConfig,
        ctx: &ExecutionContext,
    ) -> Result<TransferConfig, ToolError> {
        let template_ctx = ctx.to_template_context();
        let rendered_config = self
            .template_engine
            .render_value(&config.config, &template_ctx)?;

        serde_json::from_value(rendered_config)
            .map_err(|e| ToolError::Configuration(format!("Invalid transfer config: {}", e)))
    }
}

/// Extract nested value from JSON using dot notation path.
fn extract_json_path(json: &serde_json::Value, path: &str) -> Result<serde_json::Value, ToolError> {
    let mut current = json;

    for segment in path.split('.') {
        current = current.get(segment).ok_or_else(|| {
            ToolError::Http(format!("Path segment '{}' not found in JSON", segment))
        })?;
    }

    Ok(current.clone())
}

impl Default for TransferTool {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Tool for TransferTool {
    fn name(&self) -> &'static str {
        "transfer"
    }

    async fn execute(
        &self,
        config: &ToolConfig,
        ctx: &ExecutionContext,
    ) -> Result<ToolResult, ToolError> {
        let transfer_config = self.parse_config(config, ctx)?;

        tracing::debug!(
            source = ?transfer_config.source.source_type,
            target = ?transfer_config.target.target_type,
            mode = ?transfer_config.mode,
            chunk_size = transfer_config.chunk_size,
            "Executing data transfer"
        );

        self.execute_transfer(&transfer_config, ctx).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snowflake_timestamp_converts_to_rfc3339() {
        // The exact shape Snowflake's SQL API returns for TIMESTAMP_TZ(9).
        let iso = snowflake_timestamp_to_rfc3339("1781494755.203000000 1020").unwrap();
        assert!(iso.starts_with("2026-"), "{iso}");
        assert!(iso.contains("T"));
        // Fewer fractional digits still parse (right-padded to 9).
        assert!(snowflake_timestamp_to_rfc3339("1781494755.5").is_some());
        // No fractional / no offset.
        assert!(snowflake_timestamp_to_rfc3339("1781494755").is_some());
        // Non-Snowflake input falls through (caller keeps the original string).
        assert!(snowflake_timestamp_to_rfc3339("2026-06-15T00:00:00Z").is_none());
    }

    #[test]
    fn coerce_snowflake_value_casts_by_type() {
        let ts = "timestamptz".to_string();
        // timestamp string is reformatted
        let v = coerce_snowflake_value(Some(&ts), serde_json::json!("1781494755.203000000 1020"));
        assert!(v.as_str().unwrap().starts_with("2026-"));
        // numeric/text strings pass through unchanged
        let num = "numeric".to_string();
        assert_eq!(
            coerce_snowflake_value(Some(&num), serde_json::json!("100.50")),
            serde_json::json!("100.50")
        );
        // null stays null
        assert!(coerce_snowflake_value(Some(&num), serde_json::Value::Null).is_null());
    }

    #[test]
    fn coerce_http_value_binds_integers_as_text() {
        // JSON integer (the i64->int4 case from #183) -> text "42" so the
        // `$n::text::int4` cast narrows it Postgres-side.
        assert_eq!(
            coerce_http_value(serde_json::json!(42)),
            serde_json::json!("42")
        );
        // floats, bools -> their text form
        assert_eq!(
            coerce_http_value(serde_json::json!(100.5)),
            serde_json::json!("100.5")
        );
        assert_eq!(
            coerce_http_value(serde_json::json!(true)),
            serde_json::json!("true")
        );
        // objects / arrays stringify to JSON text for `::jsonb` targets
        assert_eq!(
            coerce_http_value(serde_json::json!({"k": 1})),
            serde_json::json!("{\"k\":1}")
        );
        // strings pass through unchanged; null stays null
        assert_eq!(
            coerce_http_value(serde_json::json!("hello")),
            serde_json::json!("hello")
        );
        assert!(coerce_http_value(serde_json::Value::Null).is_null());
    }

    #[test]
    fn test_transfer_config_deserialization() {
        let json = serde_json::json!({
            "source": {
                "type": "postgres",
                "query": "SELECT * FROM users",
                "connection": "postgres://localhost/source"
            },
            "target": {
                "type": "postgres",
                "table": "users_copy",
                "connection": "postgres://localhost/target"
            },
            "chunk_size": 500,
            "mode": "append"
        });

        let config: TransferConfig = serde_json::from_value(json).unwrap();
        assert_eq!(config.source.source_type, SourceType::Postgres);
        assert_eq!(config.target.target_type, TargetType::Postgres);
        assert_eq!(config.chunk_size, 500);
    }

    #[test]
    fn test_transfer_config_defaults() {
        let json = serde_json::json!({
            "source": {
                "type": "http",
                "url": "https://api.example.com/data",
                "query": ""
            },
            "target": {
                "type": "postgres",
                "table": "imported_data",
                "connection": "postgres://localhost/db"
            }
        });

        let config: TransferConfig = serde_json::from_value(json).unwrap();
        assert_eq!(config.chunk_size, 1000);
        assert!(matches!(config.mode, TransferMode::Append));
    }

    #[test]
    fn test_extract_json_path() {
        let json = serde_json::json!({
            "data": {
                "results": {
                    "items": [1, 2, 3]
                }
            }
        });

        let result = extract_json_path(&json, "data.results.items").unwrap();
        assert_eq!(result, serde_json::json!([1, 2, 3]));
    }

    #[test]
    fn test_extract_json_path_not_found() {
        let json = serde_json::json!({"data": {"items": []}});
        let result = extract_json_path(&json, "data.results");
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_transfer_tool_interface() {
        let tool = TransferTool::new();
        assert_eq!(tool.name(), "transfer");
    }

    #[test]
    fn pg_connection_string_prefers_literal_connection() {
        let mut extra = serde_json::Map::new();
        extra.insert("host".to_string(), serde_json::json!("db"));
        let conn = "postgresql://u:p@h:5432/d".to_string();
        assert_eq!(
            pg_connection_string(Some(&conn), &extra).unwrap(),
            "postgresql://u:p@h:5432/d"
        );
    }

    #[test]
    fn pg_connection_string_assembles_from_alias_fields() {
        // The credential resolver injects discrete host/port/user/password/
        // database fields into `target.extra` when the fixture uses an
        // alias-based `auth:` (e.g. `pg_local`) with no literal `connection`.
        let mut extra = serde_json::Map::new();
        extra.insert("host".to_string(), serde_json::json!("localhost"));
        // `port` may arrive as a JSON string (keychain values are strings).
        extra.insert("port".to_string(), serde_json::json!("54321"));
        extra.insert("user".to_string(), serde_json::json!("noetl"));
        extra.insert("password".to_string(), serde_json::json!("secret"));
        extra.insert("database".to_string(), serde_json::json!("demo"));

        let conn = pg_connection_string(None, &extra).unwrap();
        assert_eq!(conn, "postgresql://noetl:secret@localhost:54321/demo");
    }

    #[test]
    fn http_to_postgres_target_parses_alias_injected_fields() {
        // An http->postgres transfer with an alias-based `auth:` deserializes
        // with no literal `target.connection`; the resolver-injected fields
        // flow through `target.extra` and pg_connection_string assembles the
        // DSN.  Regression guard for "Target connection string required".
        let json = serde_json::json!({
            "source": {
                "type": "http",
                "url": "https://api.example.com/data",
                "method": "GET"
            },
            "target": {
                "type": "postgres",
                "table": "public.http_dst",
                "mapping": {"post_id": "id"},
                "host": "localhost",
                "port": 5432,
                "user": "noetl",
                "password": "pw",
                "database": "demo"
            }
        });

        let config: TransferConfig = serde_json::from_value(json).unwrap();
        assert!(config.target.connection.is_none());
        let conn =
            pg_connection_string(config.target.connection.as_ref(), &config.target.extra).unwrap();
        assert_eq!(conn, "postgresql://noetl:pw@localhost:5432/demo");
    }

    fn cols(names: &[&str]) -> Vec<String> {
        names.iter().map(|s| s.to_string()).collect()
    }

    /// A transfer config with an unreachable source, `target` as given.
    fn config_with(target: serde_json::Value, mode: &str) -> TransferConfig {
        serde_json::from_value(serde_json::json!({
            "source": {
                "type": "postgres",
                "query": "SELECT 1",
                "connection": "postgres://nobody@127.0.0.1:1/none"
            },
            "target": target,
            "mode": mode
        }))
        .unwrap()
    }

    fn upsert_config(target: serde_json::Value) -> TransferConfig {
        config_with(target, "upsert")
    }

    #[test]
    fn key_columns_accept_string_list_and_key_alias() {
        let c = upsert_config(serde_json::json!({
            "type": "postgres", "table": "t", "key_columns": "id"
        }));
        assert_eq!(c.target.key_columns, Some(cols(&["id"])));

        let c = upsert_config(serde_json::json!({
            "type": "postgres", "table": "t", "key_columns": "id, tenant"
        }));
        assert_eq!(c.target.key_columns, Some(cols(&["id", "tenant"])));

        let c = upsert_config(serde_json::json!({
            "type": "postgres", "table": "t", "key_columns": ["id", "tenant"]
        }));
        assert_eq!(c.target.key_columns, Some(cols(&["id", "tenant"])));

        let c = upsert_config(serde_json::json!({
            "type": "postgres", "table": "t", "key": ["id", "tenant"]
        }));
        assert_eq!(c.target.key_columns, Some(cols(&["id", "tenant"])));
        // The key must not leak into the credential `extra` map.
        assert!(!c.target.extra.contains_key("key"));

        let c = upsert_config(serde_json::json!({"type": "postgres", "table": "t"}));
        assert!(c.target.key_columns.is_none());

        // Invented names are not keys (they fall through to `extra`).
        let c = upsert_config(serde_json::json!({
            "type": "postgres", "table": "t", "upsert_key": "id"
        }));
        assert!(c.target.key_columns.is_none());
    }

    #[test]
    fn upsert_without_keys_or_query_is_rejected() {
        // Previously `mode: upsert` silently ran a plain INSERT.
        let c = upsert_config(serde_json::json!({"type": "postgres", "table": "t"}));
        let err = validate_write_config(&c).unwrap_err();
        assert!(matches!(err, ToolError::Configuration(_)), "{err}");
        assert!(err.to_string().contains("key_columns"), "{err}");

        // A custom target.query is enough on its own (and replaces the table).
        let c = upsert_config(serde_json::json!({
            "type": "postgres",
            "query": "INSERT INTO t (id) VALUES (%s) ON CONFLICT DO NOTHING"
        }));
        assert!(validate_write_config(&c).is_ok());

        // A blank query does not count.
        let c = upsert_config(serde_json::json!({
            "type": "postgres", "table": "t", "query": "   "
        }));
        assert!(validate_write_config(&c).is_err());

        // Non-upsert modes need neither.
        let c = config_with(serde_json::json!({"type": "postgres", "table": "t"}), "append");
        assert!(validate_write_config(&c).is_ok());
    }

    #[test]
    fn target_needs_table_or_query_and_replace_needs_table() {
        let c = config_with(serde_json::json!({"type": "postgres"}), "append");
        assert!(validate_write_config(&c).is_err());
        let c = config_with(
            serde_json::json!({"type": "postgres", "query": "INSERT INTO t VALUES (%s)"}),
            "replace",
        );
        let err = validate_write_config(&c).unwrap_err();
        assert!(err.to_string().contains("replace"), "{err}");
    }

    #[test]
    fn chunk_size_zero_is_rejected() {
        let mut c = config_with(serde_json::json!({"type": "postgres", "table": "t"}), "append");
        c.chunk_size = 0;
        let err = validate_write_config(&c).unwrap_err();
        assert!(matches!(err, ToolError::Configuration(_)), "{err}");
        assert!(err.to_string().contains("chunk_size"), "{err}");
    }

    #[tokio::test]
    async fn invalid_write_config_fails_before_reading_the_source() {
        // The source is unreachable: reading it would surface a Database
        // error.  A Configuration error proves validation ran first.
        let ctx = ExecutionContext::new(1, "transfer", "http://localhost:0");
        let tool = TransferTool::new();

        let c = upsert_config(serde_json::json!({
            "type": "postgres", "table": "t", "connection": "postgres://nobody@127.0.0.1:1/none"
        }));
        let err = tool.execute_transfer(&c, &ctx).await.unwrap_err();
        assert!(matches!(err, ToolError::Configuration(_)), "{err}");

        let mut c = config_with(
            serde_json::json!({
                "type": "postgres", "table": "t", "connection": "postgres://nobody@127.0.0.1:1/none"
            }),
            "append",
        );
        c.chunk_size = 0;
        let err = tool.execute_transfer(&c, &ctx).await.unwrap_err();
        assert!(matches!(err, ToolError::Configuration(_)), "{err}");
    }

    #[test]
    fn resolve_key_columns_checks_columns() {
        let c = upsert_config(serde_json::json!({
            "type": "postgres", "table": "t", "key_columns": "ID"
        }));
        // case-insensitive match
        assert_eq!(
            resolve_key_columns(&c, &cols(&["id", "name"])).unwrap(),
            Some(&cols(&["ID"])[..])
        );
        let err = resolve_key_columns(&c, &cols(&["name"])).unwrap_err();
        assert!(err.to_string().contains("'ID'"), "{err}");
        // ...and that surfaces through the statement builders, i.e. before
        // any write.
        assert!(row_statement(&c, &cols(&["name"]), &cols(&["$1"]), BindStyle::Dollar).is_err());
        assert!(snowflake_write_batches(&c, &cols(&["name"]), &[cols(&["'x'"])]).is_err());

        // Append mode ignores the key entirely.
        let mut c = c;
        c.mode = TransferMode::Append;
        assert_eq!(resolve_key_columns(&c, &cols(&["name"])).unwrap(), None);
    }

    #[test]
    fn postgres_statements() {
        let columns = cols(&["id", "name", "amount"]);
        let ph = cols(&["$1", "$2::text::numeric", "$3"]);
        assert_eq!(
            build_insert_statement("public.t", &columns, &ph, None),
            "INSERT INTO public.t (id, name, amount) VALUES ($1, $2::text::numeric, $3)"
        );
        let key = cols(&["id"]);
        assert_eq!(
            build_insert_statement("public.t", &columns, &ph, Some(&key)),
            "INSERT INTO public.t (id, name, amount) VALUES ($1, $2::text::numeric, $3) \
             ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name, amount = EXCLUDED.amount"
        );
        // Every column is part of the key -> nothing to update.
        let all = cols(&["id", "name", "amount"]);
        assert!(build_insert_statement("t", &columns, &ph, Some(&all))
            .ends_with("ON CONFLICT (id, name, amount) DO NOTHING"));

        // Through row_statement with typed placeholders.
        let mut types = HashMap::new();
        types.insert("amount".to_string(), "numeric".to_string());
        let c = upsert_config(serde_json::json!({
            "type": "postgres", "table": "t", "key_columns": "id"
        }));
        assert_eq!(
            row_statement(&c, &columns, &pg_placeholders(&columns, &types), BindStyle::Dollar)
                .unwrap(),
            "INSERT INTO t (id, name, amount) VALUES ($1, $2, $3::text::numeric) \
             ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name, amount = EXCLUDED.amount"
        );
    }

    #[test]
    fn duckdb_statements() {
        let columns = cols(&["id", "name", "amount"]);
        let qs = cols(&["?", "?", "?"]);
        let c = config_with(serde_json::json!({"type": "duckdb", "table": "t"}), "append");
        assert_eq!(
            row_statement(&c, &columns, &qs, BindStyle::Question).unwrap(),
            "INSERT INTO t (id, name, amount) VALUES (?, ?, ?)"
        );
        let c = upsert_config(serde_json::json!({
            "type": "duckdb", "table": "t", "key": "id"
        }));
        assert_eq!(
            row_statement(&c, &columns, &qs, BindStyle::Question).unwrap(),
            "INSERT INTO t (id, name, amount) VALUES (?, ?, ?) \
             ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name, amount = EXCLUDED.amount"
        );
    }

    #[test]
    fn percent_s_converts_per_backend() {
        let columns = cols(&["id", "name"]);
        let q = "INSERT INTO t (id, name) VALUES (%s, %s) \
                 ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name";
        // Postgres -> $n binds.
        assert_eq!(
            bind_custom_query(q, BindStyle::Dollar, &columns).unwrap(),
            "INSERT INTO t (id, name) VALUES ($1, $2) \
             ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name"
        );
        // DuckDB -> ? binds.
        assert_eq!(
            bind_custom_query(q, BindStyle::Question, &columns).unwrap(),
            "INSERT INTO t (id, name) VALUES (?, ?) \
             ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name"
        );
        // Snowflake -> escaped literals, the documented MERGE shape.
        let merge = "MERGE INTO target USING (SELECT %s AS id, %s AS name) AS source \
                     ON target.id = source.id \
                     WHEN MATCHED THEN UPDATE SET name = source.name \
                     WHEN NOT MATCHED THEN INSERT (id, name) VALUES (source.id, source.name)";
        assert_eq!(
            substitute_literals(merge, &columns, &cols(&["7", "'O''Brien'"])).unwrap(),
            "MERGE INTO target USING (SELECT 7 AS id, 'O''Brien' AS name) AS source \
             ON target.id = source.id \
             WHEN MATCHED THEN UPDATE SET name = source.name \
             WHEN NOT MATCHED THEN INSERT (id, name) VALUES (source.id, source.name)"
        );
        // Quoted %s and %% (literal percent) are not placeholders.
        assert_eq!(
            bind_custom_query(
                "INSERT INTO t (id, name) VALUES (%s, %s || '%s' || '100%%') -- 5 %% off",
                BindStyle::Dollar,
                &columns
            )
            .unwrap(),
            "INSERT INTO t (id, name) VALUES ($1, $2 || '%s' || '100%%') -- 5 % off"
        );
        // $n still works and passes through untouched on Postgres / DuckDB.
        assert_eq!(
            bind_custom_query("INSERT INTO t VALUES ($1, $2)", BindStyle::Dollar, &columns)
                .unwrap(),
            "INSERT INTO t VALUES ($1, $2)"
        );
        // Wrong %s count and mixed forms are configuration errors.
        assert!(bind_custom_query("INSERT INTO t VALUES (%s)", BindStyle::Dollar, &columns)
            .is_err());
        assert!(
            bind_custom_query("INSERT INTO t VALUES (%s, $2)", BindStyle::Dollar, &columns)
                .is_err()
        );
    }

    #[test]
    fn substitute_literals_dollar_form() {
        let columns: Vec<String> = (1..=10).map(|i| format!("c{i}")).collect();
        let lits: Vec<String> = (1..=10).map(|i| i.to_string()).collect();
        // $10 is not mistaken for $1 followed by 0.
        assert_eq!(
            substitute_literals("VALUES ($1, $2, $10)", &columns, &lits).unwrap(),
            "VALUES (1, 2, 10)"
        );
        // Out-of-range and quoted `$n` are left untouched.
        assert_eq!(
            substitute_literals("SELECT $11, '$1', $1", &columns, &lits).unwrap(),
            "SELECT $11, '$1', 1"
        );
        // A literal that itself contains `$2` / `%s` is not re-substituted.
        let lits = cols(&["'cost $2 %s'", "'x'"]);
        assert_eq!(
            substitute_literals("INSERT INTO t VALUES (%s, %s)", &cols(&["a", "b"]), &lits)
                .unwrap(),
            "INSERT INTO t VALUES ('cost $2 %s', 'x')"
        );
    }

    #[test]
    fn snowflake_merge_per_chunk() {
        let columns = cols(&["id", "name"]);
        let rows = vec![cols(&["1", "'a''b'"]), cols(&["2", "'c'"]), cols(&["1", "'z'"])];
        assert_eq!(
            build_snowflake_merge("DB.S.T", &columns, &rows, &cols(&["id"])),
            // The repeated key 1 keeps its last row only.
            "MERGE INTO DB.S.T AS tgt USING (SELECT 2 AS id, 'c' AS name UNION ALL \
             SELECT 1 AS id, 'z' AS name) AS src \
             ON tgt.id = src.id WHEN MATCHED THEN UPDATE SET name = src.name \
             WHEN NOT MATCHED THEN INSERT (id, name) VALUES (src.id, src.name)"
        );
        // All-key: insert-only MERGE.
        let m = build_snowflake_merge("T", &columns, &rows, &cols(&["id", "name"]));
        assert!(!m.contains("WHEN MATCHED"), "{m}");
        assert!(m.contains("ON tgt.id = src.id AND tgt.name = src.name"), "{m}");
    }

    #[test]
    fn snowflake_batches_per_mode() {
        let columns = cols(&["id", "name"]);
        let rows = vec![cols(&["1", "'a'"]), cols(&["2", "'b'"]), cols(&["3", "'c'"])];

        // Append: one multi-row INSERT per chunk.
        let mut c = config_with(serde_json::json!({"type": "snowflake", "table": "T"}), "append");
        c.chunk_size = 2;
        assert_eq!(
            snowflake_write_batches(&c, &columns, &rows).unwrap(),
            vec![
                vec!["INSERT INTO T (id, name) VALUES (1, 'a'), (2, 'b')".to_string()],
                vec!["INSERT INTO T (id, name) VALUES (3, 'c')".to_string()],
            ]
        );

        // Replace: TRUNCATE before the first chunk.
        c.mode = TransferMode::Replace;
        let b = snowflake_write_batches(&c, &columns, &rows).unwrap();
        assert_eq!(b[0], vec!["TRUNCATE TABLE T".to_string()]);
        assert_eq!(b.len(), 3);

        // Upsert: one MERGE per chunk.
        let mut c = upsert_config(serde_json::json!({
            "type": "snowflake", "table": "T", "key_columns": "id"
        }));
        c.chunk_size = 2;
        let b = snowflake_write_batches(&c, &columns, &rows).unwrap();
        assert_eq!(b.len(), 2);
        assert!(b.iter().all(|batch| batch.len() == 1 && batch[0].starts_with("MERGE INTO T")));

        // Custom %s query: one statement per row, grouped per chunk, and it
        // may stand in for target.table.
        let mut c = config_with(
            serde_json::json!({"type": "snowflake", "query": "INSERT INTO X VALUES (%s, %s)"}),
            "append",
        );
        c.chunk_size = 2;
        assert_eq!(
            snowflake_write_batches(&c, &columns, &rows).unwrap(),
            vec![
                vec![
                    "INSERT INTO X VALUES (1, 'a')".to_string(),
                    "INSERT INTO X VALUES (2, 'b')".to_string()
                ],
                vec!["INSERT INTO X VALUES (3, 'c')".to_string()],
            ]
        );
    }

    #[test]
    fn snowflake_replace_with_empty_source_still_truncates() {
        let c = config_with(serde_json::json!({"type": "snowflake", "table": "T"}), "replace");
        assert_eq!(
            snowflake_write_batches(&c, &[], &[]).unwrap(),
            vec![vec!["TRUNCATE TABLE T".to_string()]]
        );
        // Append with nothing to write runs nothing.
        let c = config_with(serde_json::json!({"type": "snowflake", "table": "T"}), "append");
        assert!(snowflake_write_batches(&c, &[], &[]).unwrap().is_empty());
    }

    #[test]
    fn custom_write_query_ignores_blank() {
        let mut c = upsert_config(serde_json::json!({"type": "postgres", "table": "t"}));
        assert!(custom_write_query(&c.target).is_none());
        c.target.query = Some(" \n".to_string());
        assert!(custom_write_query(&c.target).is_none());
        c.target.query = Some("INSERT INTO t VALUES ($1)".to_string());
        assert_eq!(
            custom_write_query(&c.target),
            Some("INSERT INTO t VALUES ($1)")
        );
    }

    #[test]
    fn test_transfer_result_serialization() {
        let result = TransferResultData {
            direction: "postgres_to_postgres".to_string(),
            source_type: "postgres".to_string(),
            target_type: "postgres".to_string(),
            mode: "append".to_string(),
            rows_transferred: 100,
            chunks_processed: 10,
            target_table: Some("users".to_string()),
            columns: Some(vec!["id".to_string(), "name".to_string()]),
        };

        let json = serde_json::to_string(&result).unwrap();
        assert!(json.contains("postgres_to_postgres"));
        assert!(json.contains("100"));
    }

    /// Real in-memory DuckDB: `cargo test --features duckdb-integration`.
    #[cfg(feature = "duckdb-integration")]
    mod duckdb_integration {
        use super::*;

        fn rows_of(conn: &duckdb::Connection) -> Vec<(i64, String)> {
            let mut stmt = conn.prepare("SELECT id, name FROM t ORDER BY id").unwrap();
            stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
                .unwrap()
                .map(|r| r.unwrap())
                .collect()
        }

        fn write(conn: &mut duckdb::Connection, c: &TransferConfig, rows: Vec<serde_json::Value>) {
            let columns = cols(&["id", "name"]);
            let params: Vec<Vec<serde_json::Value>> =
                rows.iter().map(|r| row_values(r, &columns, None)).collect();
            let stmt = if params.is_empty() {
                None
            } else {
                let ph = vec!["?".to_string(); columns.len()];
                Some(row_statement(c, &columns, &ph, BindStyle::Question).unwrap())
            };
            write_duckdb(conn, c, stmt.as_deref(), &params).unwrap();
        }

        fn setup() -> duckdb::Connection {
            let conn = duckdb::Connection::open_in_memory().unwrap();
            conn.execute_batch("CREATE TABLE t (id BIGINT PRIMARY KEY, name VARCHAR)")
                .unwrap();
            conn
        }

        #[test]
        fn upsert_twice_updates_without_duplicates() {
            let mut conn = setup();
            let c = upsert_config(serde_json::json!({
                "type": "duckdb", "table": "t", "key_columns": "id"
            }));
            write(
                &mut conn,
                &c,
                vec![
                    serde_json::json!({"id": 1, "name": "a"}),
                    serde_json::json!({"id": 2, "name": "b"}),
                ],
            );
            write(
                &mut conn,
                &c,
                vec![
                    serde_json::json!({"id": 1, "name": "z"}),
                    serde_json::json!({"id": 3, "name": "c"}),
                ],
            );
            assert_eq!(
                rows_of(&conn),
                vec![(1, "z".into()), (2, "b".into()), (3, "c".into())]
            );
        }

        #[test]
        fn replace_keeps_the_table_and_clears_on_empty_source() {
            let mut conn = setup();
            let append = config_with(serde_json::json!({"type": "duckdb", "table": "t"}), "append");
            write(
                &mut conn,
                &append,
                vec![
                    serde_json::json!({"id": 1, "name": "a"}),
                    serde_json::json!({"id": 2, "name": "b"}),
                ],
            );
            let replace =
                config_with(serde_json::json!({"type": "duckdb", "table": "t"}), "replace");
            // Re-inserting a key deleted in the same transaction must work.
            write(
                &mut conn,
                &replace,
                vec![serde_json::json!({"id": 1, "name": "q"})],
            );
            assert_eq!(rows_of(&conn), vec![(1, "q".into())]);

            // Empty source: the table is cleared, and still exists.
            write(&mut conn, &replace, vec![]);
            assert!(rows_of(&conn).is_empty());
            write(&mut conn, &append, vec![serde_json::json!({"id": 5, "name": "e"})]);
            assert_eq!(rows_of(&conn), vec![(5, "e".into())]);
        }

        #[test]
        fn failed_replace_rolls_back() {
            let mut conn = setup();
            let append = config_with(serde_json::json!({"type": "duckdb", "table": "t"}), "append");
            write(&mut conn, &append, vec![serde_json::json!({"id": 1, "name": "a"})]);
            let replace =
                config_with(serde_json::json!({"type": "duckdb", "table": "t"}), "replace");
            let columns = cols(&["id", "name"]);
            let stmt = row_statement(&replace, &columns, &cols(&["?", "?"]), BindStyle::Question)
                .unwrap();
            // Duplicate primary key -> the load fails -> nothing is cleared.
            let params = vec![
                vec![serde_json::json!(7), serde_json::json!("x")],
                vec![serde_json::json!(7), serde_json::json!("y")],
            ];
            assert!(write_duckdb(&mut conn, &replace, Some(&stmt), &params).is_err());
            assert_eq!(rows_of(&conn), vec![(1, "a".into())]);
        }

        #[test]
        fn custom_percent_s_query() {
            let mut conn = setup();
            let c = config_with(
                serde_json::json!({
                    "type": "duckdb",
                    "query": "INSERT INTO t (id, name) VALUES (%s, %s) \
                              ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name"
                }),
                "append",
            );
            write(&mut conn, &c, vec![serde_json::json!({"id": 1, "name": "a"})]);
            write(&mut conn, &c, vec![serde_json::json!({"id": 1, "name": "b"})]);
            assert_eq!(rows_of(&conn), vec![(1, "b".into())]);
        }
    }

    /// Live Postgres: set NOETL_TEST_POSTGRES_URL (e.g. a scratch database);
    /// skipped with a message when unset.
    mod postgres_integration {
        use super::*;
        use crate::tools::postgres::PostgresTool;

        fn url() -> Option<String> {
            match std::env::var("NOETL_TEST_POSTGRES_URL") {
                Ok(u) if !u.trim().is_empty() => Some(u),
                _ => {
                    eprintln!("skipping Postgres transfer test: NOETL_TEST_POSTGRES_URL is not set");
                    None
                }
            }
        }

        struct Table {
            name: String,
            url: String,
            pg: PostgresTool,
        }

        impl Table {
            async fn create(url: &str) -> Self {
                let name = format!("noetl_transfer_it_{}", uuid::Uuid::new_v4().simple());
                let pg = PostgresTool::new();
                pg.execute_query(
                    &format!("CREATE TABLE {name} (id BIGINT PRIMARY KEY, name TEXT)"),
                    &[],
                    url,
                    None,
                    true,
                )
                .await
                .unwrap();
                Self { name, url: url.to_string(), pg }
            }

            async fn rows(&self) -> Vec<(i64, String)> {
                let res = self
                    .pg
                    .execute_query(
                        &format!("SELECT id, name FROM {} ORDER BY id", self.name),
                        &[],
                        &self.url,
                        None,
                        true,
                    )
                    .await
                    .unwrap();
                res.data.unwrap()["rows"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|r| {
                        (
                            r["id"].as_i64().unwrap(),
                            r["name"].as_str().unwrap().to_string(),
                        )
                    })
                    .collect()
            }

            async fn drop(self) {
                let _ = self
                    .pg
                    .execute_query(&format!("DROP TABLE IF EXISTS {}", self.name), &[], &self.url, None, true)
                    .await;
            }
        }

        async fn run(
            url: &str,
            source_query: &str,
            target: serde_json::Value,
            mode: &str,
        ) -> Result<ToolResult, ToolError> {
            let mut target = target;
            target["type"] = serde_json::json!("postgres");
            target["connection"] = serde_json::json!(url);
            let c: TransferConfig = serde_json::from_value(serde_json::json!({
                "source": {"type": "postgres", "query": source_query, "connection": url},
                "target": target,
                "mode": mode
            }))
            .unwrap();
            let ctx = ExecutionContext::new(1, "transfer", "http://localhost:0");
            TransferTool::new().execute_transfer(&c, &ctx).await
        }

        #[tokio::test]
        async fn upsert_twice() {
            let Some(url) = url() else { return };
            let t = Table::create(&url).await;
            let target = serde_json::json!({"table": t.name, "key_columns": "id"});
            run(
                &url,
                "SELECT 1::bigint AS id, 'a'::text AS name UNION ALL SELECT 2, 'b'",
                target.clone(),
                "upsert",
            )
            .await
            .unwrap();
            run(
                &url,
                "SELECT 1::bigint AS id, 'z'::text AS name UNION ALL SELECT 3, 'c'",
                target,
                "upsert",
            )
            .await
            .unwrap();
            let rows = t.rows().await;
            t.drop().await;
            assert_eq!(rows, vec![(1, "z".into()), (2, "b".into()), (3, "c".into())]);
        }

        #[tokio::test]
        async fn replace_with_empty_source_clears_and_failed_replace_rolls_back() {
            let Some(url) = url() else { return };
            let t = Table::create(&url).await;
            let target = serde_json::json!({"table": t.name});
            run(&url, "SELECT 1::bigint AS id, 'a'::text AS name", target.clone(), "append")
                .await
                .unwrap();
            // Duplicate key mid-load: the truncate is rolled back with it.
            let err = run(
                &url,
                "SELECT 7::bigint AS id, 'x'::text AS name UNION ALL SELECT 7, 'y'",
                target.clone(),
                "replace",
            )
            .await;
            let rows_after_failure = t.rows().await;
            // Empty source still clears the target.
            run(
                &url,
                "SELECT 1::bigint AS id, 'x'::text AS name WHERE false",
                target,
                "replace",
            )
            .await
            .unwrap();
            let rows_after_empty = t.rows().await;
            t.drop().await;
            assert!(err.is_err());
            assert_eq!(rows_after_failure, vec![(1, "a".into())]);
            assert!(rows_after_empty.is_empty());
        }

        #[tokio::test]
        async fn custom_percent_s_query_without_table() {
            let Some(url) = url() else { return };
            let t = Table::create(&url).await;
            let target = serde_json::json!({
                "query": format!(
                    "INSERT INTO {} (id, name) VALUES (%s, %s) \
                     ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name",
                    t.name
                )
            });
            run(&url, "SELECT 1::bigint AS id, 'a'::text AS name", target.clone(), "append")
                .await
                .unwrap();
            run(&url, "SELECT 1::bigint AS id, 'b'::text AS name", target, "upsert")
                .await
                .unwrap();
            let rows = t.rows().await;
            t.drop().await;
            assert_eq!(rows, vec![(1, "b".into())]);
        }
    }
}
