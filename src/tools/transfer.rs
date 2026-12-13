//! Data transfer tool for moving data between database systems.
//!
//! # Write semantics
//!
//! * **`mapping`** is `target column -> source column` for every source.  With
//!   a mapping only the mapped target columns are written; a SQL source must
//!   return every mapped source column.
//! * **Column order.**  Values bind positionally in *transfer column order*.
//!   For Postgres / DuckDB / Snowflake sources that is the source `SELECT`
//!   column order (with a mapping: the order of the mapped source columns,
//!   ties broken by target name).  For HTTP sources it is the target column
//!   names sorted alphabetically (the `mapping` keys, or the first JSON row's
//!   keys).  `mapping` is a map with no order of its own, so this rule is what
//!   keeps the order (and a custom `target.query`'s placeholders) deterministic.
//! * **`target.query`** replaces the generated statement (and may replace
//!   `target.table`).  Placeholders use the documented `%s` form, bound in
//!   transfer column order: Postgres gets `$1..$n` binds, DuckDB `?` binds, and
//!   Snowflake (no bind params over the SQL API) SQL-escaped literals.  `%%`
//!   is a literal `%`.  Explicit `$n` placeholders are also accepted (not
//!   mixed with `%s`).  The query text is used as written (no quoting).
//! * **Postgres binding.**  Every Postgres write statement (generated or
//!   custom) is prepared once and each value is converted to the type the
//!   server reports for its parameter (int2/int4/int8, float4/float8, bool,
//!   json/jsonb natively; numeric, timestamps, dates and every other type
//!   in text format, parsed by Postgres).  No casts are needed in a custom
//!   query.  Snowflake cells (always strings) get the same treatment, with
//!   Snowflake's epoch timestamp / date shapes reformatted first.
//! * **Identifiers.**  Generated SQL quotes table (each `schema.table` part),
//!   column and key names.  A plain name (`[A-Za-z_][A-Za-z0-9_$]*`) is first
//!   case-folded the way the backend folds unquoted names (lower on Postgres,
//!   upper on Snowflake, unchanged on DuckDB, which matches case-insensitively),
//!   so it resolves exactly as the unquoted name did; reserved words now work.
//!   Any other name is quoted verbatim, embedded `"` doubled.  A name written
//!   already quoted (`"MixedCase"`) is kept as written.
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
use crate::redact;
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
/// than parameterised).  Strings are single-quoted with `\` escaped as `\\`
/// first (Snowflake reads backslash escape sequences in single-quoted
/// strings, so `C:\temp` would otherwise become `C:<TAB>emp` and a trailing
/// `\'` could swallow a doubled quote) and then `'` doubled; objects / arrays
/// are emitted as quoted JSON text (Snowflake parses these into VARIANT on
/// insert).  Snowflake-only: Postgres and DuckDB targets get bind parameters,
/// never inlined literals.
fn sql_literal(value: &serde_json::Value) -> String {
    fn quote(s: &str) -> String {
        format!("'{}'", s.replace('\\', "\\\\").replace('\'', "''"))
    }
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
        serde_json::Value::String(s) => quote(s),
        other => quote(&other.to_string()),
    }
}

/// How a source delivers its cell values.
#[derive(Debug, Clone, Copy, PartialEq)]
enum CellKind {
    /// Natively typed JSON (Postgres / DuckDB / HTTP sources).
    Native,
    /// Snowflake SQL-API cells: every value is a string (or null).
    SnowflakeText,
}

/// A Postgres bind param sent in *text* format, so the server parses it with
/// the parameter type's own input function.  It therefore binds to any type
/// (numeric, timestamptz, date, uuid, int4, ...), which the binary encodings
/// of Rust types can't do (`String` only binds to text types, `i64` only to
/// int8).
#[derive(Debug)]
struct PgText(String);

impl tokio_postgres::types::ToSql for PgText {
    fn to_sql(
        &self,
        _ty: &tokio_postgres::types::Type,
        out: &mut bytes::BytesMut,
    ) -> Result<tokio_postgres::types::IsNull, Box<dyn std::error::Error + Sync + Send>> {
        out.extend_from_slice(self.0.as_bytes());
        Ok(tokio_postgres::types::IsNull::No)
    }

    fn accepts(_ty: &tokio_postgres::types::Type) -> bool {
        true
    }

    fn encode_format(&self, _ty: &tokio_postgres::types::Type) -> tokio_postgres::types::Format {
        tokio_postgres::types::Format::Text
    }

    fn to_sql_checked(
        &self,
        ty: &tokio_postgres::types::Type,
        out: &mut bytes::BytesMut,
    ) -> Result<tokio_postgres::types::IsNull, Box<dyn std::error::Error + Sync + Send>> {
        self.to_sql(ty, out)
    }
}

type PgParam = Box<dyn tokio_postgres::types::ToSql + Sync + Send>;

/// An integral decimal string (`"42"`, `"-42"`, `"+42"`, `"42.0"`, `"42.000"`,
/// `"42."`) as an `i64`, parsed exactly (never through `f64`, which would
/// round values above 2^53).  A non-zero fraction, an exponent, or a value
/// outside the `i64` range is `None`.
fn parse_integral_decimal(s: &str) -> Option<i64> {
    let s = s.trim();
    let (int_part, frac) = match s.split_once('.') {
        Some((i, f)) => (i, f),
        None => (s, ""),
    };
    if !frac.chars().all(|c| c == '0') {
        return None;
    }
    let digits = int_part.strip_prefix(['+', '-']).unwrap_or(int_part);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    // `i64::from_str` accepts a leading `+`/`-` and range-checks.
    int_part.parse::<i64>().ok()
}

/// A JSON value as an integer: a JSON integer, a whole float, or a string
/// holding an integral decimal (Snowflake `NUMBER` cells are strings like
/// `"42"` / `"42.00"`), parsed exactly.  Fractions and out-of-range values
/// are `None`.
fn json_integer(value: &serde_json::Value) -> Option<i64> {
    match value {
        serde_json::Value::Number(n) => n.as_i64().or_else(|| {
            // A JSON float: it is already an f64, so only accept it when it
            // is whole and inside the i64 range [-2^63, 2^63).
            const TWO_POW_63: f64 = (1u64 << 63) as f64;
            n.as_f64()
                .filter(|f| f.fract() == 0.0 && *f >= -TWO_POW_63 && *f < TWO_POW_63)
                .map(|f| f as i64)
        }),
        serde_json::Value::String(s) => parse_integral_decimal(s),
        serde_json::Value::Bool(b) => Some(*b as i64),
        _ => None,
    }
}

fn json_float(value: &serde_json::Value) -> Option<f64> {
    match value {
        serde_json::Value::Number(n) => n.as_f64(),
        serde_json::Value::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}

/// Convert a source value to a bind param of the Postgres parameter type `ty`
/// (as reported by the prepared statement).  int2/int4/int8, float4/float8,
/// bool and json/jsonb bind natively; numeric, timestamps, dates and every
/// other type bind in text format and Postgres parses them.  Snowflake cells
/// are strings: their epoch timestamp (`"<secs>.<nanos> <tzmin>"`) and date
/// (days since epoch) shapes are reformatted, and a jsonb cell's text is
/// parsed as JSON.
fn json_to_pg_param(
    value: &serde_json::Value,
    ty: &tokio_postgres::types::Type,
    cells: CellKind,
) -> Result<PgParam, String> {
    use serde_json::Value as V;
    use tokio_postgres::types::Type;

    if value.is_null() {
        return Ok(Box::new(Option::<PgText>::None));
    }
    let text = || match value {
        V::String(s) => s.clone(),
        other => other.to_string(),
    };
    let bad = || format!("cannot convert {value} to Postgres type {ty}");
    let int = || json_integer(value).ok_or_else(bad);
    Ok(match *ty {
        Type::BOOL => match value {
            V::Bool(b) => Box::new(*b),
            // Like Postgres' own numeric boolean input: only 0 and 1.
            V::Number(_) => match json_integer(value) {
                Some(0) => Box::new(false),
                Some(1) => Box::new(true),
                _ => return Err(bad()),
            },
            // Postgres parses true/false/t/f/yes/no/on/off/1/0.
            _ => Box::new(PgText(text())),
        },
        Type::INT2 => Box::new(i16::try_from(int()?).map_err(|_| bad())?),
        Type::INT4 => Box::new(i32::try_from(int()?).map_err(|_| bad())?),
        Type::INT8 => Box::new(int()?),
        Type::FLOAT4 => Box::new(json_float(value).ok_or_else(bad)? as f32),
        Type::FLOAT8 => Box::new(json_float(value).ok_or_else(bad)?),
        Type::JSON | Type::JSONB => Box::new(match (cells, value) {
            (CellKind::SnowflakeText, V::String(s)) => {
                serde_json::from_str(s).unwrap_or_else(|_| value.clone())
            }
            _ => value.clone(),
        }),
        Type::TIMESTAMP | Type::TIMESTAMPTZ => Box::new(PgText(match (cells, value) {
            (CellKind::SnowflakeText, V::String(s)) => {
                snowflake_timestamp_to_rfc3339(s).unwrap_or_else(|| s.clone())
            }
            _ => text(),
        })),
        Type::DATE => Box::new(PgText(match (cells, value) {
            (CellKind::SnowflakeText, V::String(s)) => s
                .trim()
                .parse::<i64>()
                .ok()
                .and_then(|days| {
                    chrono::NaiveDate::from_ymd_opt(1970, 1, 1)?
                        .checked_add_signed(chrono::Duration::days(days))
                })
                .map(|d| d.to_string())
                .unwrap_or_else(|| s.clone()),
            _ => text(),
        })),
        _ => Box::new(PgText(text())),
    })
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
/// connection-string shape: components are percent-encoded, and `sslmode` /
/// `sslrootcert` / `sslcert` / `sslkey` fields override the string's own
/// (see `postgres_tls`).
fn pg_connection_string(
    connection: Option<&String>,
    extra: &serde_json::Map<String, serde_json::Value>,
) -> Result<String, ToolError> {
    use crate::tools::postgres_tls::{append_ssl_params, component_url, PgTlsOptions};
    let s = |k: &str| extra.get(k).and_then(|v| v.as_str());
    let tls = PgTlsOptions {
        sslmode: s("sslmode").map(str::to_string),
        sslrootcert: s("sslrootcert").map(str::to_string),
        sslcert: s("sslcert").map(str::to_string),
        sslkey: s("sslkey").map(str::to_string),
    };
    if let Some(conn) = connection
        .map(String::as_str)
        .or_else(|| s("connection_string"))
    {
        return append_ssl_params(conn, &tls);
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
    let conn = component_url(user, s("password").unwrap_or(""), host, port, database);
    append_ssl_params(&conn, &tls)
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

/// The identifier `name` (author-written identifier syntax, or a target column
/// from [`metadata_ident`]) denotes on `dialect`, with the same rules as
/// [`quote_ident`]: a well-formed quoted name is its exact inner text (`""`
/// unescaped); a plain name is folded the way the backend folds an unquoted
/// name; anything else is taken verbatim.  DuckDB resolves identifiers
/// case-insensitively even when quoted, so its names are compared lowercased.
fn ident_key(name: &str, dialect: Dialect) -> String {
    let name = name.trim();
    let ident = if name.len() >= 2
        && name.starts_with('"')
        && name.ends_with('"')
        && !name[1..name.len() - 1].replace("\"\"", "").contains('"')
    {
        name[1..name.len() - 1].replace("\"\"", "\"")
    } else {
        match (is_plain_ident(name), dialect) {
            (true, Dialect::Postgres) => name.to_ascii_lowercase(),
            (true, Dialect::Snowflake) => name.to_ascii_uppercase(),
            _ => name.to_string(),
        }
    };
    match dialect {
        Dialect::DuckDb => ident.to_lowercase(),
        _ => ident,
    }
}

/// Resolve the key columns for a generated upsert (None for other modes):
/// every key must name the same backend identifier as a transferred column
/// (see [`ident_key`]: plain names fold like the backend folds them, quoted
/// names compare exactly), and the transferred column's own spelling is
/// returned.
fn resolve_key_columns(
    config: &TransferConfig,
    columns: &[String],
    dialect: Dialect,
) -> Result<Option<Vec<String>>, ToolError> {
    if !matches!(config.mode, TransferMode::Upsert) {
        return Ok(None);
    }
    let keys = config.target.key_columns.as_deref().ok_or_else(|| {
        ToolError::Configuration(
            "Transfer mode 'upsert' requires target.key_columns (alias target.key) or a custom target.query"
                .to_string(),
        )
    })?;
    keys.iter()
        .map(|k| {
            let key = ident_key(k, dialect);
            columns
                .iter()
                .find(|c| ident_key(c, dialect) == key)
                .cloned()
                .ok_or_else(|| {
                    ToolError::Configuration(format!(
                        "Upsert key column '{}' is not among the transferred columns ({})",
                        k,
                        columns.join(", ")
                    ))
                })
        })
        .collect::<Result<Vec<_>, _>>()
        .map(Some)
}

/// Check the write statement's shape against the transferred columns before
/// any batching or writing, even when the source returned no rows: a custom
/// `target.query` must have one `%s` per column; a generated upsert's keys
/// must be transferred columns.
///
/// Deliberately skipped when the columns are unknown — an empty HTTP source
/// without a `mapping`, or an empty Postgres source whose query could not be
/// described.  Such a run writes no rows, so an unverifiable key or
/// placeholder count cannot do harm, and failing would break valid empty
/// runs; the check happens on the first run that does return rows.
fn validate_columns(
    config: &TransferConfig,
    columns: &[String],
    dialect: Dialect,
) -> Result<(), ToolError> {
    if columns.is_empty() {
        return Ok(());
    }
    match custom_write_query(&config.target) {
        Some(q) => {
            let (_, percents, dollars) = rewrite_placeholders(q, dialect, |_| None);
            check_placeholder_counts(percents, dollars, columns)
        }
        None => resolve_key_columns(config, columns, dialect).map(|_| ()),
    }
}

/// SQL dialect for generated identifiers.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Dialect {
    Postgres,
    DuckDb,
    Snowflake,
}

/// Quote one identifier for `dialect`.  A plain name is case-folded the way
/// the backend folds an unquoted name (so `MyCol` still means `mycol` on
/// Postgres and `MYCOL` on Snowflake) and then quoted, which keeps the old
/// unquoted meaning while making reserved words safe.  Any other name
/// (spaces, punctuation, HTTP field names) is quoted verbatim with embedded
/// `"` doubled.  An already well-formed quoted name is kept as written.
fn quote_ident(name: &str, dialect: Dialect) -> String {
    if name.len() >= 2 && name.starts_with('"') && name.ends_with('"') {
        let inner = &name[1..name.len() - 1];
        if !inner.replace("\"\"", "").contains('"') {
            return name.to_string();
        }
    }
    let folded = match (is_plain_ident(name), dialect) {
        (true, Dialect::Postgres) => name.to_ascii_lowercase(),
        (true, Dialect::Snowflake) => name.to_ascii_uppercase(),
        _ => name.to_string(),
    };
    format!("\"{}\"", folded.replace('"', "\"\""))
}

/// Quote a possibly qualified table name (`db.schema.table`), each part on
/// its own; dots inside a quoted part don't split it.
fn quote_table(name: &str, dialect: Dialect) -> String {
    let mut parts = vec![String::new()];
    let mut in_quotes = false;
    for ch in name.trim().chars() {
        match ch {
            '"' => {
                in_quotes = !in_quotes;
                parts.last_mut().unwrap().push(ch);
            }
            '.' if !in_quotes => parts.push(String::new()),
            _ => parts.last_mut().unwrap().push(ch),
        }
    }
    parts
        .iter()
        .map(|p| quote_ident(p.trim(), dialect))
        .collect::<Vec<_>>()
        .join(".")
}

fn quote_all(names: &[String], dialect: Dialect) -> Vec<String> {
    names.iter().map(|n| quote_ident(n, dialect)).collect()
}

/// Whether `name` is a plain (unquoted-style) SQL identifier.
fn is_plain_ident(name: &str) -> bool {
    let mut chars = name.chars();
    matches!(chars.next(), Some(c) if c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '$')
}

/// Turn a column label reported by a SQL source's result metadata (an
/// already-resolved name such as `id` or `ID`, never SQL text) into
/// identifier syntax for the target, the form [`quote_ident`] and
/// [`ident_key`] take.  A label that is exactly what `source` makes of an
/// unquoted name (`id` on Postgres, `ID` on Snowflake, any plain name on
/// DuckDB) is returned as a plain name, so it folds on the target the way it
/// always did (a Snowflake `ID` still writes Postgres `id`).  Any other label
/// (`ID` from Postgres, `My Col`) could only have been created quoted, so it
/// is returned as a delimited identifier (embedded `"` doubled) and is used
/// verbatim.
fn metadata_ident(label: &str, source: Dialect) -> String {
    let canonical = is_plain_ident(label)
        && match source {
            Dialect::Postgres => label == label.to_ascii_lowercase(),
            Dialect::Snowflake => label == label.to_ascii_uppercase(),
            Dialect::DuckDb => true,
        };
    if canonical {
        label.to_string()
    } else {
        format!("\"{}\"", label.replace('"', "\"\""))
    }
}

/// Find the metadata label a configured (author-written, `source`-dialect)
/// mapping source names: exact spelling first, then the identifier it denotes
/// (a quoted name matches its exact label, a plain one the label it folds
/// to).  There is no case-insensitive fallback: a Postgres `id` never selects
/// a quoted label `ID`, nor a Snowflake `ID` a quoted label `id`.
fn find_source_column(source_columns: &[String], source: &str, dialect: Dialect) -> Option<usize> {
    let key = ident_key(source, dialect);
    source_columns
        .iter()
        .position(|c| c == source)
        .or_else(|| {
            source_columns
                .iter()
                .position(|c| ident_key(&metadata_ident(c, dialect), dialect) == key)
        })
}

/// Transfer columns for a SQL source: `(target columns, source columns)`,
/// index-aligned.  Source columns are the metadata labels (used to read the
/// row); target columns are identifier syntax.  Without a mapping the targets
/// are the source labels via [`metadata_ident`], in SELECT order.  With a
/// mapping (`target -> source`, both author-written) the pairs are ordered by
/// the source column's SELECT position, then target name; every mapped source
/// column must be returned by the source (see [`find_source_column`]).  When
/// the source schema is unknown (`source_columns` empty) the pairs are sorted
/// by target name.
fn sql_transfer_columns(
    source_columns: &[String],
    mapping: Option<&HashMap<String, String>>,
    source_dialect: Dialect,
) -> Result<(Vec<String>, Vec<String>), ToolError> {
    let Some(mapping) = mapping else {
        let targets = source_columns
            .iter()
            .map(|c| metadata_ident(c, source_dialect))
            .collect();
        return Ok((targets, source_columns.to_vec()));
    };
    let mut pairs: Vec<(usize, String, String)> = Vec::with_capacity(mapping.len());
    for (target, source) in mapping {
        if source_columns.is_empty() {
            pairs.push((0, target.clone(), source.clone()));
            continue;
        }
        let pos = find_source_column(source_columns, source, source_dialect)
            .ok_or_else(|| {
                ToolError::Configuration(format!(
                    "target.mapping maps '{}' to source column '{}', which the source query does not return ({})",
                    target,
                    source,
                    source_columns.join(", ")
                ))
            })?;
        pairs.push((pos, target.clone(), source_columns[pos].clone()));
    }
    pairs.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    Ok(pairs.into_iter().map(|(_, t, s)| (t, s)).unzip())
}

/// Transfer columns for an HTTP source: `(target columns, source fields)`,
/// sorted by target name (the `mapping` keys, or the first row's keys).
fn http_transfer_columns(
    rows: &[serde_json::Value],
    mapping: Option<&HashMap<String, String>>,
) -> Result<(Vec<String>, Vec<String>), ToolError> {
    let mut pairs: Vec<(String, String)> = match mapping {
        Some(m) => m.iter().map(|(t, s)| (t.clone(), s.clone())).collect(),
        None => match rows.first() {
            Some(serde_json::Value::Object(obj)) => {
                obj.keys().map(|k| (k.clone(), k.clone())).collect()
            }
            Some(_) => {
                return Err(ToolError::Configuration(
                    "Cannot determine columns from HTTP data".to_string(),
                ))
            }
            None => Vec::new(),
        },
    };
    pairs.sort();
    Ok(pairs.into_iter().unzip())
}

/// Read `sources` (field names) out of a source row, null for missing fields.
fn row_values(row: &serde_json::Value, sources: &[String]) -> Vec<serde_json::Value> {
    sources
        .iter()
        .map(|s| row.get(s).cloned().unwrap_or(serde_json::Value::Null))
        .collect()
}

/// A positional placeholder in a custom `target.query`.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Placeholder {
    /// The documented `%s` form, carrying its 0-based position.
    Percent(usize),
    /// An explicit `$n` (1-based).
    Dollar(usize),
}

/// The opening tag of a Postgres dollar-quoted string at `chars[i]` (which is
/// `$`): `$$` or `$tag$` (tag = letter/underscore, then letters, digits,
/// underscores).  Returns the whole tag including both `$`.
fn dollar_quote_tag(chars: &[char], i: usize) -> Option<String> {
    let mut j = i + 1;
    if chars.get(j).is_some_and(|c| c.is_alphabetic() || *c == '_') {
        j += 1;
        while chars.get(j).is_some_and(|c| c.is_alphanumeric() || *c == '_') {
            j += 1;
        }
    }
    (chars.get(j) == Some(&'$')).then(|| chars[i..=j].iter().collect())
}

/// Walk `query` and hand every placeholder in plain SQL text to `f`:
/// `Some(s)` replaces it, `None` keeps it verbatim.  Text inside single- /
/// double-quoted strings, `--` line comments, `/* */` block comments and
/// dollar-quoted strings (`$$...$$`, `$tag$...$tag$`) is copied untouched and
/// not counted.  `%%` in plain text is the escaped literal `%` (psycopg
/// convention).  Returns the rewritten SQL plus the number of `%s` and `$n`
/// placeholders seen.
///
/// Lexing follows `dialect`.  Postgres (and DuckDB, which uses the Postgres
/// parser): block comments nest, a quote inside a string is doubled (`''`),
/// and only an `E'...'` escape string also takes a backslash escape (`\'`).
/// Snowflake: block comments don't nest and every `'...'` string takes
/// backslash escapes.
fn rewrite_placeholders(
    query: &str,
    dialect: Dialect,
    mut f: impl FnMut(Placeholder) -> Option<String>,
) -> (String, usize, usize) {
    enum State {
        Plain,
        /// Inside a quoted string / identifier; `backslash`: `\` escapes the
        /// next character.
        Quoted { quote: char, backslash: bool },
        LineComment,
        /// Inside a block comment, `depth` levels deep.
        BlockComment(usize),
        DollarQuoted(String),
    }
    let nested_comments = dialect != Dialect::Snowflake;
    let is_ident_char = |c: char| c.is_alphanumeric() || c == '_' || c == '$';
    let chars: Vec<char> = query.chars().collect();
    let mut out = String::with_capacity(query.len());
    let mut state = State::Plain;
    let (mut percents, mut dollars) = (0usize, 0usize);
    let mut i = 0;
    while i < chars.len() {
        let ch = chars[i];
        let next = chars.get(i + 1).copied();
        match &state {
            State::Quoted { quote, backslash } => {
                if *backslash && ch == '\\' {
                    // The escaped character (possibly a quote) stays in the string.
                    out.push(ch);
                    if let Some(n) = next {
                        out.push(n);
                    }
                    i += 2;
                } else if ch == *quote && next == Some(*quote) {
                    // A doubled quote is a literal quote; the string goes on.
                    out.push(ch);
                    out.push(ch);
                    i += 2;
                } else {
                    if ch == *quote {
                        state = State::Plain;
                    }
                    out.push(ch);
                    i += 1;
                }
                continue;
            }
            State::LineComment => {
                if ch == '\n' {
                    state = State::Plain;
                }
                out.push(ch);
                i += 1;
                continue;
            }
            State::BlockComment(depth) => {
                if ch == '*' && next == Some('/') {
                    out.push_str("*/");
                    state = match depth {
                        1 => State::Plain,
                        d => State::BlockComment(d - 1),
                    };
                    i += 2;
                } else if nested_comments && ch == '/' && next == Some('*') {
                    out.push_str("/*");
                    state = State::BlockComment(depth + 1);
                    i += 2;
                } else {
                    out.push(ch);
                    i += 1;
                }
                continue;
            }
            State::DollarQuoted(tag) => {
                let tag_chars: Vec<char> = tag.chars().collect();
                if chars[i..].starts_with(&tag_chars) {
                    out.push_str(tag);
                    i += tag_chars.len();
                    state = State::Plain;
                } else {
                    out.push(ch);
                    i += 1;
                }
                continue;
            }
            State::Plain => {}
        }
        // `$` right after an identifier character is part of the identifier
        // (`c$1`), not a placeholder or a dollar-quote opener.
        let after_ident = i > 0 && is_ident_char(chars[i - 1]);
        match ch {
            '\'' | '"' => {
                // `E'...'` / `e'...'` (the `E` not ending a longer word) is a
                // Postgres escape string.
                let escape_string = ch == '\''
                    && i > 0
                    && matches!(chars[i - 1], 'E' | 'e')
                    && !(i > 1 && is_ident_char(chars[i - 2]));
                let backslash =
                    ch == '\'' && (dialect == Dialect::Snowflake || escape_string);
                state = State::Quoted { quote: ch, backslash };
                out.push(ch);
                i += 1;
            }
            '-' if next == Some('-') => {
                state = State::LineComment;
                out.push_str("--");
                i += 2;
            }
            '/' if next == Some('*') => {
                state = State::BlockComment(1);
                out.push_str("/*");
                i += 2;
            }
            '%' if next == Some('%') => {
                out.push('%');
                i += 2;
            }
            '%' if next == Some('s') => {
                match f(Placeholder::Percent(percents)) {
                    Some(s) => out.push_str(&s),
                    None => out.push_str("%s"),
                }
                percents += 1;
                i += 2;
            }
            '$' if !after_ident && next.is_some_and(|c| c.is_ascii_digit()) => {
                let start = i + 1;
                let mut end = start;
                while chars.get(end).is_some_and(|c| c.is_ascii_digit()) {
                    end += 1;
                }
                let digits: String = chars[start..end].iter().collect();
                dollars += 1;
                match digits.parse::<usize>().ok().and_then(|n| f(Placeholder::Dollar(n))) {
                    Some(s) => out.push_str(&s),
                    None => {
                        out.push('$');
                        out.push_str(&digits);
                    }
                }
                i = end;
            }
            '$' if !after_ident => match dollar_quote_tag(&chars, i) {
                Some(tag) => {
                    out.push_str(&tag);
                    i += tag.chars().count();
                    state = State::DollarQuoted(tag);
                }
                None => {
                    out.push(ch);
                    i += 1;
                }
            },
            _ => {
                out.push(ch);
                i += 1;
            }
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
    // Postgres and DuckDB (the Postgres parser) lex SQL the same way.
    let (sql, percents, dollars) = rewrite_placeholders(query, Dialect::Postgres, |ph| match ph {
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
    let (sql, percents, dollars) = rewrite_placeholders(query, Dialect::Snowflake, |ph| match ph {
        Placeholder::Percent(i) => literals.get(i).cloned(),
        Placeholder::Dollar(n) => n.checked_sub(1).and_then(|i| literals.get(i)).cloned(),
    });
    check_placeholder_counts(percents, dollars, columns)?;
    Ok(sql)
}

/// Build the per-row write statement for a Postgres or DuckDB target (both
/// accept `ON CONFLICT ... DO UPDATE SET col = EXCLUDED.col`) with quoted
/// identifiers and `$n` (Postgres) or `?` (DuckDB) binds.  `key_columns` are
/// transferred column names (see [`resolve_key_columns`]).
fn build_insert_statement(
    target_table: &str,
    columns: &[String],
    key_columns: Option<&[String]>,
    dialect: Dialect,
) -> String {
    let placeholders: Vec<String> = (1..=columns.len())
        .map(|i| match dialect {
            Dialect::DuckDb => "?".to_string(),
            _ => format!("${i}"),
        })
        .collect();
    let mut stmt = format!(
        "INSERT INTO {} ({}) VALUES ({})",
        quote_table(target_table, dialect),
        quote_all(columns, dialect).join(", "),
        placeholders.join(", ")
    );
    if let Some(keys) = key_columns {
        let updates: Vec<String> = columns
            .iter()
            .filter(|c| !keys.contains(c))
            .map(|c| {
                let q = quote_ident(c, dialect);
                format!("{q} = EXCLUDED.{q}")
            })
            .collect();
        stmt.push_str(&format!(
            " ON CONFLICT ({})",
            quote_all(keys, dialect).join(", ")
        ));
        if updates.is_empty() {
            stmt.push_str(" DO NOTHING");
        } else {
            stmt.push_str(&format!(" DO UPDATE SET {}", updates.join(", ")));
        }
    }
    stmt
}

/// The per-row statement a Postgres / DuckDB writer prepares: the custom
/// `target.query` (with `%s` converted to the dialect's binds), or a
/// generated `INSERT` / `INSERT ... ON CONFLICT` on `target.table`.  Fails
/// (before any write) on a bad key column or a placeholder-count mismatch.
fn row_statement(
    config: &TransferConfig,
    columns: &[String],
    dialect: Dialect,
) -> Result<String, ToolError> {
    if let Some(q) = custom_write_query(&config.target) {
        let style = match dialect {
            Dialect::DuckDb => BindStyle::Question,
            _ => BindStyle::Dollar,
        };
        return bind_custom_query(q, style, columns);
    }
    let table = target_table(&config.target).ok_or_else(|| {
        ToolError::Configuration(
            "Transfer target requires target.table or a custom target.query".to_string(),
        )
    })?;
    let keys = resolve_key_columns(config, columns, dialect)?;
    Ok(build_insert_statement(table, columns, keys.as_deref(), dialect))
}

/// Validate and build the Postgres / DuckDB write statement for a transfer.
/// Validation runs even when `rows` is empty (see [`validate_columns`]).
/// Returns `None` when there is nothing to write; errors when there are rows
/// but no columns to write them to.
fn write_statement<T>(
    config: &TransferConfig,
    columns: &[String],
    rows: &[T],
    dialect: Dialect,
) -> Result<Option<String>, ToolError> {
    validate_columns(config, columns, dialect)?;
    if rows.is_empty() {
        return Ok(None);
    }
    if columns.is_empty() {
        return Err(ToolError::Configuration(
            "Transfer source rows have no columns to write".to_string(),
        ));
    }
    row_statement(config, columns, dialect).map(Some)
}

/// Build one Snowflake `MERGE` upserting a chunk of rows (SQL literals) on
/// `keys` (transferred column names).  Rows repeating a key within the chunk
/// keep only the last one, so the MERGE never matches one target row twice.
fn build_snowflake_merge(
    target_table: &str,
    columns: &[String],
    rows: &[Vec<String>],
    keys: &[String],
) -> String {
    let q = |c: &String| quote_ident(c, Dialect::Snowflake);
    let key_idx: Vec<usize> = keys
        .iter()
        .filter_map(|k| columns.iter().position(|c| c == k))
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
                .map(|(c, v)| format!("{v} AS {}", q(c)))
                .collect();
            format!("SELECT {}", cols.join(", "))
        })
        .collect();
    let on: Vec<String> = keys
        .iter()
        .map(|k| format!("tgt.{0} = src.{0}", q(k)))
        .collect();
    let updates: Vec<String> = columns
        .iter()
        .filter(|c| !keys.contains(c))
        .map(|c| format!("{0} = src.{0}", q(c)))
        .collect();
    let src_cols: Vec<String> = columns.iter().map(|c| format!("src.{}", q(c))).collect();
    let mut stmt = format!(
        "MERGE INTO {} AS tgt USING ({}) AS src ON {}",
        quote_table(target_table, Dialect::Snowflake),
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
        quote_all(columns, Dialect::Snowflake).join(", "),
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
        quote_table(target_table, Dialect::Snowflake),
        quote_all(columns, Dialect::Snowflake).join(", "),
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
    // Validate against the columns first, so a bad key / placeholder count
    // fails even when the source is empty.
    validate_columns(config, columns, Dialect::Snowflake)?;
    let mut batches = Vec::new();
    let table = target_table(&config.target);
    if matches!(config.mode, TransferMode::Replace) {
        let table = table.ok_or_else(|| {
            ToolError::Configuration(
                "Transfer mode 'replace' requires target.table (the table cleared before the load)"
                    .to_string(),
            )
        })?;
        batches.push(vec![format!(
            "TRUNCATE TABLE {}",
            quote_table(table, Dialect::Snowflake)
        )]);
    }
    if rows.is_empty() {
        return Ok(batches);
    }
    if columns.is_empty() {
        return Err(ToolError::Configuration(
            "Transfer source rows have no columns to write".to_string(),
        ));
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
    let keys = resolve_key_columns(config, columns, Dialect::Snowflake)?;
    for chunk in rows.chunks(chunk_size) {
        batches.push(vec![match &keys {
            Some(k) => build_snowflake_merge(table, columns, chunk, k),
            None => build_snowflake_insert(table, columns, chunk),
        }]);
    }
    Ok(batches)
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

/// Column names of a Postgres query, from preparing (not running) it.  Empty
/// when the query can't be described (connection error, multi-statement).
async fn describe_pg_query(conn_str: &str, query: &str) -> Vec<String> {
    use crate::tools::postgres_tls::PgTarget;
    let Ok(target) = PgTarget::parse(conn_str) else {
        return Vec::new();
    };
    let Ok((client, connection)) = target.connect().await else {
        return Vec::new();
    };
    let conn_task = tokio::spawn(connection);
    let columns = match client.prepare(query).await {
        Ok(stmt) => stmt.columns().iter().map(|c| c.name().to_string()).collect(),
        Err(e) => {
            tracing::debug!(error = %e, "transfer: could not describe the empty Postgres source");
            Vec::new()
        }
    };
    drop(client);
    let _ = conn_task.await;
    columns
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
/// there are no rows.  Values are converted to the prepared statement's
/// parameter types ([`json_to_pg_param`]).
async fn write_postgres(
    conn_str: &str,
    config: &TransferConfig,
    statement: Option<&str>,
    rows: &[Vec<serde_json::Value>],
    cells: CellKind,
) -> Result<(usize, usize), ToolError> {
    use crate::tools::postgres_tls::{PgConnectError, PgTarget};
    let (mut client, connection) =
        PgTarget::parse(conn_str)?
            .connect()
            .await
            .map_err(|e| match e {
                PgConnectError::Config(e) => e,
                PgConnectError::Postgres(e) => {
                    pg_error("Failed to connect to the Postgres target", &e)
                }
            })?;
    let conn_task = tokio::spawn(async move {
        if let Err(e) = connection.await {
            tracing::warn!(error = %e, "transfer: Postgres target connection error");
        }
    });
    let result = write_postgres_on(&mut client, config, statement, rows, cells).await;
    drop(client);
    let _ = conn_task.await;
    result
}

async fn write_postgres_on(
    client: &mut tokio_postgres::Client,
    config: &TransferConfig,
    statement: Option<&str>,
    rows: &[Vec<serde_json::Value>],
    cells: CellKind,
) -> Result<(usize, usize), ToolError> {
    async fn exec_row(
        tx: &tokio_postgres::Transaction<'_>,
        stmt: &tokio_postgres::Statement,
        row: &[serde_json::Value],
        cells: CellKind,
    ) -> Result<(), ToolError> {
        let types = stmt.params();
        if types.len() != row.len() {
            return Err(ToolError::Configuration(format!(
                "Transfer write statement takes {} parameter(s) but {} column(s) are transferred",
                types.len(),
                row.len()
            )));
        }
        let params: Vec<PgParam> = row
            .iter()
            .zip(types)
            .enumerate()
            .map(|(i, (v, ty))| {
                json_to_pg_param(v, ty, cells).map_err(|e| {
                    ToolError::Database(format!("Transfer write failed: parameter ${}: {e}", i + 1))
                })
            })
            .collect::<Result<_, _>>()?;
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
        tx.batch_execute(&format!(
            "TRUNCATE TABLE {}",
            quote_table(table, Dialect::Postgres)
        ))
            .await
            .map_err(|e| pg_error("Failed to truncate the target table", &e))?;
        if let Some(sql) = statement {
            let stmt = tx
                .prepare(sql)
                .await
                .map_err(|e| pg_error("Failed to prepare the write statement", &e))?;
            for chunk in rows.chunks(chunk_size) {
                for row in chunk {
                    exec_row(&tx, &stmt, row, cells).await?;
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
                exec_row(&tx, &stmt, row, cells).await?;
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
        tx.execute_batch(&format!(
            "DELETE FROM {}",
            quote_table(table, Dialect::DuckDb)
        ))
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
    /// order (see the module docs): `$1..$n` binds on Postgres, `?` binds on
    /// DuckDB, and SQL-escaped literals on Snowflake.  Explicit `$n`
    /// placeholders also work.  On Postgres each value is converted to the
    /// type the server infers for its placeholder, so no casts are needed.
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

    /// Column mapping from target column to source column / field, for every
    /// source type; only the mapped columns are written.  A map, so it has no
    /// order: SQL sources order the pairs by source SELECT position, HTTP
    /// sources by target name.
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

    /// Read a Postgres source query: (rows, columns in SELECT order).  An
    /// empty result carries no column names, so the query is then described
    /// (prepared, not run) to recover them for validation; if that fails
    /// (e.g. a multi-statement source) the columns stay unknown.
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
        let mut columns = result_columns(&data);
        if rows.is_empty() && columns.is_empty() {
            columns = describe_pg_query(conn, query).await;
        }
        Ok((rows, columns))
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
        let (rows, source_columns) =
            Self::read_postgres_source(&pg_tool, &config.source.query, source_conn).await?;
        let (columns, sources) =
            sql_transfer_columns(&source_columns, config.target.mapping.as_ref(), Dialect::Postgres)?;
        let params: Vec<Vec<serde_json::Value>> =
            rows.iter().map(|r| row_values(r, &sources)).collect();

        // Build (and validate) the write statement before touching the target.
        let statement = write_statement(config, &columns, &params, Dialect::Postgres)?;
        let counts = write_postgres(
            target_conn,
            config,
            statement.as_deref(),
            &params,
            CellKind::Native,
        )
        .await?;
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

        let response = request.send().await.map_err(|e| {
            let e = redact::reqwest_error(&e);
            ToolError::Http(format!("HTTP request failed: {e}"))
        })?;

        let json_data: serde_json::Value = response.json().await.map_err(|e| {
            ToolError::Http(format!(
                "Failed to parse JSON response: {}",
                redact::reqwest_error(&e)
            ))
        })?;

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

        // Columns from mapping or first row, sorted by target name so the
        // column (and positional bind) order is deterministic: `mapping` is a
        // HashMap, and a custom `target.query` binds its placeholders in this
        // order.  Values are typed per target parameter by the writer.
        let (columns, sources) =
            http_transfer_columns(&rows, config.target.mapping.as_ref())?;
        let params: Vec<Vec<serde_json::Value>> =
            rows.iter().map(|row| row_values(row, &sources)).collect();

        let statement = write_statement(config, &columns, &params, Dialect::Postgres)?;
        let counts = write_postgres(
            &target_conn,
            config,
            statement.as_deref(),
            &params,
            CellKind::Native,
        )
        .await?;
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

        let (rows, source_columns) = SnowflakeTool::new().query_rows(&sf_config).await?;
        let (columns, sources) =
            sql_transfer_columns(&source_columns, config.target.mapping.as_ref(), Dialect::Snowflake)?;

        let conn = pg_connection_string(config.target.connection.as_ref(), &config.target.extra)?;

        // Snowflake's SQL API returns every cell as a STRING; the writer
        // converts each to its target parameter's type (reformatting
        // Snowflake's epoch timestamp / date shapes), so no casts are needed.
        let params: Vec<Vec<serde_json::Value>> =
            rows.iter().map(|row| row_values(row, &sources)).collect();

        let statement = write_statement(config, &columns, &params, Dialect::Postgres)?;
        let counts = write_postgres(
            &conn,
            config,
            statement.as_deref(),
            &params,
            CellKind::SnowflakeText,
        )
        .await?;
        Ok(TransferResultData::new(
            config,
            "snowflake",
            "postgres",
            Some(columns),
            counts,
        ))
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
        let (rows, source_columns) =
            Self::read_postgres_source(&pg_tool, &config.source.query, &conn).await?;
        let (columns, sources) =
            sql_transfer_columns(&source_columns, config.target.mapping.as_ref(), Dialect::Postgres)?;

        let literal_rows: Vec<Vec<String>> = rows
            .iter()
            .map(|row| row_values(row, &sources).iter().map(sql_literal).collect())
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
        let (columns, sources) =
            sql_transfer_columns(&result_columns(&source_data), config.target.mapping.as_ref(), Dialect::DuckDb)?;
        let params: Vec<Vec<serde_json::Value>> =
            rows.iter().map(|r| row_values(r, &sources)).collect();

        let statement = write_statement(config, &columns, &params, Dialect::Postgres)?;
        let counts = write_postgres(
            target_conn,
            config,
            statement.as_deref(),
            &params,
            CellKind::Native,
        )
        .await?;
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
        let (rows, source_columns) =
            Self::read_postgres_source(&pg_tool, &config.source.query, source_conn).await?;
        let (columns, sources) =
            sql_transfer_columns(&source_columns, config.target.mapping.as_ref(), Dialect::Postgres)?;
        let params: Vec<Vec<serde_json::Value>> =
            rows.iter().map(|r| row_values(r, &sources)).collect();

        let statement = write_statement(config, &columns, &params, Dialect::DuckDb)?;

        #[cfg(feature = "duckdb-integration")]
        {
            let mut conn = match config.target.connection.as_deref() {
                Some(path) => duckdb::Connection::open(path),
                None => duckdb::Connection::open_in_memory(),
            }
            .map_err(|e| {
                ToolError::Database(format!(
                    "Failed to open DuckDB target: {}",
                    redact::redact_url(&e.to_string())
                ))
            })?;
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

    /// Encode `value` for parameter type `ty` exactly as tokio-postgres would
    /// (type check included): Ok((sent as text?, bytes)) or the error text.
    fn encode(
        value: serde_json::Value,
        ty: tokio_postgres::types::Type,
        cells: CellKind,
    ) -> Result<(bool, Option<Vec<u8>>), String> {
        use tokio_postgres::types::IsNull;
        let p = json_to_pg_param(&value, &ty, cells)?;
        let mut buf = bytes::BytesMut::new();
        let is_null = p.to_sql_checked(&ty, &mut buf).map_err(|e| e.to_string())?;
        Ok((
            matches!(p.encode_format(&ty), tokio_postgres::types::Format::Text),
            match is_null {
                IsNull::Yes => None,
                IsNull::No => Some(buf.to_vec()),
            },
        ))
    }

    #[test]
    fn pg_params_follow_the_parameter_type() {
        use serde_json::json;
        use tokio_postgres::types::Type;
        const TEXT: bool = true;
        const BINARY: bool = false;
        let n = CellKind::Native;
        let sf = CellKind::SnowflakeText;
        let text = |s: &str| Ok((TEXT, Some(s.as_bytes().to_vec())));

        // The old binding sent a JSON integer as i64, which int4 refuses.
        let old: Box<dyn tokio_postgres::types::ToSql + Sync + Send> = Box::new(42i64);
        assert!(old
            .to_sql_checked(&Type::INT4, &mut bytes::BytesMut::new())
            .is_err());

        // Integers narrow natively; Snowflake strings ("42", "42.00") too.
        assert_eq!(
            encode(json!(42), Type::INT4, n),
            Ok((BINARY, Some(42i32.to_be_bytes().to_vec())))
        );
        assert_eq!(
            encode(json!("42.00"), Type::INT2, sf),
            Ok((BINARY, Some(42i16.to_be_bytes().to_vec())))
        );
        assert_eq!(
            encode(json!("7"), Type::INT8, sf),
            Ok((BINARY, Some(7i64.to_be_bytes().to_vec())))
        );
        assert!(encode(json!(1_i64 << 40), Type::INT4, n).is_err());
        assert!(encode(json!("abc"), Type::INT4, sf).is_err());
        assert_eq!(
            encode(json!("1.5"), Type::FLOAT8, sf),
            Ok((BINARY, Some(1.5f64.to_be_bytes().to_vec())))
        );
        assert_eq!(
            encode(json!(true), Type::BOOL, n),
            Ok((BINARY, Some(vec![1])))
        );
        assert_eq!(encode(json!("TRUE"), Type::BOOL, sf), text("TRUE"));
        // Numbers: only 0 and 1, as Postgres' own boolean input accepts.
        assert_eq!(encode(json!(1), Type::BOOL, n), Ok((BINARY, Some(vec![1]))));
        assert_eq!(encode(json!(0), Type::BOOL, n), Ok((BINARY, Some(vec![0]))));
        assert_eq!(encode(json!(1.0), Type::BOOL, n), Ok((BINARY, Some(vec![1]))));
        for bad in [json!(2), json!(-1), json!(0.5)] {
            let err = encode(bad.clone(), Type::BOOL, n).unwrap_err();
            assert!(err.contains("cannot convert"), "{bad}: {err}");
        }
        // Strings ("0", "1", "true", ...) go to Postgres as text, which
        // parses them (and rejects "2").
        assert_eq!(encode(json!("1"), Type::BOOL, n), text("1"));
        assert_eq!(encode(json!("2"), Type::BOOL, n), text("2"));

        // numeric / timestamptz / date / uuid / text: text format.
        assert_eq!(encode(json!(10.5), Type::NUMERIC, n), text("10.5"));
        assert_eq!(encode(json!("12.50"), Type::NUMERIC, sf), text("12.50"));
        assert_eq!(encode(json!(5), Type::TEXT, n), text("5"));
        assert_eq!(
            encode(json!("2026-01-02T03:04:05Z"), Type::TIMESTAMPTZ, n),
            text("2026-01-02T03:04:05Z")
        );
        // Snowflake epoch timestamp / date shapes are reformatted.
        let (fmt, bytes) = encode(json!("1781494755.203000000 1020"), Type::TIMESTAMPTZ, sf).unwrap();
        assert_eq!(fmt, TEXT);
        assert!(String::from_utf8(bytes.unwrap()).unwrap().starts_with("2026-"));
        assert_eq!(encode(json!("19000"), Type::DATE, sf), text("2022-01-08"));

        // jsonb: native JSON; a Snowflake VARIANT cell's text is parsed.
        let (fmt, bytes) = encode(json!("{\"k\":1}"), Type::JSONB, sf).unwrap();
        assert_eq!(fmt, BINARY);
        assert_eq!(bytes.unwrap()[1..], *b"{\"k\":1}");

        // null binds to any type.
        assert_eq!(encode(json!(null), Type::INT4, n).unwrap().1, None);
        assert_eq!(encode(json!(null), Type::NUMERIC, sf).unwrap().1, None);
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
    fn pg_connection_string_encodes_credentials_and_carries_tls() {
        use crate::tools::postgres_tls::PgTarget;
        let mut extra = serde_json::Map::new();
        extra.insert("host".to_string(), serde_json::json!("localhost"));
        extra.insert("user".to_string(), serde_json::json!("noetl"));
        extra.insert("password".to_string(), serde_json::json!("p@ss/w:rd?#"));
        extra.insert("database".to_string(), serde_json::json!("demo"));
        extra.insert("sslmode".to_string(), serde_json::json!("verify-full"));
        let target = PgTarget::parse(&pg_connection_string(None, &extra).unwrap()).unwrap();
        assert_eq!(target.config.get_password(), Some(&b"p@ss/w:rd?#"[..]));
        assert_eq!(target.config.get_dbname(), Some("demo"));
        assert_eq!(
            target.config.get_ssl_mode(),
            tokio_postgres::config::SslMode::Require
        );

        // The alias's sslmode overrides a literal connection's own.
        let conn = "postgresql://u:p@h:5432/d?sslmode=disable".to_string();
        let target = PgTarget::parse(&pg_connection_string(Some(&conn), &extra).unwrap()).unwrap();
        assert_eq!(
            target.config.get_ssl_mode(),
            tokio_postgres::config::SslMode::Require
        );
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
        // A plain key folds like the backend folds it; the transferred
        // column's spelling is used.
        assert_eq!(
            resolve_key_columns(&c, &cols(&["id", "name"]), Dialect::Postgres).unwrap(),
            Some(cols(&["id"]))
        );
        let err = resolve_key_columns(&c, &cols(&["name"]), Dialect::Postgres).unwrap_err();
        assert!(err.to_string().contains("'ID'"), "{err}");
        // ...and that surfaces through the statement builders, i.e. before
        // any write.
        assert!(row_statement(&c, &cols(&["name"]), Dialect::Postgres).is_err());
        assert!(snowflake_write_batches(&c, &cols(&["name"]), &[cols(&["'x'"])]).is_err());

        // Append mode ignores the key entirely.
        let mut c = c;
        c.mode = TransferMode::Append;
        assert_eq!(
            resolve_key_columns(&c, &cols(&["name"]), Dialect::Postgres).unwrap(),
            None
        );
    }

    #[test]
    fn quoted_keys_match_case_exactly() {
        use Dialect::*;
        let key = |k: &str| {
            upsert_config(serde_json::json!({
                "type": "postgres", "table": "t", "key_columns": [k]
            }))
        };
        // Source metadata reports bare labels, never SQL text: Postgres
        // returns `id` and `ID` for case-distinct columns "id" and "ID".
        let (columns, sources) =
            sql_transfer_columns(&cols(&["id", "ID", "name"]), None, Postgres).unwrap();
        assert_eq!(sources, cols(&["id", "ID", "name"]));
        // `id` is what Postgres makes of an unquoted name; `ID` is not, so it
        // stays a delimited identifier and is never folded.
        assert_eq!(columns, cols(&["id", r#""ID""#, "name"]));
        assert_eq!(quote_all(&columns, Postgres), cols(&[r#""id""#, r#""ID""#, r#""name""#]));
        assert_eq!(
            resolve_key_columns(&key(r#""id""#), &columns, Postgres).unwrap(),
            Some(cols(&["id"]))
        );
        assert_eq!(
            resolve_key_columns(&key(r#""ID""#), &columns, Postgres).unwrap(),
            Some(cols(&[r#""ID""#]))
        );
        // A plain key folds (lower on Postgres) and so matches `id`, not `ID`.
        assert_eq!(
            resolve_key_columns(&key("Id"), &columns, Postgres).unwrap(),
            Some(cols(&["id"]))
        );
        // The generated ON CONFLICT names the right one.
        assert!(row_statement(&key(r#""ID""#), &columns, Postgres)
            .unwrap()
            .contains(r#"ON CONFLICT ("ID") DO UPDATE SET "id" = EXCLUDED."id", "name" = EXCLUDED."name""#));
        // A transferred `ID` label alone: a quoted lowercase key doesn't match.
        let (only_upper, _) = sql_transfer_columns(&cols(&["ID", "name"]), None, Postgres).unwrap();
        assert!(resolve_key_columns(&key(r#""id""#), &only_upper, Postgres).is_err());
        assert!(resolve_key_columns(&key("id"), &only_upper, Postgres).is_err());

        // Snowflake folds unquoted names up: `ID` is canonical, `id` is not.
        let (sf, _) = sql_transfer_columns(&cols(&["ID", "id"]), None, Snowflake).unwrap();
        assert_eq!(sf, cols(&["ID", r#""id""#]));
        assert_eq!(
            resolve_key_columns(&key("Id"), &sf, Snowflake).unwrap(),
            Some(cols(&["ID"]))
        );
        assert_eq!(
            resolve_key_columns(&key(r#""id""#), &sf, Snowflake).unwrap(),
            Some(cols(&[r#""id""#]))
        );
        // Cross-backend: a Snowflake `ID` label still writes Postgres `id`,
        // while a Postgres `ID` label stays exact on Snowflake.
        assert_eq!(quote_ident(&sf[0], Postgres), r#""id""#);
        assert_eq!(quote_ident(&columns[1], Snowflake), r#""ID""#);
        assert_eq!(
            sql_transfer_columns(&cols(&["My Col", r#"a"b"#]), None, DuckDb).unwrap().0,
            cols(&[r#""My Col""#, r#""a""b""#])
        );

        // Author-written key / column syntax (mapping targets): quoted names
        // are exact, plain names fold.
        let columns = cols(&[r#""id""#, r#""ID""#, "name"]);
        for dialect in [Postgres, Snowflake] {
            assert_eq!(
                resolve_key_columns(&key(r#""ID""#), &columns, dialect).unwrap(),
                Some(cols(&[r#""ID""#])),
                "{dialect:?}"
            );
        }
        assert_eq!(
            resolve_key_columns(&key("Id"), &columns, Snowflake).unwrap(),
            Some(cols(&[r#""ID""#]))
        );
        // ...nor a plain column that folds to another case.
        assert!(resolve_key_columns(&key(r#""ID""#), &cols(&["id"]), Postgres).is_err());
        assert!(resolve_key_columns(&key(r#""id""#), &cols(&["id"]), Snowflake).is_err());
        assert_eq!(
            resolve_key_columns(&key(r#""ID""#), &cols(&["id"]), Snowflake).unwrap(),
            Some(cols(&["id"]))
        );
        // DuckDB resolves identifiers case-insensitively, quoted or not.
        assert_eq!(
            resolve_key_columns(&key(r#""ID""#), &cols(&["id"]), DuckDb).unwrap(),
            Some(cols(&["id"]))
        );
    }

    #[test]
    fn postgres_statements() {
        let columns = cols(&["id", "name", "amount"]);
        let pg = Dialect::Postgres;
        assert_eq!(
            build_insert_statement("public.t", &columns, None, pg),
            r#"INSERT INTO "public"."t" ("id", "name", "amount") VALUES ($1, $2, $3)"#
        );
        let key = cols(&["id"]);
        assert_eq!(
            build_insert_statement("public.t", &columns, Some(&key), pg),
            r#"INSERT INTO "public"."t" ("id", "name", "amount") VALUES ($1, $2, $3) ON CONFLICT ("id") DO UPDATE SET "name" = EXCLUDED."name", "amount" = EXCLUDED."amount""#
        );
        // Every column is part of the key -> nothing to update.
        let all = cols(&["id", "name", "amount"]);
        assert!(build_insert_statement("t", &columns, Some(&all), pg)
            .ends_with(r#"ON CONFLICT ("id", "name", "amount") DO NOTHING"#));

        // Through row_statement; a key spelled differently resolves to the
        // transferred column.
        let c = upsert_config(serde_json::json!({
            "type": "postgres", "table": "t", "key_columns": "ID"
        }));
        assert_eq!(
            row_statement(&c, &columns, pg).unwrap(),
            r#"INSERT INTO "t" ("id", "name", "amount") VALUES ($1, $2, $3) ON CONFLICT ("id") DO UPDATE SET "name" = EXCLUDED."name", "amount" = EXCLUDED."amount""#
        );
    }

    #[test]
    fn duckdb_statements() {
        let columns = cols(&["id", "name", "amount"]);
        let c = config_with(serde_json::json!({"type": "duckdb", "table": "t"}), "append");
        assert_eq!(
            row_statement(&c, &columns, Dialect::DuckDb).unwrap(),
            r#"INSERT INTO "t" ("id", "name", "amount") VALUES (?, ?, ?)"#
        );
        let c = upsert_config(serde_json::json!({
            "type": "duckdb", "table": "t", "key": "id"
        }));
        assert_eq!(
            row_statement(&c, &columns, Dialect::DuckDb).unwrap(),
            r#"INSERT INTO "t" ("id", "name", "amount") VALUES (?, ?, ?) ON CONFLICT ("id") DO UPDATE SET "name" = EXCLUDED."name", "amount" = EXCLUDED."amount""#
        );
    }

    #[test]
    fn identifiers_are_quoted_per_backend() {
        use Dialect::*;
        // Plain names fold like the unquoted name did; reserved words work.
        assert_eq!(quote_ident("order", Postgres), r#""order""#);
        assert_eq!(quote_ident("MyCol", Postgres), r#""mycol""#);
        assert_eq!(quote_ident("MyCol", Snowflake), r#""MYCOL""#);
        assert_eq!(quote_ident("MyCol", DuckDb), r#""MyCol""#);
        assert_eq!(quote_ident("c$1", Postgres), r#""c$1""#);
        // Other names are quoted verbatim, embedded quotes doubled, so an
        // HTTP field name can't break out of the identifier.
        assert_eq!(quote_ident("my col", Postgres), r#""my col""#);
        assert_eq!(quote_ident("1st", Snowflake), r#""1st""#);
        assert_eq!(
            quote_ident(r#"x"); DROP TABLE t; --"#, Postgres),
            r#""x""); DROP TABLE t; --""#
        );
        assert_eq!(quote_ident(r#"a"b"#, Postgres), r#""a""b""#);
        // Already quoted names are kept as written; malformed ones are not.
        assert_eq!(quote_ident(r#""MixedCase""#, Postgres), r#""MixedCase""#);
        assert_eq!(quote_ident(r#""a""b""#, Postgres), r#""a""b""#);
        assert_eq!(quote_ident(r#""a"b""#, Postgres), r#""""a""b""""#);

        // Qualified table names: each part on its own.
        assert_eq!(quote_table("public.t", Postgres), r#""public"."t""#);
        assert_eq!(quote_table("DB.Sch.T", Snowflake), r#""DB"."SCH"."T""#);
        assert_eq!(
            quote_table(r#"public."my.table""#, Postgres),
            r#""public"."my.table""#
        );
        assert_eq!(quote_table(" s . t ", DuckDb), r#""s"."t""#);
    }

    #[test]
    fn sql_source_mapping_is_target_to_source() {
        let mut m = HashMap::new();
        m.insert("target_id".to_string(), "source_id".to_string());
        m.insert("label".to_string(), "NAME".to_string());
        // Ordered by source SELECT position; the source spelling is kept for
        // reading rows (plain `NAME` folds to the Postgres label `name`).
        let (targets, sources) =
            sql_transfer_columns(&cols(&["name", "unused", "source_id"]), Some(&m), Dialect::Postgres)
                .unwrap();
        assert_eq!(targets, cols(&["label", "target_id"]));
        assert_eq!(sources, cols(&["name", "source_id"]));
        let row = serde_json::json!({"source_id": 7, "name": "n", "unused": 0});
        assert_eq!(
            row_values(&row, &sources),
            vec![serde_json::json!("n"), serde_json::json!(7)]
        );
        // Statements target the mapped (target) names.
        let c = upsert_config(serde_json::json!({
            "type": "postgres", "table": "t", "key_columns": "target_id"
        }));
        assert_eq!(
            row_statement(&c, &targets, Dialect::Postgres).unwrap(),
            r#"INSERT INTO "t" ("label", "target_id") VALUES ($1, $2) ON CONFLICT ("target_id") DO UPDATE SET "label" = EXCLUDED."label""#
        );
        // A key naming the *source* column is not a transferred column.
        let c = upsert_config(serde_json::json!({
            "type": "postgres", "table": "t", "key_columns": "source_id"
        }));
        assert!(row_statement(&c, &targets, Dialect::Postgres).is_err());
        // A mapped source column the query doesn't return is an error.
        let pg = Dialect::Postgres;
        let err = sql_transfer_columns(&cols(&["name"]), Some(&m), pg).unwrap_err();
        assert!(err.to_string().contains("source_id"), "{err}");
        // Ties on one source column break by target name.
        let mut m = HashMap::new();
        m.insert("b".to_string(), "x".to_string());
        m.insert("a".to_string(), "x".to_string());
        assert_eq!(
            sql_transfer_columns(&cols(&["x"]), Some(&m), pg).unwrap(),
            (cols(&["a", "b"]), cols(&["x", "x"]))
        );
        // Unknown source schema (empty source): sorted by target name.
        let mut m = HashMap::new();
        m.insert("z".to_string(), "s1".to_string());
        m.insert("y".to_string(), "s2".to_string());
        assert_eq!(
            sql_transfer_columns(&[], Some(&m), pg).unwrap(),
            (cols(&["y", "z"]), cols(&["s2", "s1"]))
        );
        // No mapping: source columns as-is.
        assert_eq!(
            sql_transfer_columns(&cols(&["b", "a"]), None, pg).unwrap(),
            (cols(&["b", "a"]), cols(&["b", "a"]))
        );
        // Case-distinct source columns: a quoted mapping source picks the
        // exact label, a plain one the label it folds to.
        let mut m = HashMap::new();
        m.insert("upper".to_string(), r#""ID""#.to_string());
        m.insert("lower".to_string(), "Id".to_string());
        assert_eq!(
            sql_transfer_columns(&cols(&["id", "ID"]), Some(&m), pg).unwrap(),
            (cols(&["lower", "upper"]), cols(&["id", "ID"]))
        );
        let mut m = HashMap::new();
        m.insert("x".to_string(), r#""Id""#.to_string());
        assert!(sql_transfer_columns(&cols(&["id", "ID"]), Some(&m), pg).is_err());
    }

    #[test]
    fn mapping_source_never_case_folds_onto_a_quoted_label() {
        use Dialect::{Postgres, Snowflake};
        let map = |source: &str| {
            let mut m = HashMap::new();
            m.insert("t".to_string(), source.to_string());
            m
        };
        // A solitary case-distinct label is not a fallback match: Postgres
        // `id` denotes `id`, not the quoted `ID`; Snowflake `ID` denotes `ID`,
        // not the quoted `id`.
        assert!(sql_transfer_columns(&cols(&["ID"]), Some(&map("id")), Postgres).is_err());
        assert!(sql_transfer_columns(&cols(&["ID"]), Some(&map("iD")), Postgres).is_err());
        assert!(sql_transfer_columns(&cols(&["id"]), Some(&map("ID")), Snowflake).is_err());
        assert!(sql_transfer_columns(&cols(&["id"]), Some(&map("Id")), Snowflake).is_err());
        assert_eq!(find_source_column(&cols(&["ID"]), "id", Postgres), None);
        assert_eq!(find_source_column(&cols(&["id"]), "ID", Snowflake), None);
        // The valid folded matches still resolve.
        assert_eq!(
            sql_transfer_columns(&cols(&["id"]), Some(&map("ID")), Postgres).unwrap(),
            (cols(&["t"]), cols(&["id"]))
        );
        assert_eq!(
            sql_transfer_columns(&cols(&["ID"]), Some(&map("id")), Snowflake).unwrap(),
            (cols(&["t"]), cols(&["ID"]))
        );
        // A quoted mapping source still picks its exact label.
        assert_eq!(find_source_column(&cols(&["ID"]), r#""ID""#, Postgres), Some(0));
        assert_eq!(find_source_column(&cols(&["id"]), r#""id""#, Snowflake), Some(0));
    }

    #[test]
    fn http_mapping_is_sorted_by_target() {
        let mut m = HashMap::new();
        m.insert("post_id".to_string(), "id".to_string());
        m.insert("body".to_string(), "text".to_string());
        assert_eq!(
            http_transfer_columns(&[], Some(&m)).unwrap(),
            (cols(&["body", "post_id"]), cols(&["text", "id"]))
        );
        let rows = vec![serde_json::json!({"b": 1, "a": 2})];
        assert_eq!(
            http_transfer_columns(&rows, None).unwrap(),
            (cols(&["a", "b"]), cols(&["a", "b"]))
        );
    }

    #[test]
    fn keys_are_validated_on_an_empty_source() {
        let empty: Vec<Vec<serde_json::Value>> = Vec::new();
        let c = upsert_config(serde_json::json!({
            "type": "postgres", "table": "t", "key_columns": "nope"
        }));
        // Columns known from the source schema (or the mapping keys).
        let err = write_statement(&c, &cols(&["id", "name"]), &empty, Dialect::Postgres)
            .unwrap_err();
        assert!(err.to_string().contains("'nope'"), "{err}");
        assert!(snowflake_write_batches(&c, &cols(&["id", "name"]), &[]).is_err());
        // A valid key on an empty source writes nothing.
        let c = upsert_config(serde_json::json!({
            "type": "postgres", "table": "t", "key_columns": "id"
        }));
        assert_eq!(
            write_statement(&c, &cols(&["id", "name"]), &empty, Dialect::Postgres).unwrap(),
            None
        );
        // A custom query's placeholder count is checked too.
        let c = config_with(
            serde_json::json!({"type": "postgres", "query": "INSERT INTO t VALUES (%s)"}),
            "append",
        );
        assert!(write_statement(&c, &cols(&["id", "name"]), &empty, Dialect::Postgres).is_err());
        assert!(snowflake_write_batches(&c, &cols(&["id", "name"]), &[]).is_err());
    }

    #[test]
    fn unknown_columns_on_an_empty_source_skip_key_validation_and_write_nothing() {
        // Deliberate: an empty HTTP source without a mapping has no known
        // columns, so the key can't be verified -- but such a run writes no
        // rows, so a wrong key can't do harm, and failing would break valid
        // empty runs.  The key is checked on the first run that has rows.
        let empty: Vec<Vec<serde_json::Value>> = Vec::new();
        let c = upsert_config(serde_json::json!({
            "type": "postgres", "table": "t", "key_columns": "nope"
        }));
        assert_eq!(write_statement(&c, &[], &empty, Dialect::Postgres).unwrap(), None);
        assert!(snowflake_write_batches(&c, &[], &[]).unwrap().is_empty());
        // With rows, the columns are known and the bad key is rejected.
        let rows = vec![vec![serde_json::json!(1)]];
        assert!(write_statement(&c, &cols(&["id"]), &rows, Dialect::Postgres).is_err());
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
        // Quoted %s and %% (literal percent) are not placeholders; comment
        // text is left untouched.
        assert_eq!(
            bind_custom_query(
                "INSERT INTO t (id, name) VALUES (%s, %s || '%s' || '100%%' || 5 %% 2) -- 5 %% off",
                BindStyle::Dollar,
                &columns
            )
            .unwrap(),
            "INSERT INTO t (id, name) VALUES ($1, $2 || '%s' || '100%%' || 5 % 2) -- 5 %% off"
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
    fn placeholders_in_comments_and_dollar_quotes_are_ignored() {
        let columns = cols(&["id", "name"]);
        // `%s` in a line comment is neither counted nor replaced.
        let q = "INSERT INTO t (id, name) -- binds %s, %s, %s\nVALUES (%s, %s)";
        assert_eq!(
            bind_custom_query(q, BindStyle::Dollar, &columns).unwrap(),
            "INSERT INTO t (id, name) -- binds %s, %s, %s\nVALUES ($1, $2)"
        );
        // ...nor in a block comment (which may span lines).
        let q = "/* upsert: %s\n %s %s */ INSERT INTO t VALUES (%s, /* %s */ %s)";
        assert_eq!(
            bind_custom_query(q, BindStyle::Question, &columns).unwrap(),
            "/* upsert: %s\n %s %s */ INSERT INTO t VALUES (?, /* %s */ ?)"
        );
        // A line comment ends at the newline; code after it is scanned.
        let (_, percents, _) = rewrite_placeholders("-- %s\n%s -- %s", Dialect::Postgres, |_| None);
        assert_eq!(percents, 1);
        // `$$...$$` and `$tag$...$tag$` text: `$n` and `%s` inside are text.
        let q = "INSERT INTO t VALUES (%s, %s || $$ costs $1 or %s $$ || $fn$ $2 'x %s $fn$)";
        assert_eq!(
            bind_custom_query(q, BindStyle::Dollar, &columns).unwrap(),
            "INSERT INTO t VALUES ($1, $2 || $$ costs $1 or %s $$ || $fn$ $2 'x %s $fn$)"
        );
        let (_, percents, dollars) =
            rewrite_placeholders("SELECT $$ $1 $$, $a$ $$ %s $a$, $3", Dialect::Postgres, |_| None);
        assert_eq!((percents, dollars), (0, 1));
        // So a dollar-quoted `$1` no longer counts as mixing forms.
        assert!(bind_custom_query("SELECT %s, %s, $$ $1 $$", BindStyle::Dollar, &columns).is_ok());
        // Snowflake literal substitution skips them too.
        assert_eq!(
            substitute_literals(
                "INSERT INTO t VALUES (%s, %s) -- %s\n/* $1 */",
                &columns,
                &cols(&["1", "'a'"])
            )
            .unwrap(),
            "INSERT INTO t VALUES (1, 'a') -- %s\n/* $1 */"
        );
        // `$` inside an identifier is neither a placeholder nor a quote.
        let (sql, _, dollars) = rewrite_placeholders("SELECT c$1, x$y$ FROM t WHERE a = $1", Dialect::Postgres, |ph| {
            matches!(ph, Placeholder::Dollar(1)).then(|| "?".to_string())
        });
        assert_eq!(sql, "SELECT c$1, x$y$ FROM t WHERE a = ?");
        assert_eq!(dollars, 1);
    }

    #[test]
    fn nested_comments_and_escape_strings_hide_placeholders() {
        use Dialect::*;
        let columns = cols(&["id", "name"]);
        let count = |q: &str, d| {
            let (_, p, n) = rewrite_placeholders(q, d, |_| None);
            (p, n)
        };
        // Postgres block comments nest: `%s` after the inner `*/` is still
        // inside the outer comment.
        let q = "/* outer /* inner */ %s */ INSERT INTO t VALUES (%s, %s)";
        assert_eq!(
            bind_custom_query(q, BindStyle::Dollar, &columns).unwrap(),
            "/* outer /* inner */ %s */ INSERT INTO t VALUES ($1, $2)"
        );
        assert_eq!(count("/* a /* b /* c */ $1 */ %s */ %s", Postgres), (1, 0));
        // Snowflake comments don't nest: the first `*/` closes it.
        assert_eq!(count("/* outer /* inner */ %s", Snowflake), (1, 0));

        // An E-string takes backslash escapes: `\'` doesn't end it.
        let q = r"INSERT INTO t VALUES (%s, %s || E'it\'s %s')";
        assert_eq!(
            bind_custom_query(q, BindStyle::Dollar, &columns).unwrap(),
            r"INSERT INTO t VALUES ($1, $2 || E'it\'s %s')"
        );
        assert_eq!(count(r"SELECT e'\\', %s", Postgres), (1, 0));
        assert_eq!(count(r"SELECT E'a''b\'c %s', %s", Postgres), (1, 0));
        // A standard string has no backslash escape: `'a\'` is complete.
        assert_eq!(count(r"SELECT 'a\', %s", Postgres), (1, 0));
        // `E` ending a longer word is not an escape-string prefix.
        assert_eq!(count(r"SELECT name'a\', %s", Postgres), (1, 0));
        // Doubled quotes keep a string open.
        assert_eq!(count("SELECT 'it''s %s', %s", Postgres), (1, 0));
        // Snowflake strings take backslash escapes.
        assert_eq!(count(r"SELECT 'it\'s %s', %s", Snowflake), (1, 0));
        assert_eq!(
            substitute_literals(r"INSERT INTO t VALUES (%s, '\' %s', %s)", &columns, &cols(&["1", "2"]))
                .unwrap(),
            r"INSERT INTO t VALUES (1, '\' %s', 2)"
        );
    }

    #[test]
    fn integral_strings_parse_exactly() {
        use serde_json::json;
        use tokio_postgres::types::Type;
        let sf = CellKind::SnowflakeText;
        // 2^53 + 1: an f64 round-trip would give 9007199254740992.
        for s in ["9007199254740993", "9007199254740993.0", "9007199254740993.000", "+9007199254740993."] {
            assert_eq!(json_integer(&json!(s)), Some(9_007_199_254_740_993), "{s}");
            assert_eq!(
                encode(json!(s), Type::INT8, sf),
                Ok((false, Some(9_007_199_254_740_993i64.to_be_bytes().to_vec()))),
                "{s}"
            );
        }
        assert_eq!(json_integer(&json!("-42.00")), Some(-42));
        assert_eq!(json_integer(&json!(" 7 ")), Some(7));
        assert_eq!(json_integer(&json!("9223372036854775807.0")), Some(i64::MAX));
        assert_eq!(json_integer(&json!("-9223372036854775808")), Some(i64::MIN));
        // Fractions, exponents, out-of-range and junk are conversion errors.
        for s in ["1.5", "9007199254740993.01", "9223372036854775808", "1e3", ".0", "-", "1.2.0", "0x10", ""] {
            assert_eq!(json_integer(&json!(s)), None, "{s}");
            assert!(encode(json!(s), Type::INT8, sf).is_err(), "{s}");
        }
        assert!(encode(json!("70000.0"), Type::INT2, sf).is_err());
        // JSON numbers: integers exact; whole floats in range only.
        assert_eq!(json_integer(&json!(9_007_199_254_740_993_i64)), Some(9_007_199_254_740_993));
        assert_eq!(json_integer(&json!(42.0)), Some(42));
        assert_eq!(json_integer(&json!(42.5)), None);
        assert_eq!(json_integer(&json!(u64::MAX)), None);
        assert_eq!(json_integer(&json!(1e19)), None);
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
            r#"MERGE INTO "DB"."S"."T" AS tgt USING (SELECT 2 AS "ID", 'c' AS "NAME" UNION ALL SELECT 1 AS "ID", 'z' AS "NAME") AS src ON tgt."ID" = src."ID" WHEN MATCHED THEN UPDATE SET "NAME" = src."NAME" WHEN NOT MATCHED THEN INSERT ("ID", "NAME") VALUES (src."ID", src."NAME")"#
        );
        // All-key: insert-only MERGE.
        let m = build_snowflake_merge("T", &columns, &rows, &cols(&["id", "name"]));
        assert!(!m.contains("WHEN MATCHED"), "{m}");
        assert!(
            m.contains(r#"ON tgt."ID" = src."ID" AND tgt."NAME" = src."NAME""#),
            "{m}"
        );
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
                vec![r#"INSERT INTO "T" ("ID", "NAME") VALUES (1, 'a'), (2, 'b')"#.to_string()],
                vec![r#"INSERT INTO "T" ("ID", "NAME") VALUES (3, 'c')"#.to_string()],
            ]
        );

        // Replace: TRUNCATE before the first chunk.
        c.mode = TransferMode::Replace;
        let b = snowflake_write_batches(&c, &columns, &rows).unwrap();
        assert_eq!(b[0], vec![r#"TRUNCATE TABLE "T""#.to_string()]);
        assert_eq!(b.len(), 3);

        // Upsert: one MERGE per chunk.
        let mut c = upsert_config(serde_json::json!({
            "type": "snowflake", "table": "T", "key_columns": "id"
        }));
        c.chunk_size = 2;
        let b = snowflake_write_batches(&c, &columns, &rows).unwrap();
        assert_eq!(b.len(), 2);
        assert!(b
            .iter()
            .all(|batch| batch.len() == 1 && batch[0].starts_with(r#"MERGE INTO "T""#)));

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
    fn snowflake_literals_escape_backslashes() {
        use serde_json::json;
        // Backslash escaped before quotes are doubled.
        assert_eq!(sql_literal(&json!(r"C:\temp")), r"'C:\\temp'");
        assert_eq!(sql_literal(&json!("it's")), "'it''s'");
        let hostile = r"\'; DROP TABLE t; --";
        assert_eq!(sql_literal(&json!(hostile)), r"'\\''; DROP TABLE t; --'");
        // Trailing backslash cannot escape the closing quote.
        assert_eq!(sql_literal(&json!(r"a\")), r"'a\\'");
        // JSON text (VARIANT) is escaped the same way.
        assert_eq!(sql_literal(&json!({"p": r"C:\t"})), r#"'{"p":"C:\\\\t"}'"#);

        let columns = cols(&["id", "name"]);
        let rows: Vec<Vec<String>> = [r"C:\temp", hostile]
            .iter()
            .enumerate()
            .map(|(i, s)| vec![sql_literal(&json!(i + 1)), sql_literal(&json!(s))])
            .collect();
        // Generated MERGE.
        let c = upsert_config(json!({"type": "snowflake", "table": "T", "key_columns": "id"}));
        let b = snowflake_write_batches(&c, &columns, &rows).unwrap();
        assert_eq!(
            b,
            vec![vec![
                r#"MERGE INTO "T" AS tgt USING (SELECT 1 AS "ID", 'C:\\temp' AS "NAME" UNION ALL SELECT 2 AS "ID", '\\''; DROP TABLE t; --' AS "NAME") AS src ON tgt."ID" = src."ID" WHEN MATCHED THEN UPDATE SET "NAME" = src."NAME" WHEN NOT MATCHED THEN INSERT ("ID", "NAME") VALUES (src."ID", src."NAME")"#
                    .to_string()
            ]]
        );
        // Custom `%s` substitution.
        let c = config_with(
            json!({"type": "snowflake", "query": "INSERT INTO X VALUES (%s, %s)"}),
            "append",
        );
        assert_eq!(
            snowflake_write_batches(&c, &columns, &rows).unwrap(),
            vec![vec![
                r"INSERT INTO X VALUES (1, 'C:\\temp')".to_string(),
                r"INSERT INTO X VALUES (2, '\\''; DROP TABLE t; --')".to_string(),
            ]]
        );
    }

    #[test]
    fn bind_params_keep_backslashes_verbatim() {
        use tokio_postgres::types::Type;
        // Postgres / DuckDB targets bind values, so a backslash is never
        // escaped (no inlined literal, standard_conforming_strings irrelevant).
        let v = serde_json::json!(r"C:\temp \'x");
        let p = json_to_pg_param(&v, &Type::TEXT, CellKind::Native).unwrap();
        assert_eq!(format!("{p:?}"), format!("{:?}", PgText(r"C:\temp \'x".to_string())));
        #[cfg(feature = "duckdb-integration")]
        {
            let d = json_to_duckdb_param(&v);
            let expected: Box<dyn duckdb::ToSql> = Box::new(r"C:\temp \'x".to_string());
            assert_eq!(
                format!("{:?}", d.to_sql().unwrap()),
                format!("{:?}", expected.to_sql().unwrap())
            );
        }
    }

    #[test]
    fn snowflake_replace_with_empty_source_still_truncates() {
        let c = config_with(serde_json::json!({"type": "snowflake", "table": "T"}), "replace");
        assert_eq!(
            snowflake_write_batches(&c, &[], &[]).unwrap(),
            vec![vec![r#"TRUNCATE TABLE "T""#.to_string()]]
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
            let (columns, sources) =
                sql_transfer_columns(&cols(&["id", "name"]), c.target.mapping.as_ref(), Dialect::DuckDb)
                    .unwrap();
            let params: Vec<Vec<serde_json::Value>> =
                rows.iter().map(|r| row_values(r, &sources)).collect();
            let stmt = write_statement(c, &columns, &params, Dialect::DuckDb).unwrap();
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
            let stmt = row_statement(&replace, &columns, Dialect::DuckDb).unwrap();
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

        #[test]
        fn reserved_identifiers_and_mapping() {
            let mut conn = duckdb::Connection::open_in_memory().unwrap();
            conn.execute_batch(
                r#"CREATE TABLE "order" ("select" BIGINT PRIMARY KEY, label VARCHAR)"#,
            )
            .unwrap();
            let c = upsert_config(serde_json::json!({
                "type": "duckdb", "table": "order", "key_columns": "select",
                "mapping": {"select": "id", "label": "name"}
            }));
            write(&mut conn, &c, vec![serde_json::json!({"id": 1, "name": "a"})]);
            write(&mut conn, &c, vec![serde_json::json!({"id": 1, "name": "b"})]);
            let mut stmt = conn
                .prepare(r#"SELECT "select", label FROM "order""#)
                .unwrap();
            let rows: Vec<(i64, String)> = stmt
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
                .unwrap()
                .map(|r| r.unwrap())
                .collect();
            assert_eq!(rows, vec![(1, "b".into())]);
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
                Self::create_with(url, "id BIGINT PRIMARY KEY, name TEXT").await
            }

            async fn create_with(url: &str, columns_ddl: &str) -> Self {
                let name = format!("noetl_transfer_it_{}", uuid::Uuid::new_v4().simple());
                let pg = PostgresTool::new();
                pg.execute_query(
                    &format!("CREATE TABLE {name} ({columns_ddl})"),
                    &[],
                    url,
                    None,
                    true,
                )
                .await
                .unwrap();
                Self { name, url: url.to_string(), pg }
            }

            /// For the typed table: (id, amount as text, ts as UTC ISO, "order").
            async fn typed_rows(&self) -> Vec<(i64, String, String, i64)> {
                let res = self
                    .pg
                    .execute_query(
                        &format!(
                            "SELECT id::int8 AS id, amount::text AS amount, \
                             to_char(ts AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS') AS ts, \
                             \"order\"::int8 AS ord FROM {} ORDER BY id",
                            self.name
                        ),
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
                            // NULL amounts read back as "" (asserted separately).
                            r["amount"].as_str().unwrap_or_default().to_string(),
                            r["ts"].as_str().unwrap().to_string(),
                            r["ord"].as_i64().unwrap(),
                        )
                    })
                    .collect()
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

        /// Case-distinct quoted columns "id" and "ID": the source reports bare
        /// labels `id` / `ID`, each lands in its own column, and a quoted key
        /// picks the exact one while a plain key folds to "id".
        #[tokio::test]
        async fn case_distinct_quoted_columns() {
            let Some(url) = url() else { return };
            let t = Table::create_with(
                &url,
                r#""id" BIGINT UNIQUE, "ID" BIGINT UNIQUE, name TEXT"#,
            )
            .await;
            let read = || async {
                let res = t
                    .pg
                    .execute_query(
                        &format!(r#"SELECT "id" AS lo, "ID" AS hi, name FROM {} ORDER BY lo"#, t.name),
                        &[],
                        &t.url,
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
                            r["lo"].as_i64().unwrap(),
                            r["hi"].as_i64().unwrap(),
                            r["name"].as_str().unwrap().to_string(),
                        )
                    })
                    .collect::<Vec<_>>()
            };
            let src = |lo: i64, hi: i64, name: &str| {
                format!(r#"SELECT {lo}::bigint AS "id", {hi}::bigint AS "ID", '{name}'::text AS name"#)
            };
            let key = |k: &str| serde_json::json!({"table": t.name, "key_columns": k});

            run(&url, &src(1, 10, "a"), key(r#""ID""#), "upsert").await.unwrap();
            assert_eq!(read().await, vec![(1, 10, "a".to_string())]);
            // Conflict on "ID" (10): "id" and name are updated.
            run(&url, &src(2, 10, "b"), key(r#""ID""#), "upsert").await.unwrap();
            assert_eq!(read().await, vec![(2, 10, "b".to_string())]);
            // Conflict on "id" (2) via the quoted key: "ID" is updated.
            run(&url, &src(2, 20, "c"), key(r#""id""#), "upsert").await.unwrap();
            assert_eq!(read().await, vec![(2, 20, "c".to_string())]);
            // A plain key folds to "id".
            run(&url, &src(2, 30, "d"), key("ID"), "upsert").await.unwrap();
            assert_eq!(read().await, vec![(2, 30, "d".to_string())]);
            // A quoted key of another case names no transferred column.
            let err = run(&url, &src(3, 40, "e"), key(r#""Id""#), "upsert").await.unwrap_err();
            assert!(err.to_string().contains("not among the transferred columns"), "{err}");
            t.drop().await;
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

        /// INT4 / NUMERIC / TIMESTAMPTZ columns plus a reserved-word column.
        const TYPED_DDL: &str =
            "id INT4 PRIMARY KEY, amount NUMERIC(12,2), ts TIMESTAMPTZ, \"order\" INT4";

        fn ts(s: &str) -> String {
            s.to_string()
        }

        #[tokio::test]
        async fn generated_upsert_binds_int4_numeric_timestamptz() {
            let Some(url) = url() else { return };
            let t = Table::create_with(&url, TYPED_DDL).await;
            let target = serde_json::json!({"table": t.name, "key_columns": "id"});
            // JSON integers (i64), a float8 into numeric, a timestamptz string.
            let first = run(
                &url,
                "SELECT 1 AS id, 10.5::float8 AS amount, \
                 '2026-01-02T03:04:05Z'::timestamptz AS ts, 2 AS \"order\" \
                 UNION ALL SELECT 2, 3.25, '2026-02-03T00:00:00Z', 3",
                target.clone(),
                "upsert",
            )
            .await;
            // Text values into numeric / timestamptz.
            let second = run(
                &url,
                "SELECT 1 AS id, '99.99'::text AS amount, \
                 '2026-03-04T05:06:07+00:00'::text AS ts, 4 AS \"order\"",
                target,
                "upsert",
            )
            .await;
            let rows = t.typed_rows().await;
            t.drop().await;
            first.unwrap();
            second.unwrap();
            assert_eq!(
                rows,
                vec![
                    (1, "99.99".into(), ts("2026-03-04T05:06:07"), 4),
                    (2, "3.25".into(), ts("2026-02-03T00:00:00"), 3),
                ]
            );
        }

        #[tokio::test]
        async fn custom_percent_s_query_needs_no_casts() {
            let Some(url) = url() else { return };
            let t = Table::create_with(&url, TYPED_DDL).await;
            let target = serde_json::json!({
                "query": format!(
                    "INSERT INTO {} (id, amount, ts, \"order\") VALUES (%s, %s, %s, %s) \
                     ON CONFLICT (id) DO UPDATE SET amount = EXCLUDED.amount, \
                     ts = EXCLUDED.ts, \"order\" = EXCLUDED.\"order\"",
                    t.name
                )
            });
            let first = run(
                &url,
                "SELECT 5 AS id, 1.5::float8 AS amount, \
                 '2026-01-01T00:00:00Z'::timestamptz AS ts, 6 AS \"order\"",
                target.clone(),
                "append",
            )
            .await;
            let second = run(
                &url,
                "SELECT 5::int8 AS id, '7.25'::text AS amount, \
                 '2026-05-06T07:08:09Z'::text AS ts, 9::int8 AS \"order\"",
                target,
                "upsert",
            )
            .await;
            let rows = t.typed_rows().await;
            t.drop().await;
            first.unwrap();
            second.unwrap();
            assert_eq!(rows, vec![(5, "7.25".into(), ts("2026-05-06T07:08:09"), 9)]);
        }

        #[tokio::test]
        async fn snowflake_shaped_string_rows_bind_to_typed_columns() {
            let Some(url) = url() else { return };
            let t = Table::create_with(&url, TYPED_DDL).await;
            let c: TransferConfig = serde_json::from_value(serde_json::json!({
                "source": {"type": "snowflake", "query": "SELECT 1"},
                "target": {
                    "type": "postgres", "table": t.name, "connection": url,
                    "key_columns": "id"
                },
                "mode": "upsert"
            }))
            .unwrap();
            // Snowflake returns upper-case column names and string cells.
            let columns = cols(&["ID", "AMOUNT", "TS", "ORDER"]);
            let params = vec![
                vec![
                    serde_json::json!("7"),
                    serde_json::json!("12.50"),
                    serde_json::json!("1781494755.203000000 1020"),
                    serde_json::json!("8"),
                ],
                vec![
                    serde_json::json!("9"),
                    serde_json::Value::Null,
                    serde_json::json!("2026-01-01T00:00:00Z"),
                    serde_json::json!("10.0"),
                ],
            ];
            let stmt = write_statement(&c, &columns, &params, Dialect::Postgres).unwrap();
            let res = write_postgres(
                &url,
                &c,
                stmt.as_deref(),
                &params,
                CellKind::SnowflakeText,
            )
            .await;
            let res2 = t
                .pg
                .execute_query(
                    &format!("SELECT count(*)::int8 AS n FROM {} WHERE amount IS NULL", t.name),
                    &[],
                    &url,
                    None,
                    true,
                )
                .await
                .unwrap();
            let rows = t.typed_rows().await;
            t.drop().await;
            assert_eq!(res.unwrap(), (2, 1));
            assert_eq!(res2.data.unwrap()["rows"][0]["n"], serde_json::json!(1));
            let expected_ts = chrono::DateTime::from_timestamp(1781494755, 0)
                .unwrap()
                .format("%Y-%m-%dT%H:%M:%S")
                .to_string();
            assert_eq!(rows[0], (7, "12.50".into(), expected_ts, 8));
            assert_eq!(rows[1].0, 9);
            assert_eq!(rows[1].2, "2026-01-01T00:00:00");
            assert_eq!(rows[1].3, 10);
        }

        #[tokio::test]
        async fn mapping_writes_target_columns_from_source_columns() {
            let Some(url) = url() else { return };
            let t = Table::create(&url).await;
            let target = serde_json::json!({
                "table": t.name,
                "key_columns": "id",
                "mapping": {"id": "source_id", "name": "source_name"}
            });
            let res = run(
                &url,
                "SELECT 'ignored'::text AS extra, 'm'::text AS source_name, 5 AS source_id",
                target.clone(),
                "upsert",
            )
            .await;
            let rows = t.rows().await;
            t.drop().await;
            res.unwrap();
            assert_eq!(rows, vec![(5, "m".into())]);
        }

        #[tokio::test]
        async fn empty_source_still_validates_upsert_keys() {
            let Some(url) = url() else { return };
            let t = Table::create(&url).await;
            let empty = "SELECT 1::bigint AS id, 'x'::text AS name WHERE false";
            let bad = run(
                &url,
                empty,
                serde_json::json!({"table": t.name, "key_columns": "nope"}),
                "upsert",
            )
            .await;
            let good = run(
                &url,
                empty,
                serde_json::json!({"table": t.name, "key_columns": "id"}),
                "upsert",
            )
            .await;
            t.drop().await;
            let err = bad.unwrap_err();
            assert!(matches!(err, ToolError::Configuration(_)), "{err}");
            assert!(err.to_string().contains("'nope'"), "{err}");
            good.unwrap();
        }
    }
}
