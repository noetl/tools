//! Snowflake database query execution tool.
//!
//! This tool uses the Snowflake SQL REST API to execute queries.
//! See: https://docs.snowflake.com/en/developer-guide/sql-api/

use async_trait::async_trait;
use base64::Engine;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

use crate::context::ExecutionContext;
use crate::error::ToolError;
use crate::redact;
use crate::registry::{Tool, ToolConfig};
use crate::result::ToolResult;
use crate::template::TemplateEngine;

/// Snowflake tool configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnowflakeConfig {
    /// Base64-encoded SQL command(s).
    #[serde(alias = "commands_b64")]
    pub command_b64: Option<String>,

    /// Plain SQL command (alternative to base64).
    pub command: Option<String>,

    /// Multiple SQL commands.
    pub commands: Option<Vec<String>>,

    /// Snowflake account identifier (e.g., "myaccount" or "myaccount.us-east-1").
    pub account: String,

    /// Username.
    pub user: String,

    /// Password (for password authentication).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub password: Option<String>,

    /// Private key in PEM format (for key-pair authentication).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub private_key: Option<String>,

    /// Passphrase for encrypted private key.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub private_key_passphrase: Option<String>,

    /// Public key in PEM format (for the key-pair JWT fingerprint).  Optional —
    /// only needed when using key-pair auth; carried alongside `private_key`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub public_key: Option<String>,

    /// Warehouse name.
    #[serde(default = "default_warehouse")]
    pub warehouse: String,

    /// Database name.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,

    /// Schema name.
    #[serde(default = "default_schema")]
    pub schema: String,

    /// User role.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
}

fn default_warehouse() -> String {
    "COMPUTE_WH".to_string()
}

fn default_schema() -> String {
    "PUBLIC".to_string()
}

/// Split a SQL block into individual statements on `;`.
///
/// The Snowflake SQL REST API executes one statement per request by default
/// (`MULTI_STATEMENT_COUNT=1`); a multi-statement block sent whole fails with
/// code 000008.  Trim each piece, drop empties, and drop statements that are
/// only line comments (so a trailing `-- note` or a stray `;` doesn't become
/// an empty request).  A leading `-- comment` line on an otherwise-real
/// statement is preserved (Snowflake accepts it).
fn split_sql_statements(sql: &str) -> Vec<String> {
    sql.split(';')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .filter(|s| {
            s.lines().any(|l| {
                let t = l.trim();
                !t.is_empty() && !t.starts_with("--")
            })
        })
        .collect()
}

/// Result from a single SQL statement execution.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatementResult {
    /// Status of the statement execution.
    pub status: String,

    /// Number of rows affected or returned.
    pub row_count: usize,

    /// Result data (for SELECT queries).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<Vec<serde_json::Value>>,

    /// Column names.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub columns: Option<Vec<String>>,

    /// Error message if failed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Snowflake SQL API response.
#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct SnowflakeResponse {
    #[serde(default)]
    data: Vec<Vec<serde_json::Value>>,
    #[serde(rename = "resultSetMetaData")]
    result_set_meta_data: Option<ResultSetMetaData>,
    message: Option<String>,
    #[serde(rename = "statementHandle")]
    statement_handle: Option<String>,
    #[serde(rename = "statementStatusUrl")]
    statement_status_url: Option<String>,
}

#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct ResultSetMetaData {
    #[serde(rename = "rowType")]
    row_type: Option<Vec<RowType>>,
    #[serde(rename = "numRows")]
    num_rows: Option<i64>,
}

#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct RowType {
    name: String,
    #[serde(rename = "type")]
    data_type: Option<String>,
}

/// Snowflake login response.
#[derive(Debug, Deserialize)]
struct LoginResponse {
    data: Option<LoginData>,
    message: Option<String>,
    success: Option<bool>,
}

#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct LoginData {
    token: Option<String>,
    #[serde(rename = "masterToken")]
    master_token: Option<String>,
}

/// Snowflake query execution tool.
pub struct SnowflakeTool {
    http_client: Client,
    template_engine: TemplateEngine,
}

impl SnowflakeTool {
    /// Create a new Snowflake tool.
    pub fn new() -> Self {
        // Snowflake's SQL REST API rejects requests without a User-Agent
        // (error 391903 "Invalid or empty User-Agent header set: null").
        // reqwest doesn't set one by default, so pin it on the client.
        let http_client = Client::builder()
            .user_agent(concat!("noetl-tools/", env!("CARGO_PKG_VERSION")))
            .build()
            .unwrap_or_else(|_| Client::new());
        Self {
            http_client,
            template_engine: TemplateEngine::new(),
        }
    }

    /// Run the config's command(s) and return the parsed rows + column names
    /// of the last statement that produced a result set.
    ///
    /// Used by the `transfer` tool to read a Snowflake source without going
    /// through the `statement_N`-keyed envelope of [`execute_commands`].  The
    /// rows are column-keyed objects (the same shape `execute_commands`
    /// exposes), so a downstream INSERT can index them by column name.
    pub async fn query_rows(
        &self,
        config: &SnowflakeConfig,
    ) -> Result<(Vec<serde_json::Value>, Vec<String>), ToolError> {
        let commands = self.get_commands(config)?;
        if commands.is_empty() {
            return Err(ToolError::Configuration(
                "No SQL command provided for Snowflake source".to_string(),
            ));
        }
        let token = self.authenticate(config).await?;
        let account_url = self.get_account_url(&config.account);

        let mut rows: Vec<serde_json::Value> = Vec::new();
        let mut columns: Vec<String> = Vec::new();
        for command in &commands {
            let response = self
                .execute_statement(&account_url, &token, command, config)
                .await?;
            let (r, c, _) = self.parse_response(&response);
            if let Some(c) = c {
                columns = c;
            }
            if let Some(r) = r {
                rows = r;
            }
        }
        Ok((rows, columns))
    }

    /// Execute SQL commands against Snowflake.
    pub async fn execute_commands(
        &self,
        config: &SnowflakeConfig,
    ) -> Result<ToolResult, ToolError> {
        let start = std::time::Instant::now();

        // Get SQL commands
        let commands = self.get_commands(config)?;

        if commands.is_empty() {
            return Err(ToolError::Configuration(
                "No SQL commands provided".to_string(),
            ));
        }

        // Get session token
        let token = self.authenticate(config).await?;

        let mut results: HashMap<String, StatementResult> = HashMap::new();
        let mut overall_success = true;

        // Build base URL
        let account_url = self.get_account_url(&config.account);

        // NOTE: the Snowflake SQL REST API does NOT support `USE` statements
        // (code 391911 "Command not supported by SQL API: USE").  Session
        // context (warehouse / database / schema / role) is set per-request in
        // the body instead — see `execute_statement`.  We therefore issue no
        // setup statements.

        // Execute user commands
        for (idx, command) in commands.iter().enumerate() {
            let key = format!("statement_{}", idx);

            match self
                .execute_statement(&account_url, &token, command, config)
                .await
            {
                Ok(response) => {
                    let (rows, columns, row_count) = self.parse_response(&response);

                    results.insert(
                        key,
                        StatementResult {
                            status: "success".to_string(),
                            row_count,
                            result: rows,
                            columns,
                            error: None,
                        },
                    );
                }
                Err(e) => {
                    overall_success = false;
                    results.insert(
                        key,
                        StatementResult {
                            status: "error".to_string(),
                            row_count: 0,
                            result: None,
                            columns: None,
                            error: Some(e.to_string()),
                        },
                    );
                }
            }
        }

        let duration_ms = start.elapsed().as_millis() as u64;

        if overall_success {
            Ok(ToolResult::success(serde_json::json!(results)).with_duration(duration_ms))
        } else {
            Ok(ToolResult::error("Some statements failed".to_string())
                .with_data(serde_json::json!(results))
                .with_duration(duration_ms))
        }
    }

    /// Authenticate with Snowflake and get a session token.
    async fn authenticate(&self, config: &SnowflakeConfig) -> Result<String, ToolError> {
        // Prefer key-pair (JWT) auth when a private key is present — it skips
        // the password login-request entirely, so MFA-enforced accounts work.
        // The JWT is used directly as a KEYPAIR_JWT bearer token by
        // `execute_statement`.
        if let Some(ref private_key) = config.private_key {
            return self.generate_keypair_jwt(config, private_key);
        }

        let password = config.password.clone().ok_or_else(|| {
            ToolError::Configuration(
                "Password is required for Snowflake authentication".to_string(),
            )
        })?;

        let account_url = self.get_account_url(&config.account);
        let login_url = format!("{}/session/v1/login-request", account_url);

        let login_body = serde_json::json!({
            "data": {
                "LOGIN_NAME": config.user,
                "PASSWORD": password,
                "ACCOUNT_NAME": config.account,
            }
        });

        let response = self
            .http_client
            .post(&login_url)
            .header("Content-Type", "application/json")
            .header("Accept", "application/json")
            .json(&login_body)
            .send()
            .await
            .map_err(|e| {
                ToolError::Http(format!(
                    "Snowflake login request failed: {}",
                    redact::reqwest_error(&e)
                ))
            })?;

        let login_response: LoginResponse = response.json().await.map_err(|e| {
            ToolError::Http(format!(
                "Failed to parse Snowflake login response: {}",
                redact::reqwest_error(&e)
            ))
        })?;

        if login_response.success != Some(true) {
            return Err(ToolError::Auth(
                login_response
                    .message
                    .unwrap_or_else(|| "Unknown authentication error".to_string()),
            ));
        }

        login_response
            .data
            .and_then(|d| d.token)
            .ok_or_else(|| ToolError::Auth("No token in login response".to_string()))
    }

    /// Build a Snowflake key-pair (JWT) auth token.
    ///
    /// Snowflake JWT auth: an RS256-signed JWT whose `iss` is
    /// `<ACCOUNT>.<USER>.SHA256:<public-key-fingerprint>` and whose `sub` is
    /// `<ACCOUNT>.<USER>` (both uppercase).  The fingerprint is
    /// `base64(SHA256(public-key DER))`.  This bypasses the password
    /// login-request, so it works on MFA-enforced accounts.
    fn generate_keypair_jwt(
        &self,
        config: &SnowflakeConfig,
        private_key_pem: &str,
    ) -> Result<String, ToolError> {
        use jsonwebtoken::{encode, Algorithm, EncodingKey, Header};
        use sha2::{Digest, Sha256};
        use std::time::{SystemTime, UNIX_EPOCH};

        // Account identifier: uppercase, drop any region segment (after a dot).
        let account = config
            .account
            .split('.')
            .next()
            .unwrap_or(&config.account)
            .to_uppercase();
        let user = config.user.to_uppercase();
        let qualified = format!("{}.{}", account, user);

        // Public-key fingerprint from the provided public_key PEM.
        let public_pem = config.public_key.as_ref().ok_or_else(|| {
            ToolError::Configuration(
                "key-pair auth requires the public_key (PEM) to build the JWT fingerprint"
                    .to_string(),
            )
        })?;
        let der = pem::parse(public_pem.as_bytes())
            .map_err(|e| ToolError::Configuration(format!("invalid public_key PEM: {e}")))?;
        let fingerprint =
            base64::engine::general_purpose::STANDARD.encode(Sha256::digest(der.contents()));
        let iss = format!("{}.SHA256:{}", qualified, fingerprint);

        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| ToolError::Configuration(format!("system clock error: {e}")))?
            .as_secs();
        let claims = serde_json::json!({
            "iss": iss,
            "sub": qualified,
            "iat": now,
            "exp": now + 3600,
        });

        let key = EncodingKey::from_rsa_pem(private_key_pem.as_bytes()).map_err(|e| {
            ToolError::Auth(format!(
                "invalid Snowflake private key (PKCS8 PEM expected): {e}"
            ))
        })?;
        encode(&Header::new(Algorithm::RS256), &claims, &key)
            .map_err(|e| ToolError::Auth(format!("Snowflake JWT signing failed: {e}")))
    }

    /// Execute a single SQL statement.
    async fn execute_statement(
        &self,
        account_url: &str,
        token: &str,
        statement: &str,
        config: &SnowflakeConfig,
    ) -> Result<SnowflakeResponse, ToolError> {
        let sql_url = format!("{}/api/v2/statements", account_url);

        let mut body = serde_json::json!({
            "statement": statement,
            "timeout": 60,
            "resultSetMetaData": {
                "format": "jsonv2"
            }
        });

        // Set session context in the request body (the SQL API rejects `USE`).
        // `warehouse` + `role` are always safe.  `database` / `schema` are
        // skipped for `CREATE DATABASE` / `DROP DATABASE`, where pinning a
        // (possibly absent) database in the body fails with "Object does not
        // exist" — those statements operate at the account level.
        let obj = body.as_object_mut().expect("body is an object");
        obj.insert("warehouse".into(), config.warehouse.clone().into());
        if let Some(ref role) = config.role {
            obj.insert("role".into(), role.clone().into());
        }
        let upper = statement.trim_start().to_uppercase();
        let is_database_ddl =
            upper.starts_with("CREATE DATABASE") || upper.starts_with("DROP DATABASE");
        if !is_database_ddl {
            if let Some(ref db) = config.database {
                obj.insert("database".into(), db.clone().into());
            }
            obj.insert("schema".into(), config.schema.clone().into());
        }

        let response = self
            .http_client
            .post(&sql_url)
            .header("Content-Type", "application/json")
            .header("Accept", "application/json")
            .header("Authorization", format!("Bearer {}", token))
            .header("X-Snowflake-Authorization-Token-Type", "KEYPAIR_JWT")
            .json(&body)
            .send()
            .await
            .map_err(|e| {
                ToolError::Http(format!(
                    "Snowflake statement failed: {}",
                    redact::reqwest_error(&e)
                ))
            })?;

        let status = response.status();
        if !status.is_success() {
            let error_text = response.text().await.unwrap_or_default();
            return Err(ToolError::Database(format!(
                "Snowflake query failed with status {}: {}",
                status, error_text
            )));
        }

        response.json().await.map_err(|e| {
            ToolError::Http(format!(
                "Failed to parse Snowflake response: {}",
                redact::reqwest_error(&e)
            ))
        })
    }

    /// Parse Snowflake response into rows and columns.
    fn parse_response(
        &self,
        response: &SnowflakeResponse,
    ) -> (Option<Vec<serde_json::Value>>, Option<Vec<String>>, usize) {
        let columns: Vec<String> = response
            .result_set_meta_data
            .as_ref()
            .and_then(|m| m.row_type.as_ref())
            .map(|rt| rt.iter().map(|r| r.name.clone()).collect())
            .unwrap_or_default();

        if response.data.is_empty() {
            return (
                None,
                if columns.is_empty() {
                    None
                } else {
                    Some(columns)
                },
                0,
            );
        }

        let rows: Vec<serde_json::Value> = response
            .data
            .iter()
            .map(|row| {
                let mut obj = serde_json::Map::new();
                for (i, col_name) in columns.iter().enumerate() {
                    let value = row.get(i).cloned().unwrap_or(serde_json::Value::Null);
                    obj.insert(col_name.clone(), value);
                }
                serde_json::Value::Object(obj)
            })
            .collect();

        let row_count = rows.len();
        (Some(rows), Some(columns), row_count)
    }

    /// Get the Snowflake account URL.
    fn get_account_url(&self, account: &str) -> String {
        // Handle both formats: "account" and "account.region"
        format!("https://{}.snowflakecomputing.com", account)
    }

    /// Get SQL commands from configuration.
    fn get_commands(&self, config: &SnowflakeConfig) -> Result<Vec<String>, ToolError> {
        // Check for base64-encoded commands first
        if let Some(ref b64) = config.command_b64 {
            let decoded = base64::engine::general_purpose::STANDARD
                .decode(b64)
                .map_err(|e| ToolError::Configuration(format!("Invalid base64: {}", e)))?;
            let sql = String::from_utf8(decoded)
                .map_err(|e| ToolError::Configuration(format!("Invalid UTF-8: {}", e)))?;
            // Split by semicolon for multiple statements
            return Ok(split_sql_statements(&sql));
        }

        // Check for plain command.  Split on `;` into individual statements
        // (same as the command_b64 path) — the Snowflake SQL REST API runs
        // one statement per request by default (MULTI_STATEMENT_COUNT=1), so a
        // multi-statement `command:` block must be split or it fails with
        // code 000008 "Actual statement count N did not match the desired
        // statement count 1".  Comment-only lines (`-- ...`) are dropped so a
        // trailing comment doesn't become an empty statement.
        if let Some(ref cmd) = config.command {
            return Ok(split_sql_statements(cmd));
        }

        // Check for multiple commands
        if let Some(ref cmds) = config.commands {
            return Ok(cmds.clone());
        }

        Err(ToolError::Configuration(
            "No SQL command provided (use command, command_b64, or commands)".to_string(),
        ))
    }

    /// Parse Snowflake config from tool config.
    fn parse_config(
        &self,
        config: &ToolConfig,
        ctx: &ExecutionContext,
    ) -> Result<SnowflakeConfig, ToolError> {
        let template_ctx = ctx.to_template_context();
        let rendered_config = self
            .template_engine
            .render_value(&config.config, &template_ctx)?;

        serde_json::from_value(rendered_config)
            .map_err(|e| ToolError::Configuration(format!("Invalid snowflake config: {}", e)))
    }
}

impl Default for SnowflakeTool {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Tool for SnowflakeTool {
    fn name(&self) -> &'static str {
        "snowflake"
    }

    async fn execute(
        &self,
        config: &ToolConfig,
        ctx: &ExecutionContext,
    ) -> Result<ToolResult, ToolError> {
        let snowflake_config = self.parse_config(config, ctx)?;

        tracing::debug!(
            account = %snowflake_config.account,
            user = %snowflake_config.user,
            warehouse = %snowflake_config.warehouse,
            "Executing Snowflake query"
        );

        self.execute_commands(&snowflake_config).await
    }
}

#[cfg(test)]
mod tests {

    #[test]
    fn split_sql_handles_multi_statement_and_comments() {
        // The create_sf_database shape: 3 statements, trailing newline.
        let ddl = "CREATE DATABASE IF NOT EXISTS TEST_DB;\nUSE DATABASE TEST_DB;\nUSE SCHEMA PUBLIC;\n";
        let stmts = split_sql_statements(ddl);
        assert_eq!(stmts.len(), 3, "{stmts:?}");
        assert!(stmts[0].starts_with("CREATE DATABASE"));
        assert_eq!(stmts[2], "USE SCHEMA PUBLIC");

        // A statement preceded by a line comment is kept (one real statement).
        let with_comment = "-- Insert test data\nINSERT INTO t SELECT 1;";
        let s = split_sql_statements(with_comment);
        assert_eq!(s.len(), 1, "{s:?}");
        assert!(s[0].contains("INSERT INTO t"));

        // A trailing comment-only chunk + stray semicolons produce no empties.
        let trailing = "SELECT 1;\n-- done\n;";
        let t = split_sql_statements(trailing);
        assert_eq!(t, vec!["SELECT 1".to_string()]);

        // Single statement, no semicolon.
        assert_eq!(split_sql_statements("SELECT 1"), vec!["SELECT 1".to_string()]);
    }

    #[test]
    fn keypair_jwt_has_snowflake_claims() {
        use base64::Engine;
        // Throwaway 2048-bit test keypair.
        let priv_pem = "-----BEGIN PRIVATE KEY-----\nMIIEuwIBADANBgkqhkiG9w0BAQEFAASCBKUwggShAgEAAoIBAQCYjTcmUPS5BPb6\nAU/Vx99Yv3HQXGARXlaZxMVIUC7HhRVMJicCZtnpeWGu88FMN+sPnLFAtu+M1duc\noGdx3S+EjB9CbZcFcoPGgIEA28CKtc73pQ2nTrXEIuGiEEyOGyHEj+1aGVtdfm0D\n8MjvEqS62YlEgXokRbGCt9A31CjLobeBBwhoghvHwJav+dzN0O2Fao4EVEZxTsDj\nN2q1qnbVCNStOti5OGlbjZf5DT89ia/V8nQwCyXiGB8jqSZ7pan/+5aRihZzniu7\nGHjNvWD62X9IzJy4gNRrxxGDnTXSvcX9geW/rWhHY0VDjKm98/2o1jXp9o/CJo4G\nDsS/xuuxAgMBAAECgf93YP9o4QuhiehZSwezHNfVi3uMub1LTpf5emQQ9y511GU9\nghfwfwlRJIGuYCDlq5y3YjS2rnHKy8TUlEN2pJla4gDgAkiIPDaOrXh0/bGlCXAm\nJIsgj4q9Kv1Ytyt3VQE8PjESrJPALxajcbRvVqM+Mm9sAoPolfi67lShoabQ7MLp\nz9hnm6VuCf9Mbv7tw/LYcrsf8S8PEEHb8prmFjRiAwdyxyR2QnkLQJ0LOfbCC2T7\n/nPoYpgiNUg2sbYfjPRtBtaTjGYNeJ8siQcQgEhtQZGuFFtescC9Z5KsAiMMHCQk\nh32VYboZ5kYBWrfHB45ey+9im96efHx9Uf5g3mECgYEAygkNGgCMLeq00KBgzc/X\nWJ4zkEJ+PGhbTIdiK4JH3+rKtm2kdylL07RF94FhzbLY2WZA5t4lb8pKlkNjPu1r\nkkcA8HhjOTzFcdcltX622tEvhVlhZuBDaBJbV2eeStRxtZiT21RBSmElv9nLrFQn\nWQNnNj2X16KngBf3+Hp06dECgYEAwUyFyZ+KssAfbxzZgwvmnTDhsrpNtJdryy15\nTSJH7z/fevr0AZN57A0IKD0mo1Uy4fkGPVqzcaGIte0W18s6sn1XvX99Me6WwG2g\nJ/cOYuGnmaPktHQd3yZyTf8Nj1hGJTqMy/j/17nkFgjMzt1IKW6Qn8pX7oaIlWRi\nuKVOe+ECgYEAma0M1Cx6dCrFYrO7LpHbocKkQiTx1I0kdS+9ko7EkSQNEXqQ0TsO\nPHgxiDRX6pkRrTvEPlfXbhMXbPjRMvpxCpELu942y0DYhuE6A7Xg7MyVMv9rwU7w\ntubPp8pfc1fpLlJilUCfcS44Apht/iT80Q5voah0KUfF1P9mVREAgSECgYB+xhdA\novguP77d+sfVIKsBERwVQgbQmDbELHDP29nd2cBSQeBiYDyoSeu9qE189dXHSrGC\n78eckNq+pl5C7TDz+yzeRYzwgJAyaDOPwoKW63QmWc0XZMhqoCZ7bPmRt81ZgUry\nQ75X17z1jpP0YECBm9gSVHzTHTza7dmpTBFrQQKBgHgHMBA2qpzdmrf/c1W4l+7T\nWGIXCqqH06sCXYiPmeZrp+1OwvaEK5Ap/EV7xwKCoZlIBrzlBYFs4CGLgkAmuvgD\nA9yfszT3CkV31mnkQmY2s0qcsUnlgjIH5RE+WBKG3JNZVAKOalCQOL+GrbPLSBpq\nIW6J9J2iOLEoNfzuWA4v\n-----END PRIVATE KEY-----";
        let pub_pem = "-----BEGIN PUBLIC KEY-----\nMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAmI03JlD0uQT2+gFP1cff\nWL9x0FxgEV5WmcTFSFAux4UVTCYnAmbZ6XlhrvPBTDfrD5yxQLbvjNXbnKBncd0v\nhIwfQm2XBXKDxoCBANvAirXO96UNp061xCLhohBMjhshxI/tWhlbXX5tA/DI7xKk\nutmJRIF6JEWxgrfQN9Qoy6G3gQcIaIIbx8CWr/nczdDthWqOBFRGcU7A4zdqtap2\n1QjUrTrYuThpW42X+Q0/PYmv1fJ0MAsl4hgfI6kme6Wp//uWkYoWc54ruxh4zb1g\n+tl/SMycuIDUa8cRg5010r3F/YHlv61oR2NFQ4ypvfP9qNY16faPwiaOBg7Ev8br\nsQIDAQAB\n-----END PUBLIC KEY-----";
        let tool = SnowflakeTool::new();
        let cfg: SnowflakeConfig = serde_json::from_value(serde_json::json!({
            "account": "MYACCT.us-east-1", "user": "noetl",
            "private_key": priv_pem, "public_key": pub_pem,
            "command": "SELECT 1",
        })).unwrap();
        let jwt = tool.generate_keypair_jwt(&cfg, priv_pem).expect("jwt");
        // Three base64url segments.
        assert_eq!(jwt.split('.').count(), 3, "jwt shape");
        // Decode the claims and check the Snowflake-specific iss/sub.
        let claims_b64 = jwt.split('.').nth(1).unwrap();
        let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(claims_b64)
            .unwrap();
        let claims: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        // account region segment dropped, uppercased.
        assert_eq!(claims["sub"], "MYACCT.NOETL");
        let iss = claims["iss"].as_str().unwrap();
        assert!(iss.starts_with("MYACCT.NOETL.SHA256:"), "iss = {iss}");
        assert!(claims["iat"].is_number() && claims["exp"].is_number());
    }
    use super::*;

    #[test]
    fn test_snowflake_config_deserialization() {
        let json = serde_json::json!({
            "command": "SELECT 1",
            "account": "myaccount",
            "user": "myuser",
            "password": "mypassword",
            "warehouse": "MY_WH",
            "database": "MY_DB",
            "schema": "MY_SCHEMA"
        });

        let config: SnowflakeConfig = serde_json::from_value(json).unwrap();
        assert_eq!(config.account, "myaccount");
        assert_eq!(config.user, "myuser");
        assert_eq!(config.warehouse, "MY_WH");
        assert_eq!(config.database, Some("MY_DB".to_string()));
    }

    #[test]
    fn test_snowflake_config_defaults() {
        let json = serde_json::json!({
            "command": "SELECT 1",
            "account": "myaccount",
            "user": "myuser",
            "password": "mypassword"
        });

        let config: SnowflakeConfig = serde_json::from_value(json).unwrap();
        assert_eq!(config.warehouse, "COMPUTE_WH");
        assert_eq!(config.schema, "PUBLIC");
        assert!(config.database.is_none());
    }

    #[test]
    fn test_get_commands_base64() {
        let tool = SnowflakeTool::new();
        let b64_cmd = base64::engine::general_purpose::STANDARD.encode("SELECT 1; SELECT 2");

        let config = SnowflakeConfig {
            command_b64: Some(b64_cmd),
            command: None,
            commands: None,
            account: "test".to_string(),
            user: "test".to_string(),
            password: Some("test".to_string()),
            private_key: None,
            private_key_passphrase: None,
            public_key: None,
            warehouse: "COMPUTE_WH".to_string(),
            database: None,
            schema: "PUBLIC".to_string(),
            role: None,
        };

        let commands = tool.get_commands(&config).unwrap();
        assert_eq!(commands.len(), 2);
        assert_eq!(commands[0], "SELECT 1");
        assert_eq!(commands[1], "SELECT 2");
    }

    #[test]
    fn test_statement_result_serialization() {
        let result = StatementResult {
            status: "success".to_string(),
            row_count: 5,
            result: Some(vec![serde_json::json!({"id": 1, "name": "test"})]),
            columns: Some(vec!["id".to_string(), "name".to_string()]),
            error: None,
        };

        let json = serde_json::to_string(&result).unwrap();
        assert!(json.contains("success"));
        assert!(json.contains("5"));
    }

    #[test]
    fn test_get_account_url() {
        let tool = SnowflakeTool::new();
        assert_eq!(
            tool.get_account_url("myaccount"),
            "https://myaccount.snowflakecomputing.com"
        );
        assert_eq!(
            tool.get_account_url("myaccount.us-east-1"),
            "https://myaccount.us-east-1.snowflakecomputing.com"
        );
    }

    #[tokio::test]
    async fn test_snowflake_tool_interface() {
        let tool = SnowflakeTool::new();
        assert_eq!(tool.name(), "snowflake");
    }
}
