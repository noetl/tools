//! HTTP request tool.

use async_trait::async_trait;
use reqwest::Method;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::OnceLock;
use std::time::Duration;

use crate::auth::{AuthCredentials, AuthResolver};
use crate::context::ExecutionContext;
use crate::error::ToolError;
use crate::registry::{Tool, ToolConfig};
use crate::result::ToolResult;
use crate::template::TemplateEngine;

/// HTTP method.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "UPPERCASE")]
#[allow(clippy::upper_case_acronyms)] // HTTP methods are conventionally uppercase
pub enum HttpMethod {
    #[default]
    GET,
    POST,
    PUT,
    PATCH,
    DELETE,
    HEAD,
    OPTIONS,
}

impl From<HttpMethod> for Method {
    fn from(method: HttpMethod) -> Self {
        match method {
            HttpMethod::GET => Method::GET,
            HttpMethod::POST => Method::POST,
            HttpMethod::PUT => Method::PUT,
            HttpMethod::PATCH => Method::PATCH,
            HttpMethod::DELETE => Method::DELETE,
            HttpMethod::HEAD => Method::HEAD,
            HttpMethod::OPTIONS => Method::OPTIONS,
        }
    }
}

/// HTTP tool configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HttpConfig {
    /// URL to request.
    pub url: String,

    /// HTTP method (default: GET).
    #[serde(default)]
    pub method: HttpMethod,

    /// Request headers.
    #[serde(default, deserialize_with = "deserialize_string_map")]
    pub headers: HashMap<String, String>,

    /// Request body (for POST/PUT/PATCH).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub body: Option<serde_json::Value>,

    /// JSON body (alternative to body, sets Content-Type).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub json: Option<serde_json::Value>,

    /// Form data (sets Content-Type to application/x-www-form-urlencoded).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_opt_string_map"
    )]
    pub form: Option<HashMap<String, String>>,

    /// Query parameters.
    #[serde(default, deserialize_with = "deserialize_string_map")]
    pub params: HashMap<String, String>,

    /// Request timeout in seconds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout_seconds: Option<u64>,

    /// Whether to follow 3xx redirects (default: `true`).
    ///
    /// * unset or `true`: on a tool built with [`HttpTool::new`], redirects
    ///   are followed, up to reqwest's default limit of 10 hops, and the
    ///   result is the final response.  On a tool built with
    ///   [`HttpTool::with_client`], the injected client's own redirect
    ///   policy applies as-is (a `Policy::none()` client returns the 3xx).
    /// * `false`: the 3xx response itself is returned unfollowed, with its
    ///   status code and (redacted) headers, `Location` included.  As with
    ///   any non-2xx response the result status is an error
    ///   (`"HTTP 302 response"`).
    ///
    /// `false` cannot be honoured by a tool built with
    /// [`HttpTool::with_client`] (the injected client's redirect policy is
    /// unknown); such a step fails with [`ToolError::Configuration`].
    ///
    /// On followed redirects to another host or port, reqwest strips
    /// `Authorization`, `Cookie`, `Cookie2`, `Proxy-Authorization` and
    /// `WWW-Authenticate` from the next request, but **not** custom
    /// credential headers such as `X-Api-Key`, which are forwarded to the
    /// redirect target.  Use `false` when that matters.
    /// See "Redirects" on [`HttpTool`].
    #[serde(default = "default_follow_redirects")]
    pub follow_redirects: bool,

    /// Expected response type.
    #[serde(default)]
    pub response_type: ResponseType,

    /// Response header names (case-insensitive, `_` treated as `-`) whose
    /// raw value is kept in step data even though it would otherwise be
    /// redacted (default: none).
    /// See "Response headers" on [`HttpTool`]; exposed values are persisted
    /// into the event store.  Accepts a list or a single comma-separated
    /// string; names are trimmed, empty names and nulls dropped, and
    /// non-string scalars stringified.  A repeated exposed header keeps all
    /// its values, joined with `"\n"`.
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "deserialize_name_list"
    )]
    pub expose_response_headers: Vec<String>,
}

fn default_follow_redirects() -> bool {
    true
}

/// Coerce a JSON-valued map into a string-valued map. Template rendering
/// commonly produces non-string scalars for header / query-param values —
/// e.g. `offset: "{{ ctx.offset }}"` rendering to an integer. Without
/// coercion these fail deserialization with `invalid type: integer,
/// expected a string`, which blocks the bulk of the pagination / http
/// fixtures. Numbers and bools are stringified; JSON null is dropped (an
/// explicit null param/header is omitted rather than sent as "null").
/// A missing field renders as "" and is sent as an empty value
/// (noetl/tools#130).
fn coerce_string_map(raw: HashMap<String, serde_json::Value>) -> HashMap<String, String> {
    let mut out = HashMap::with_capacity(raw.len());
    for (k, v) in raw {
        match v {
            serde_json::Value::Null => {}
            serde_json::Value::String(s) => {
                out.insert(k, s);
            }
            serde_json::Value::Bool(b) => {
                out.insert(k, b.to_string());
            }
            serde_json::Value::Number(n) => {
                out.insert(k, n.to_string());
            }
            other => {
                out.insert(k, other.to_string());
            }
        }
    }
    out
}

fn deserialize_string_map<'de, D>(deserializer: D) -> Result<HashMap<String, String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let raw = HashMap::<String, serde_json::Value>::deserialize(deserializer)?;
    Ok(coerce_string_map(raw))
}

fn deserialize_opt_string_map<'de, D>(
    deserializer: D,
) -> Result<Option<HashMap<String, String>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let raw = Option::<HashMap<String, serde_json::Value>>::deserialize(deserializer)?;
    Ok(raw.map(coerce_string_map))
}

/// Lenient list of names: `null` -> empty; a single string -> split on
/// commas; a list -> its entries (non-string scalars stringified, nulls
/// dropped).  Every name is trimmed and empty names are dropped.
fn deserialize_name_list<'de, D>(deserializer: D) -> Result<Vec<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let raw = Option::<serde_json::Value>::deserialize(deserializer)?;
    let scalar = |v: serde_json::Value| match v {
        serde_json::Value::Null => None,
        serde_json::Value::String(s) => Some(s),
        other => Some(other.to_string()),
    };
    let names: Vec<String> = match raw {
        None => Vec::new(),
        Some(serde_json::Value::Array(items)) => items.into_iter().filter_map(scalar).collect(),
        Some(serde_json::Value::String(s)) => s.split(',').map(str::to_string).collect(),
        Some(other) => scalar(other).into_iter().collect(),
    };
    Ok(names
        .into_iter()
        .map(|n| n.trim().to_string())
        .filter(|n| !n.is_empty())
        .collect())
}

/// Expected response type.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum ResponseType {
    /// Parse response as JSON.
    #[default]
    Json,
    /// Return response as text.
    Text,
    /// Return response as base64-encoded binary.
    Binary,
}

/// HTTP request tool.
///
/// # Response headers
///
/// The response headers placed in `ToolResult.data.headers` are keyed by
/// lower-case header name.  By default (see
/// [`crate::redact::redact_response_headers`]):
///
/// * values of credential-bearing headers are replaced with
///   [`crate::redact::REDACTED`]: the names in
///   [`crate::redact::SENSITIVE_RESPONSE_HEADERS`] (`set-cookie`, `cookie`,
///   `authorization`, `www-authenticate`, `x-csrf-token`, `x-api-key`,
///   `apikey`, `x-amz-security-token`, `x-goog-upload-url`,
///   `mcp-session-id`, `session-id`, `x-sessionid`, ...) and any name
///   ending in `-token`, `-secret`, `-password`, `-api-key`, `-session-id`
///   or `-authorization`.  Names are
///   compared case-insensitively with `_` treated as `-` (`x_auth_token` is
///   `x-auth-token`).  The key stays, so a playbook can still tell that the
///   header was sent;
/// * every other header keeps its value; a header sent several times is
///   one entry holding its last value (a sensitive one is just the
///   redaction marker).
///
/// When redirects are followed, these are the headers of the final
/// response; with `follow_redirects: false` they are the headers of the
/// 3xx response itself, redacted the same way.
///
/// ## Behaviour change
///
/// Before F17 every response header value was stored verbatim.  These now
/// show `"REDACTED"` by default (names compared case-insensitively, `_`
/// treated as `-`):
///
/// * the exact names `set-cookie`, `set-cookie2`, `cookie`,
///   `authorization`, `proxy-authorization`, `www-authenticate`,
///   `proxy-authenticate`, `authentication-info`,
///   `proxy-authentication-info`, `x-auth-token`, `x-access-token`,
///   `x-refresh-token`, `x-session-token`, `x-csrf-token`, `x-xsrf-token`,
///   `x-api-key`, `apikey`, `x-apikey`, `x-amz-security-token`,
///   `x-goog-upload-url`, `mcp-session-id`, `session-id`, `sessionid`,
///   `x-session-id` and `x-sessionid`;
/// * any name, with a non-empty prefix, ending in `-token`, `-secret`,
///   `-password`, `-api-key`, `-session-id` or `-authorization` (for
///   example a pagination header such as `x-next-page-token`, or
///   `x-amzn-remapped-authorization`).
///
/// A step that needs such a value must list the header in
/// `expose_response_headers`.
///
/// ## Opting in: `expose_response_headers`
///
/// A flow that needs one of these values in a later step (a cookie session,
/// the SAP OData `X-CSRF-Token: Fetch` round trip) can opt in per step with
/// `expose_response_headers`, a list of header names (case-insensitive,
/// `_` treated as `-`) whose raw value is kept.  A single comma-separated string is accepted
/// too (`"x-csrf-token, set-cookie"`).  SAP accepts the CSRF token only
/// together with its session cookies, so expose both:
///
/// ```yaml
/// # http tool config
/// url: https://sap.example.com/odata/Orders
/// headers:
///   X-CSRF-Token: Fetch
/// expose_response_headers: [x-csrf-token, set-cookie]
/// ```
///
/// If an exposed header is sent several times (SAP typically sends several
/// `Set-Cookie` headers), every value is kept, in order, joined with a
/// newline (`"\n"`), not a comma, because a `Set-Cookie` value can itself
/// contain commas (`Expires=Wed, 21 Oct ...`).  Each line is a full
/// `Set-Cookie` value, attributes included.
///
/// **Warning:** exposed values are stored unredacted in step data and are
/// persisted into the event store, where anyone who can read the execution
/// can read them.  Expose only what the next step needs, and prefer
/// short-lived tokens.
///
/// ## Known boundary
///
/// URL-bearing response headers (`Location`, `Content-Location`, `Link`,
/// `Refresh`, `Operation-Location`, `Azure-AsyncOperation`) are passed
/// through unmodified: they are functional data for redirects, pagination
/// and long-running-operation polling.  They may contain signed or
/// tokenised URLs (OAuth `code`, pre-signed query strings, page tokens),
/// which are then persisted as-is.  Redacting them is out of scope for F17.
///
/// # Redirects
///
/// On a tool built with [`HttpTool::new`], by default (`follow_redirects`
/// unset or `true`) redirects are followed, up to 10 hops (reqwest's
/// default policy), and the final response is returned.  On a tool built
/// with [`HttpTool::with_client`], unset or `true` uses the injected
/// client's redirect policy as-is, so a client built with
/// `Policy::none()` still returns the 3xx response.  With `follow_redirects: false` the 3xx response is returned
/// unfollowed: `status_code` is the 3xx code, `Location` is passed through
/// unmodified (see "Known boundary") and the result status is an error
/// (`"HTTP 302 response"`), like any other non-2xx response.
///
/// reqwest's redirect policy is per client, so [`HttpTool::new`] lazily
/// builds a second, non-following client the first time a step asks for
/// `follow_redirects: false`, and reuses it afterwards.  A tool built with
/// [`HttpTool::with_client`] cannot know the injected client's policy, so a
/// `follow_redirects: false` step on it fails with
/// [`ToolError::Configuration`] rather than risk silently following.
///
/// On followed cross-host or cross-port redirects reqwest strips
/// `Authorization`, `Cookie`, `Cookie2`, `Proxy-Authorization` and
/// `WWW-Authenticate`, but custom credential headers such as `X-Api-Key` are sent on to the
/// redirect target.  Set `follow_redirects: false` when that matters.
pub struct HttpTool {
    /// Client for followed requests (`follow_redirects` unset or `true`).
    client: reqwest::Client,
    /// Non-following client for `follow_redirects: false`, built on first
    /// use.  `None` for an injected client ([`HttpTool::with_client`]),
    /// whose policy is unknown: such steps fail closed.
    no_redirect_client: Option<OnceLock<reqwest::Client>>,
    auth_resolver: AuthResolver,
    template_engine: TemplateEngine,
}

impl HttpTool {
    /// Builder shared by the following and the non-following clients, so
    /// both get the same settings.
    fn base_builder() -> reqwest::ClientBuilder {
        reqwest::Client::builder().timeout(Duration::from_secs(30))
    }

    /// Create a new HTTP tool.
    pub fn new() -> Self {
        let client = Self::base_builder().build().unwrap_or_default();

        Self {
            client,
            no_redirect_client: Some(OnceLock::new()),
            auth_resolver: AuthResolver::new(),
            template_engine: TemplateEngine::new(),
        }
    }

    /// Create an HTTP tool with a custom client.
    ///
    /// The client is used as-is for every request.  Its redirect policy
    /// cannot be inspected, so a step with `follow_redirects: false` fails
    /// with [`ToolError::Configuration`] on a tool built this way.
    pub fn with_client(client: reqwest::Client) -> Self {
        Self {
            client,
            no_redirect_client: None,
            auth_resolver: AuthResolver::new(),
            template_engine: TemplateEngine::new(),
        }
    }

    /// Pick the client that honours `config.follow_redirects`.
    fn client_for(&self, config: &HttpConfig) -> Result<&reqwest::Client, ToolError> {
        if config.follow_redirects {
            return Ok(&self.client);
        }
        let Some(cell) = &self.no_redirect_client else {
            return Err(ToolError::Configuration(
                "follow_redirects: false cannot be honoured: this http tool uses an injected \
                 client (HttpTool::with_client) whose redirect policy is unknown"
                    .to_string(),
            ));
        };
        if let Some(client) = cell.get() {
            return Ok(client);
        }
        // Never fall back to a default client here: it would follow.
        let client = Self::base_builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| {
                ToolError::Configuration(format!(
                    "failed to build non-redirecting http client for follow_redirects: false: {e}"
                ))
            })?;
        // A concurrent first use may have won the race; either client is
        // equivalent, keep the stored one.
        Ok(cell.get_or_init(|| client))
    }

    /// Execute an HTTP request.
    pub async fn request(
        &self,
        config: &HttpConfig,
        auth: Option<AuthCredentials>,
    ) -> Result<ToolResult, ToolError> {
        let start = std::time::Instant::now();

        // Build the request
        let method: Method = config.method.clone().into();
        let mut request = self.client_for(config)?.request(method, &config.url);

        // Set query parameters
        if !config.params.is_empty() {
            request = request.query(&config.params);
        }

        // Set headers
        for (key, value) in &config.headers {
            request = request.header(key.as_str(), value.as_str());
        }

        // Set body
        if let Some(ref json) = config.json {
            request = request.json(json);
        } else if let Some(ref form) = config.form {
            request = request.form(form);
        } else if let Some(ref body) = config.body {
            match body {
                serde_json::Value::String(s) => {
                    request = request.body(s.clone());
                }
                _ => {
                    request = request.json(body);
                }
            }
        }

        // Apply authentication
        if let Some(creds) = auth {
            request = creds.apply_to_request(request);
        }

        // Set timeout
        if let Some(timeout) = config.timeout_seconds {
            request = request.timeout(Duration::from_secs(timeout));
        }

        // Execute request
        let response = request.send().await?;

        let status_code = response.status().as_u16();
        // Credential-bearing headers (Set-Cookie, WWW-Authenticate, ...) are
        // redacted before they reach step data / the event store (F17),
        // except the ones this step explicitly exposes.
        let headers = crate::redact::redact_response_headers(
            response.headers(),
            &config.expose_response_headers,
        );

        // Parse response based on type
        let (data, text_body) = match config.response_type {
            ResponseType::Json => {
                let text = response.text().await.unwrap_or_default();
                let json: serde_json::Value =
                    serde_json::from_str(&text).unwrap_or(serde_json::json!(text));
                (json, Some(text))
            }
            ResponseType::Text => {
                let text = response.text().await.unwrap_or_default();
                (serde_json::json!(text), Some(text))
            }
            ResponseType::Binary => {
                let bytes = response.bytes().await.unwrap_or_default();
                let encoded =
                    base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &bytes);
                (
                    serde_json::json!({
                        "base64": encoded,
                        "size": bytes.len()
                    }),
                    None,
                )
            }
        };

        let duration_ms = start.elapsed().as_millis() as u64;

        // Determine success based on status code
        let is_success = (200..300).contains(&status_code);

        let result = ToolResult {
            status: if is_success {
                crate::result::ToolStatus::Success
            } else {
                crate::result::ToolStatus::Error
            },
            data: Some(Self::build_response_data(status_code, &headers, data)),
            error: if !is_success {
                Some(format!("HTTP {} response", status_code))
            } else {
                None
            },
            stdout: text_body,
            stderr: None,
            exit_code: Some(if is_success { 0 } else { 1 }),
            duration_ms: Some(duration_ms),
            pending_callback: None,
            child_execution_id: None,
        };

        Ok(result)
    }

    /// Build the `ToolResult.data` envelope for an HTTP response.
    ///
    /// The parsed response payload is exposed under **`data`** — the
    /// field name NoETL playbooks consume as `output.data.data.*`
    /// (the Python http tool nested the body under `data`, and every
    /// in-repo fixture reads it that way: `pft_flow_test/*`,
    /// `patient_batch_parallel_queue`, `data_transfer/...`).
    ///
    /// `body` is kept as a sibling alias of `data` for backward
    /// compatibility with consumers that read `output.data.body`
    /// (e.g. the `amadeus_ai_api` error-path fixture), alongside
    /// `status_code` and `headers`.  Restores noetl/ai-meta#126: the
    /// Rust port previously exposed the payload only under `body`, so
    /// `output.data.data` resolved to undefined and
    /// `save_batch`'s `jsonb_to_recordset` received a non-array.
    ///
    /// `headers` must already be redacted
    /// ([`crate::redact::redact_response_headers`]); see [`HttpTool`].
    fn build_response_data(
        status_code: u16,
        headers: &HashMap<String, String>,
        body: serde_json::Value,
    ) -> serde_json::Value {
        serde_json::json!({
            "status_code": status_code,
            "headers": headers,
            "data": body,
            "body": body,
        })
    }

    /// Parse HTTP config from tool config.
    fn parse_config(
        &self,
        config: &ToolConfig,
        ctx: &ExecutionContext,
    ) -> Result<HttpConfig, ToolError> {
        let template_ctx = ctx.to_template_context();
        let rendered_config = self
            .template_engine
            .render_value(&config.config, &template_ctx)?;

        serde_json::from_value(rendered_config)
            .map_err(|e| ToolError::Configuration(format!("Invalid http config: {}", e)))
    }
}

impl Default for HttpTool {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Tool for HttpTool {
    fn name(&self) -> &'static str {
        "http"
    }

    async fn execute(
        &self,
        config: &ToolConfig,
        ctx: &ExecutionContext,
    ) -> Result<ToolResult, ToolError> {
        let http_config = self.parse_config(config, ctx)?;

        // Fail an unhonourable `follow_redirects: false` before doing any
        // credential work; `request` selects the client again (cheap, the
        // lazy client is cached).
        self.client_for(&http_config)?;

        // Resolve authentication if configured
        let auth = if let Some(ref auth_config) = config.auth {
            Some(self.auth_resolver.resolve(auth_config, ctx).await?)
        } else {
            None
        };

        tracing::debug!(
            url = %crate::redact::redact_url(&http_config.url),
            method = ?http_config.method,
            has_auth = auth.is_some(),
            "Executing HTTP request"
        );

        self.request(&http_config, auth).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_http_method_conversion() {
        assert_eq!(Method::from(HttpMethod::GET), Method::GET);
        assert_eq!(Method::from(HttpMethod::POST), Method::POST);
        assert_eq!(Method::from(HttpMethod::PUT), Method::PUT);
        assert_eq!(Method::from(HttpMethod::DELETE), Method::DELETE);
    }

    #[test]
    fn test_http_config_deserialization() {
        let json = serde_json::json!({
            "url": "https://api.example.com/data",
            "method": "POST",
            "headers": {"Content-Type": "application/json"},
            "json": {"key": "value"}
        });

        let config: HttpConfig = serde_json::from_value(json).unwrap();
        assert_eq!(config.url, "https://api.example.com/data");
        assert!(matches!(config.method, HttpMethod::POST));
        assert!(config.json.is_some());
    }

    #[test]
    fn test_http_config_lenient_params_headers() {
        // Template rendering produces non-string scalars for params /
        // headers (e.g. `offset: "{{ ctx.offset }}"` -> integer, an
        // undefined ref -> null). Coerce numbers/bools to strings and
        // drop null entries instead of failing deserialization.
        // Surfaced by pagination/offset, /cursor, /max_iterations,
        // /pipeline (noetl/ai-meta#54).
        let json = serde_json::json!({
            "url": "http://test-server/api/v1/users",
            "params": {"offset": 10, "limit": 25, "cursor": null, "active": true},
            "headers": {"X-Page": 1, "X-Trace": "abc"}
        });
        let config: HttpConfig = serde_json::from_value(json).unwrap();
        assert_eq!(config.params.get("offset"), Some(&"10".to_string()));
        assert_eq!(config.params.get("limit"), Some(&"25".to_string()));
        assert_eq!(config.params.get("active"), Some(&"true".to_string()));
        assert!(!config.params.contains_key("cursor")); // null dropped
        assert_eq!(config.headers.get("X-Page"), Some(&"1".to_string()));
        assert_eq!(config.headers.get("X-Trace"), Some(&"abc".to_string()));
    }

    #[test]
    fn test_http_config_defaults() {
        let json = serde_json::json!({
            "url": "https://example.com"
        });

        let config: HttpConfig = serde_json::from_value(json).unwrap();
        assert!(matches!(config.method, HttpMethod::GET));
        assert!(config.follow_redirects);
        assert!(matches!(config.response_type, ResponseType::Json));
    }

    #[tokio::test]
    async fn test_http_tool_interface() {
        let tool = HttpTool::new();
        assert_eq!(tool.name(), "http");
    }

    #[test]
    fn test_build_response_data_exposes_body_under_data() {
        // noetl/ai-meta#126: playbooks read the parsed response as
        // `output.data.data.*` (Python-era contract).  The envelope
        // must expose the body under `data` (primary) and keep `body`
        // as a backward-compat sibling, with status_code + headers.
        let mut headers = HashMap::new();
        headers.insert("content-type".to_string(), "application/json".to_string());
        let body = serde_json::json!({
            "rows": [{"patient_id": 1}, {"patient_id": 2}],
            "rowCount": 2
        });

        let envelope = HttpTool::build_response_data(200, &headers, body.clone());

        // Primary contract: output.data.data == parsed body.
        assert_eq!(
            envelope.get("data"),
            Some(&body),
            "parsed body must be exposed under `data` for output.data.data.*"
        );
        // The exact path the pft batch fixture reads.
        let rows = envelope
            .get("data")
            .and_then(|d| d.get("rows"))
            .and_then(|r| r.as_array());
        assert_eq!(rows.map(|r| r.len()), Some(2), "data.rows resolves to an array");
        assert_eq!(
            envelope.pointer("/data/rowCount").and_then(|v| v.as_i64()),
            Some(2),
            "data.rowCount resolves"
        );

        // Backward-compat: `body` alias still carries the same payload.
        assert_eq!(
            envelope.get("body"),
            Some(&body),
            "`body` sibling preserved for output.data.body consumers"
        );

        // Metadata siblings present.
        assert_eq!(
            envelope.get("status_code").and_then(|v| v.as_u64()),
            Some(200)
        );
        assert_eq!(
            envelope.pointer("/headers/content-type").and_then(|v| v.as_str()),
            Some("application/json")
        );
    }

    #[test]
    fn test_build_response_data_non_object_body() {
        // A plain-text / scalar body still lands under both keys.
        let headers = HashMap::new();
        let body = serde_json::json!("plain text response");
        let envelope = HttpTool::build_response_data(503, &headers, body.clone());
        assert_eq!(envelope.get("data"), Some(&body));
        assert_eq!(envelope.get("body"), Some(&body));
        assert_eq!(
            envelope.get("status_code").and_then(|v| v.as_u64()),
            Some(503)
        );
    }

    #[test]
    fn test_response_type_serialization() {
        let rt = ResponseType::Json;
        let json = serde_json::to_string(&rt).unwrap();
        assert_eq!(json, "\"json\"");

        let rt = ResponseType::Text;
        let json = serde_json::to_string(&rt).unwrap();
        assert_eq!(json, "\"text\"");
    }

    // --- response header redaction (F17), against a real server ----------

    use crate::redact::REDACTED;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    const COOKIE_SECRET: &str = "COOKIESECRET";

    fn http_tool_config(url: String) -> ToolConfig {
        ToolConfig {
            kind: "http".to_string(),
            config: serde_json::json!({ "method": "GET", "url": url }),
            timeout: None,
            retry: None,
            auth: None,
        }
    }

    async fn execute_get(server: &MockServer, route: &str) -> ToolResult {
        let tool = HttpTool::new();
        let ctx = ExecutionContext::default();
        tool.execute(&http_tool_config(format!("{}{route}", server.uri())), &ctx)
            .await
            .expect("http tool executes")
    }

    /// GET `route` with `expose_response_headers` set in the step config.
    async fn execute_get_exposing(
        server: &MockServer,
        route: &str,
        expose: serde_json::Value,
    ) -> ToolResult {
        let mut config = http_tool_config(format!("{}{route}", server.uri()));
        config.config["expose_response_headers"] = expose;
        HttpTool::new()
            .execute(&config, &ExecutionContext::default())
            .await
            .expect("http tool executes")
    }

    fn response_header<'a>(result: &'a ToolResult, name: &str) -> Option<&'a str> {
        result.data.as_ref()?.get("headers")?.get(name)?.as_str()
    }

    /// The cookie/token value must not appear anywhere in the envelope or
    /// anywhere else the result is persisted.
    fn assert_no_secret(result: &ToolResult) {
        let data = serde_json::to_string(&result.data).unwrap();
        assert!(
            !data.contains(COOKIE_SECRET),
            "secret leaked into data: {data}"
        );
        let whole = format!(
            "{:?} {:?} {:?} {:?}",
            result.error, result.stdout, result.stderr, result.data
        );
        assert!(!whole.contains(COOKIE_SECRET), "secret leaked: {whole}");
    }

    #[tokio::test]
    async fn single_set_cookie_is_redacted() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/login"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header(
                        "Set-Cookie",
                        format!("session={COOKIE_SECRET}; HttpOnly; Secure").as_str(),
                    )
                    .set_body_json(serde_json::json!({"ok": true})),
            )
            .mount(&server)
            .await;

        let result = execute_get(&server, "/login").await;
        assert!(result.is_success());
        assert_eq!(response_header(&result, "set-cookie"), Some(REDACTED));
        let data = result.data.as_ref().unwrap();
        assert_eq!(data["status_code"], 200);
        assert_eq!(data["data"], serde_json::json!({"ok": true}));
        assert_eq!(data["body"], serde_json::json!({"ok": true}));
        assert_no_secret(&result);
    }

    #[tokio::test]
    async fn repeated_and_multiple_sensitive_headers_are_redacted() {
        // hyper lower-cases header names on the wire path, so name case
        // handling is covered by the unit tests in `crate::redact`.
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/multi"))
            .respond_with(
                ResponseTemplate::new(200)
                    .append_header("set-cookie", format!("a={COOKIE_SECRET}1").as_str())
                    .append_header("set-cookie", format!("b={COOKIE_SECRET}2").as_str())
                    .append_header("set-cookie", format!("c={COOKIE_SECRET}3").as_str())
                    .append_header("x-auth-token", COOKIE_SECRET)
                    .append_header("x-csrf-token", COOKIE_SECRET)
                    .append_header("authorization", COOKIE_SECRET)
                    .append_header("x-api-key", COOKIE_SECRET)
                    .append_header("x-amz-security-token", COOKIE_SECRET)
                    .append_header(
                        "x-goog-upload-url",
                        format!("https://h/u?sig={COOKIE_SECRET}").as_str(),
                    )
                    .append_header("x-client-secret", COOKIE_SECRET)
                    .append_header(
                        "www-authenticate",
                        format!("Bearer realm=\"{COOKIE_SECRET}\"").as_str(),
                    )
                    .set_body_string("ok"),
            )
            .mount(&server)
            .await;

        let result = execute_get(&server, "/multi").await;
        for name in [
            "set-cookie",
            "x-auth-token",
            "x-csrf-token",
            "authorization",
            "x-api-key",
            "x-amz-security-token",
            "x-goog-upload-url",
            "x-client-secret",
            "www-authenticate",
        ] {
            assert_eq!(response_header(&result, name), Some(REDACTED), "{name}");
        }
        assert_no_secret(&result);
    }

    #[tokio::test]
    async fn error_responses_redact_set_cookie() {
        for status in [401u16, 403, 404, 500, 503] {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/fail"))
                .respond_with(
                    ResponseTemplate::new(status)
                        .append_header("Set-Cookie", format!("s={COOKIE_SECRET}").as_str())
                        .append_header("Proxy-Authenticate", COOKIE_SECRET)
                        .set_body_json(serde_json::json!({"error": "nope"})),
                )
                .mount(&server)
                .await;

            let result = execute_get(&server, "/fail").await;
            assert!(!result.is_success(), "status {status}");
            assert_eq!(
                result.data.as_ref().unwrap()["status_code"],
                status,
                "status {status}"
            );
            assert_eq!(response_header(&result, "set-cookie"), Some(REDACTED));
            assert_eq!(
                response_header(&result, "proxy-authenticate"),
                Some(REDACTED)
            );
            assert_no_secret(&result);
        }
    }

    /// reqwest follows redirects by default: the envelope carries the final
    /// response's headers, and neither hop's cookie may leak.
    #[tokio::test]
    async fn followed_redirect_redacts_final_response_cookie() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/start"))
            .respond_with(
                ResponseTemplate::new(302)
                    .append_header("Set-Cookie", format!("hop={COOKIE_SECRET}1").as_str())
                    .append_header("Location", format!("{}/final", server.uri()).as_str()),
            )
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/final"))
            .respond_with(
                ResponseTemplate::new(200)
                    .append_header("Set-Cookie", format!("final={COOKIE_SECRET}2").as_str())
                    .append_header("X-Request-Id", "final-req")
                    .set_body_json(serde_json::json!({"done": true})),
            )
            .mount(&server)
            .await;

        let result = execute_get(&server, "/start").await;
        let data = result.data.as_ref().unwrap();
        assert_eq!(data["status_code"], 200);
        assert_eq!(data["data"], serde_json::json!({"done": true}));
        assert_eq!(response_header(&result, "x-request-id"), Some("final-req"));
        assert_eq!(response_header(&result, "set-cookie"), Some(REDACTED));
        assert_no_secret(&result);
    }

    /// A 3xx that reqwest does not follow (no `Location`) is returned as-is;
    /// its cookie is still redacted.
    #[tokio::test]
    async fn unfollowed_redirect_redacts_set_cookie() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/moved"))
            .respond_with(
                ResponseTemplate::new(302)
                    .append_header("Set-Cookie", format!("s={COOKIE_SECRET}").as_str()),
            )
            .mount(&server)
            .await;

        let result = execute_get(&server, "/moved").await;
        assert_eq!(result.data.as_ref().unwrap()["status_code"], 302);
        assert_eq!(response_header(&result, "set-cookie"), Some(REDACTED));
        assert_no_secret(&result);
    }

    #[tokio::test]
    async fn non_sensitive_response_headers_are_preserved() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/plain"))
            .respond_with(
                ResponseTemplate::new(200)
                    .append_header("X-Request-Id", "req-42")
                    .append_header("Vary", "Accept")
                    .append_header("Vary", "Origin")
                    .append_header("Set-Cookie", format!("s={COOKIE_SECRET}").as_str())
                    .set_body_raw(r#"{"a":1}"#, "application/json"),
            )
            .mount(&server)
            .await;

        let result = execute_get(&server, "/plain").await;
        assert_eq!(
            response_header(&result, "content-type"),
            Some("application/json")
        );
        assert_eq!(response_header(&result, "x-request-id"), Some("req-42"));
        // Repeated non-sensitive header: last value wins (pre-F17 behaviour).
        assert_eq!(response_header(&result, "vary"), Some("Origin"));
        assert_eq!(response_header(&result, "set-cookie"), Some(REDACTED));
        assert_no_secret(&result);
    }

    /// URL-bearing headers are functional data (redirect targets, polling
    /// URLs) and are out of scope for F17: they pass through unmodified.
    #[tokio::test]
    async fn url_headers_pass_through_unmodified() {
        const POLL: &str = "https://h/operations/1?api-version=2024-01-01&sig=abc";
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/create"))
            .respond_with(
                ResponseTemplate::new(201)
                    .append_header("Location", POLL)
                    .append_header("Content-Location", "/items/1;v=2?x=y")
                    .append_header("Operation-Location", POLL)
                    .append_header("Link", "<https://h/p?page_token=abc>; rel=\"next\"")
                    .set_body_json(serde_json::json!({"id": 1})),
            )
            .mount(&server)
            .await;

        let result = execute_get(&server, "/create").await;
        assert!(result.is_success());
        assert_eq!(result.data.as_ref().unwrap()["status_code"], 201);
        assert_eq!(response_header(&result, "location"), Some(POLL));
        assert_eq!(
            response_header(&result, "content-location"),
            Some("/items/1;v=2?x=y")
        );
        assert_eq!(response_header(&result, "operation-location"), Some(POLL));
        assert_eq!(
            response_header(&result, "link"),
            Some("<https://h/p?page_token=abc>; rel=\"next\"")
        );
    }

    // --- follow_redirects (#145) ------------------------------------------

    /// Mount `/start` -> 302 (Location `/final`, Set-Cookie) and `/final`
    /// -> 200.  `final_hits` is the expected number of requests to `/final`.
    async fn redirect_server(final_hits: u64) -> MockServer {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/start"))
            .respond_with(
                ResponseTemplate::new(302)
                    .append_header("Set-Cookie", format!("hop={COOKIE_SECRET}").as_str())
                    .append_header("Location", format!("{}/final", server.uri()).as_str()),
            )
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/final"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({"done": true})),
            )
            .expect(final_hits)
            .mount(&server)
            .await;
        server
    }

    /// `/start` step config, with `follow_redirects` set when given.
    fn redirect_config(server: &MockServer, follow: Option<bool>) -> ToolConfig {
        let mut config = http_tool_config(format!("{}/start", server.uri()));
        if let Some(follow) = follow {
            config.config["follow_redirects"] = serde_json::json!(follow);
        }
        config
    }

    fn assert_followed(result: &ToolResult) {
        assert!(result.is_success());
        let data = result.data.as_ref().unwrap();
        assert_eq!(data["status_code"], 200);
        assert_eq!(data["data"], serde_json::json!({"done": true}));
        assert_no_secret(result);
    }

    fn assert_unfollowed(result: &ToolResult, server: &MockServer) {
        assert!(!result.is_success());
        assert_eq!(result.error.as_deref(), Some("HTTP 302 response"));
        assert_eq!(result.data.as_ref().unwrap()["status_code"], 302);
        let location = format!("{}/final", server.uri());
        assert_eq!(response_header(result, "location"), Some(location.as_str()));
        assert_eq!(response_header(result, "set-cookie"), Some(REDACTED));
        assert_no_secret(result);
    }

    #[tokio::test]
    async fn follow_redirects_unset_follows() {
        let server = redirect_server(1).await;
        let result = HttpTool::new()
            .execute(
                &redirect_config(&server, None),
                &ExecutionContext::default(),
            )
            .await
            .expect("http tool executes");
        assert_followed(&result);
    }

    #[tokio::test]
    async fn follow_redirects_true_follows() {
        let server = redirect_server(1).await;
        let result = HttpTool::new()
            .execute(
                &redirect_config(&server, Some(true)),
                &ExecutionContext::default(),
            )
            .await
            .expect("http tool executes");
        assert_followed(&result);
    }

    #[tokio::test]
    async fn follow_redirects_false_returns_redirect_unfollowed() {
        let server = redirect_server(0).await;
        let result = HttpTool::new()
            .execute(
                &redirect_config(&server, Some(false)),
                &ExecutionContext::default(),
            )
            .await
            .expect("http tool executes");
        assert_unfollowed(&result, &server);
    }

    /// The lazily built non-following client is reused, and the following
    /// client is unaffected by it.
    #[tokio::test]
    async fn follow_redirects_false_reuses_lazy_client() {
        let server = redirect_server(1).await;
        let tool = HttpTool::new();
        let ctx = ExecutionContext::default();
        let unfollowed = redirect_config(&server, Some(false));
        let lazy = || tool.no_redirect_client.as_ref().unwrap().get().unwrap() as *const _;
        let result = tool.execute(&unfollowed, &ctx).await.unwrap();
        assert_unfollowed(&result, &server);
        let first = lazy();
        let result = tool.execute(&unfollowed, &ctx).await.unwrap();
        assert_unfollowed(&result, &server);
        // The lazy client is populated on first use and the same instance
        // is reused by the second request.
        assert_eq!(first, lazy(), "lazy non-following client must be reused");
        // One followed request on the same tool still follows.
        let result = tool
            .execute(&redirect_config(&server, None), &ctx)
            .await
            .unwrap();
        assert_followed(&result);
    }

    #[tokio::test]
    async fn injected_client_rejects_follow_redirects_false() {
        let server = redirect_server(0).await;
        let tool = HttpTool::with_client(reqwest::Client::new());
        let err = tool
            .execute(
                &redirect_config(&server, Some(false)),
                &ExecutionContext::default(),
            )
            .await
            .expect_err("follow_redirects: false must fail closed");
        match err {
            ToolError::Configuration(msg) => {
                assert!(msg.contains("follow_redirects"), "{msg}");
                assert!(msg.contains("with_client"), "{msg}");
            }
            other => panic!("expected configuration error, got {other:?}"),
        }
    }

    /// The injected-client rejection happens before auth resolution: an
    /// unresolvable credential yields the configuration error, not an
    /// auth error.
    #[tokio::test]
    async fn injected_client_rejects_follow_redirects_false_before_auth() {
        let server = redirect_server(0).await;
        let tool = HttpTool::with_client(reqwest::Client::new());
        let mut config = redirect_config(&server, Some(false));
        config.auth = Some(crate::registry::AuthConfig {
            auth_type: crate::registry::AuthType::Bearer,
            token: None,
            credential: Some("missing".to_string()),
            username: None,
            password: None,
            header: None,
            scopes: None,
        });
        let err = tool
            .execute(&config, &ExecutionContext::default())
            .await
            .expect_err("follow_redirects: false must fail closed");
        assert!(
            matches!(err, ToolError::Configuration(ref msg) if msg.contains("with_client")),
            "expected configuration error before auth, got {err:?}"
        );
    }

    #[tokio::test]
    async fn injected_client_follows_when_unset() {
        let server = redirect_server(1).await;
        let result = HttpTool::with_client(reqwest::Client::new())
            .execute(
                &redirect_config(&server, None),
                &ExecutionContext::default(),
            )
            .await
            .expect("http tool executes");
        assert_followed(&result);
    }

    fn csrf_mock() -> Mock {
        Mock::given(method("GET")).and(path("/odata")).respond_with(
            ResponseTemplate::new(200)
                .append_header("x-csrf-token", "CSRFVALUE")
                .append_header("set-cookie", format!("sap={COOKIE_SECRET}").as_str())
                .append_header("x-auth-token", COOKIE_SECRET)
                .append_header("x-request-id", "req-7")
                .set_body_json(serde_json::json!({"d": []})),
        )
    }

    #[tokio::test]
    async fn sensitive_headers_redacted_without_opt_in() {
        let server = MockServer::start().await;
        csrf_mock().mount(&server).await;

        let result = execute_get(&server, "/odata").await;
        assert_eq!(response_header(&result, "x-csrf-token"), Some(REDACTED));
        assert_eq!(response_header(&result, "set-cookie"), Some(REDACTED));
        assert_eq!(response_header(&result, "x-request-id"), Some("req-7"));
        assert!(!serde_json::to_string(&result.data)
            .unwrap()
            .contains("CSRFVALUE"));
        assert_no_secret(&result);
    }

    #[tokio::test]
    async fn expose_response_headers_keeps_only_listed_header() {
        let server = MockServer::start().await;
        csrf_mock().mount(&server).await;

        let result =
            execute_get_exposing(&server, "/odata", serde_json::json!(["X-CSRF-Token"])).await;
        assert_eq!(response_header(&result, "x-csrf-token"), Some("CSRFVALUE"));
        assert_eq!(response_header(&result, "set-cookie"), Some(REDACTED));
        assert_eq!(response_header(&result, "x-auth-token"), Some(REDACTED));
        assert_eq!(response_header(&result, "x-request-id"), Some("req-7"));
        assert_no_secret(&result);
    }

    #[tokio::test]
    async fn expose_response_headers_cookie_session() {
        let server = MockServer::start().await;
        csrf_mock().mount(&server).await;

        let result = execute_get_exposing(&server, "/odata", serde_json::json!("SET-COOKIE")).await;
        assert_eq!(
            response_header(&result, "set-cookie"),
            Some(format!("sap={COOKIE_SECRET}").as_str())
        );
        assert_eq!(response_header(&result, "x-csrf-token"), Some(REDACTED));
        assert_eq!(response_header(&result, "x-auth-token"), Some(REDACTED));
    }

    #[tokio::test]
    async fn expose_response_headers_keeps_every_set_cookie() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/sap"))
            .respond_with(
                ResponseTemplate::new(200)
                    .append_header("x-csrf-token", "CSRFVALUE")
                    .append_header(
                        "set-cookie",
                        "SAP_SESSIONID_X=s1; Expires=Wed, 21 Oct 2026 07:28:00 GMT; HttpOnly",
                    )
                    .append_header("set-cookie", "sap-usercontext=sap-client=100; path=/")
                    .append_header("set-cookie", "MYSAPSSO2=s2; path=/; secure")
                    .append_header("x-auth-token", COOKIE_SECRET)
                    .set_body_json(serde_json::json!({"d": []})),
            )
            .mount(&server)
            .await;

        let result = execute_get_exposing(
            &server,
            "/sap",
            serde_json::json!(["x-csrf-token", "set-cookie"]),
        )
        .await;
        assert_eq!(response_header(&result, "x-csrf-token"), Some("CSRFVALUE"));
        assert_eq!(
            response_header(&result, "set-cookie"),
            Some(
                "SAP_SESSIONID_X=s1; Expires=Wed, 21 Oct 2026 07:28:00 GMT; HttpOnly\n\
                 sap-usercontext=sap-client=100; path=/\n\
                 MYSAPSSO2=s2; path=/; secure"
            )
        );
        assert_eq!(response_header(&result, "x-auth-token"), Some(REDACTED));
        assert_no_secret(&result);

        // The same, configured as one comma-separated string.
        let result = execute_get_exposing(
            &server,
            "/sap",
            serde_json::json!("x-csrf-token, set-cookie"),
        )
        .await;
        assert_eq!(response_header(&result, "x-csrf-token"), Some("CSRFVALUE"));
        assert_eq!(
            response_header(&result, "set-cookie").map(|v| v.lines().count()),
            Some(3)
        );
        assert_no_secret(&result);
    }

    #[test]
    fn test_http_config_expose_response_headers() {
        let parse = |expose: serde_json::Value| -> Vec<String> {
            let config: HttpConfig = serde_json::from_value(serde_json::json!({
                "url": "https://example.com",
                "expose_response_headers": expose,
            }))
            .unwrap();
            config.expose_response_headers
        };
        assert_eq!(
            parse(serde_json::json!(["X-CSRF-Token", "set-cookie"])),
            vec!["X-CSRF-Token".to_string(), "set-cookie".to_string()]
        );
        assert_eq!(
            parse(serde_json::json!("x-csrf-token")),
            vec!["x-csrf-token".to_string()]
        );
        // A single string is split on commas, trimmed, empties dropped.
        assert_eq!(
            parse(serde_json::json!(
                " x-csrf-token , set-cookie,,  ,mcp-session-id "
            )),
            vec![
                "x-csrf-token".to_string(),
                "set-cookie".to_string(),
                "mcp-session-id".to_string()
            ]
        );
        assert!(parse(serde_json::json!("")).is_empty());
        assert!(parse(serde_json::json!(" , ,")).is_empty());
        // List entries are trimmed too; empty entries and nulls dropped.
        assert_eq!(
            parse(serde_json::json!(["a", null, 1, " b ", "", "  "])),
            vec!["a".to_string(), "1".to_string(), "b".to_string()]
        );
        assert!(parse(serde_json::Value::Null).is_empty());
        assert!(parse(serde_json::json!([])).is_empty());

        // Absent: default empty, and not serialized.
        let config: HttpConfig =
            serde_json::from_value(serde_json::json!({"url": "https://example.com"})).unwrap();
        assert!(config.expose_response_headers.is_empty());
        let out = serde_json::to_value(&config).unwrap();
        assert!(out.get("expose_response_headers").is_none());
    }
}
