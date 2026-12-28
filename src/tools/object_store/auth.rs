//! The `auth:` grammar of `kind: object_store` and credential resolution.
//!
//! A string is always an alias and a map is always literal values; the two
//! are never tried as each other, and an explicit but empty `auth` never
//! becomes ambient credentials.  Parsing is by hand because serde errors
//! quote the offending value.

use std::path::PathBuf;

use serde_json::{Map, Value};

use super::config::{printable_key, Provider};
use super::config_error;
use super::endpoint::Env;
use crate::context::ExecutionContext;
use crate::error::ToolError;
use crate::redact::Secret;

/// Every key accepted in an `auth:` map.
pub const AUTH_KEYS: &[&str] = &[
    "credential",
    "mode",
    "type",
    "token",
    "access_token",
    "service_account_json",
    "service_account_file",
    "access_key_id",
    "secret_access_key",
    "session_token",
    "aws_access_key_id",
    "aws_secret_access_key",
    "aws_session_token",
    "endpoint",
    "region",
    "project",
];

/// Accepted values of `auth.mode` (or its other spelling, `auth.type`).
pub const AUTH_MODES: &[&str] = &[
    "none",
    "bearer",
    "service_account",
    "gcp_adc",
    "static",
    "env",
];

/// `auth:` as written, shape-checked but not resolved.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum AuthSpec {
    /// No `auth`: ambient credentials, by the endpoint rules.
    Ambient,
    /// The name of a credential in the execution context.
    Alias(Secret),
    Literal(Literal),
}

/// Literal values from an `auth:` map or a credential document.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Literal {
    pub credentials: Credentials,
    pub endpoint: Option<String>,
    pub region: Option<String>,
    pub project: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub(super) enum Credentials {
    Anonymous,
    Bearer(Secret),
    /// The key's JSON text.
    ServiceAccountJson(Secret),
    ServiceAccountFile(PathBuf),
    GcpAdc,
    Static(S3Keys),
    /// S3 keys from the environment.
    Env(S3Keys),
}

#[derive(Debug, Clone, PartialEq)]
pub(super) struct S3Keys {
    pub access_key_id: Secret,
    pub secret_access_key: Secret,
    pub session_token: Option<Secret>,
}

impl Credentials {
    /// `auth_mode` in results.
    pub(super) fn mode(&self) -> &'static str {
        match self {
            Credentials::Anonymous => "anonymous",
            Credentials::Bearer(_) => "bearer",
            Credentials::ServiceAccountJson(_) | Credentials::ServiceAccountFile(_) => {
                "service_account"
            }
            Credentials::GcpAdc => "gcp_adc",
            Credentials::Static(_) => "static",
            Credentials::Env(_) => "env",
        }
    }
}

impl AuthSpec {
    pub(super) fn anonymous() -> Self {
        AuthSpec::Literal(Literal::of(Credentials::Anonymous))
    }

    /// Look up an alias, and return the literal values.  `None` is ambient.
    pub(super) fn resolve(
        self,
        provider: Provider,
        ctx: &ExecutionContext,
        env: Env<'_>,
    ) -> Result<Option<Literal>, ToolError> {
        let mut literal = match self {
            AuthSpec::Ambient => return Ok(None),
            AuthSpec::Literal(literal) => literal,
            AuthSpec::Alias(alias) => {
                // The alias is not echoed: someone may have pasted a token.
                let document = ctx.get_secret(alias.expose()).ok_or_else(|| {
                    ToolError::Auth(
                        "object_store: 'auth' names a credential that is not available (not \
                         echoed); to pass a token directly use auth: {token: ...}"
                            .into(),
                    )
                })?;
                parse_document(provider, document)?
            }
        };
        if matches!(literal.credentials, Credentials::Env(_)) {
            literal.credentials = Credentials::Env(s3_env_keys(env)?);
        }
        Ok(Some(literal))
    }
}

impl Literal {
    fn of(credentials: Credentials) -> Self {
        Self {
            credentials,
            endpoint: None,
            region: None,
            project: None,
        }
    }
}

/// `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` / `AWS_SESSION_TOKEN`.
pub(super) fn s3_env_keys(env: Env<'_>) -> Result<S3Keys, ToolError> {
    let get = |name: &str| env(name).filter(|v| !v.trim().is_empty());
    let (Some(id), Some(secret)) = (get("AWS_ACCESS_KEY_ID"), get("AWS_SECRET_ACCESS_KEY")) else {
        return Err(ToolError::Auth(
            "object_store[s3] found no credentials: set AWS_ACCESS_KEY_ID and \
             AWS_SECRET_ACCESS_KEY, or 'auth'; use auth: {mode: none} for anonymous access \
             (AWS profiles, SSO and roles are not supported)"
                .into(),
        ));
    };
    s3_keys(id, secret, get("AWS_SESSION_TOKEN"))
}

fn s3_keys(id: String, secret: String, session: Option<String>) -> Result<S3Keys, ToolError> {
    // The key id goes into the credential scope of a header.
    if !id.bytes().all(|b| b.is_ascii_graphic()) || id.contains(['/', ',', '=']) {
        return Err(config_error(
            "the S3 access key id has an invalid character",
        ));
    }
    if let Some(token) = &session {
        check_header_safe(token, "the S3 session token")?;
    }
    Ok(S3Keys {
        access_key_id: Secret::new(id),
        secret_access_key: Secret::new(secret),
        session_token: session.map(Secret::new),
    })
}

fn check_header_safe(value: &str, what: &str) -> Result<(), ToolError> {
    if value.bytes().all(|b| b.is_ascii_graphic()) {
        Ok(())
    } else {
        Err(config_error(format!(
            "{what} contains whitespace or a non-ASCII character"
        )))
    }
}

/// Parse a rendered `auth:` value.
pub(super) fn parse(provider: Provider, value: Value) -> Result<AuthSpec, ToolError> {
    match value {
        Value::Null => Err(blank("auth")),
        Value::String(s) if s.trim().is_empty() => Err(blank("auth")),
        Value::String(alias) => Ok(AuthSpec::Alias(Secret::new(alias.trim()))),
        Value::Object(map) if map.is_empty() => Err(blank("auth")),
        Value::Object(map) if map.contains_key("credential") => {
            if map.len() > 1 {
                return Err(config_error(
                    "'auth.credential' cannot be combined with other keys",
                ));
            }
            match map.get("credential") {
                Some(Value::String(s)) if !s.trim().is_empty() => {
                    Ok(AuthSpec::Alias(Secret::new(s.trim())))
                }
                _ => Err(config_error("'auth.credential' must be a non-blank string")),
            }
        }
        Value::Object(map) => parse_map(provider, map).map(AuthSpec::Literal),
        _ => Err(config_error(
            "'auth' must be a credential alias or a mapping",
        )),
    }
}

fn blank(key: &str) -> ToolError {
    config_error(format!(
        "'{key}' is set but blank or null; remove it to use ambient credentials, or set \
         auth: {{mode: none}} for anonymous access"
    ))
}

/// The document an alias resolves to: a map as in `auth:`, optionally inside
/// a `{type, data}` envelope, a Google service-account key, or plain text
/// (a GCS bearer token).  Nothing in it is looked up as another alias.
fn parse_document(provider: Provider, document: &str) -> Result<Literal, ToolError> {
    let text = document.trim();
    if text.is_empty() {
        return Err(document_error());
    }
    if !text.starts_with('{') {
        if provider == Provider::S3 {
            return Err(document_error());
        }
        check_header_safe(text, "the token in the credential")?;
        return Ok(Literal::of(Credentials::Bearer(Secret::new(text))));
    }
    let Ok(Value::Object(mut map)) = serde_json::from_str::<Value>(text) else {
        return Err(document_error());
    };
    if let Some(data) = map.remove("data") {
        let foreign = matches!(
            map.get("type").and_then(Value::as_str),
            Some("authorized_user" | "google_oauth")
        );
        match data {
            Value::Object(inner) if !foreign => map = inner,
            _ => return Err(document_error()),
        }
    }
    if !is_google_key(&map) {
        let known_type = match map.get("type") {
            None => true,
            Some(t) => t.as_str().is_some_and(|t| AUTH_MODES.contains(&t)),
        };
        if !known_type || map.contains_key("credential") || map.is_empty() {
            return Err(document_error());
        }
        // Google documents spell the project `project_id`.
        if let Some(project) = map.remove("project_id") {
            map.entry("project").or_insert(project);
        }
    }
    parse_map(provider, map)
}

fn document_error() -> ToolError {
    ToolError::Auth(
        "object_store: the credential document is not usable; expected a JSON object with \
         token, service_account_json, or access_key_id and secret_access_key, a Google \
         service-account key, or (gcs only) a plain bearer token"
            .into(),
    )
}

/// A service-account key file's own content.
fn is_google_key(map: &Map<String, Value>) -> bool {
    map.get("type").and_then(Value::as_str) == Some("service_account")
        && map.contains_key("private_key")
}

fn parse_map(provider: Provider, mut map: Map<String, Value>) -> Result<Literal, ToolError> {
    if is_google_key(&map) {
        if provider != Provider::Gcs {
            return Err(wrong_mode(provider, "service_account"));
        }
        let project = match map.get("project_id") {
            Some(Value::String(p)) if !p.trim().is_empty() => Some(p.clone()),
            _ => None,
        };
        let mut literal = Literal::of(service_account_json(Value::Object(map))?);
        literal.project = project;
        return Ok(literal);
    }
    if let Some(key) = map.keys().find(|k| !AUTH_KEYS.contains(&k.as_str())) {
        return Err(config_error(format!(
            "unknown key {} in 'auth'",
            printable_key(key)
        )));
    }

    let endpoint = take_text(&mut map, "endpoint")?;
    let region = take_context(&mut map, "region")?;
    let project = take_context(&mut map, "project")?;
    let mode = one_of(&mut map, "mode", "type")?;
    let token = one_of(&mut map, "token", "access_token")?;
    let json = match map.remove("service_account_json") {
        None => None,
        Some(Value::Object(m)) if !m.is_empty() => Some(Value::Object(m)),
        Some(Value::String(s)) if !s.trim().is_empty() => Some(Value::String(s)),
        Some(_) => return Err(secret_error("service_account_json")),
    };
    let file = take_text(&mut map, "service_account_file")?;
    let id = one_of(&mut map, "access_key_id", "aws_access_key_id")?;
    let secret = one_of(&mut map, "secret_access_key", "aws_secret_access_key")?;
    let session = one_of(&mut map, "session_token", "aws_session_token")?;

    let groups: Vec<&str> = [
        ("bearer", token.is_some()),
        ("service_account", json.is_some() || file.is_some()),
        (
            "static",
            id.is_some() || secret.is_some() || session.is_some(),
        ),
    ]
    .into_iter()
    .filter_map(|(name, given)| given.then_some(name))
    .collect();
    let mode = match (mode.as_deref(), groups.as_slice()) {
        (_, [_, _, ..]) => {
            return Err(config_error(
                "'auth' mixes fields of more than one credential type",
            ))
        }
        (None, []) => {
            return Err(config_error(
                "'auth' has no credential fields; add them, or set 'mode'",
            ))
        }
        (None, [group]) => *group,
        (Some(mode), groups) => {
            let mode = AUTH_MODES
                .iter()
                .copied()
                .find(|known| *known == mode)
                .ok_or_else(|| {
                    config_error(format!(
                        "unknown 'auth.mode'; expected one of {}",
                        AUTH_MODES.join(", ")
                    ))
                })?;
            if groups.first().is_some_and(|group| *group != mode) {
                return Err(config_error(format!(
                    "'auth' has fields that mode '{mode}' does not use"
                )));
            }
            mode
        }
    };
    let supported = match mode {
        "none" => true,
        "static" | "env" => provider == Provider::S3,
        _ => provider == Provider::Gcs,
    };
    if !supported {
        return Err(wrong_mode(provider, mode));
    }

    let missing = |what: &str| config_error(format!("'auth' mode '{mode}' needs {what}"));
    let credentials = match mode {
        "none" => Credentials::Anonymous,
        "gcp_adc" => Credentials::GcpAdc,
        // Filled from the environment by `AuthSpec::resolve`.
        "env" => Credentials::Env(S3Keys {
            access_key_id: Secret::new(""),
            secret_access_key: Secret::new(""),
            session_token: None,
        }),
        "bearer" => {
            let token = token.ok_or_else(|| missing("'token'"))?;
            check_header_safe(&token, "'auth.token'")?;
            Credentials::Bearer(Secret::new(token))
        }
        "service_account" => match (json, file) {
            (Some(json), None) => service_account_json(json)?,
            (None, Some(path)) => Credentials::ServiceAccountFile(PathBuf::from(path)),
            _ => {
                return Err(missing(
                    "exactly one of 'service_account_json' and 'service_account_file'",
                ))
            }
        },
        _ => match (id, secret) {
            (Some(id), Some(secret)) => Credentials::Static(s3_keys(id, secret, session)?),
            _ => return Err(missing("both 'access_key_id' and 'secret_access_key'")),
        },
    };
    Ok(Literal {
        credentials,
        endpoint,
        region,
        project,
    })
}

/// Check that `json` (an object or its text) looks like a key, and keep it
/// as text.  The exact text is what [`super::token`] later parses.
fn service_account_json(json: Value) -> Result<Credentials, ToolError> {
    let text = match json {
        Value::String(s) => s,
        other => other.to_string(),
    };
    match serde_json::from_str::<Value>(&text) {
        Ok(Value::Object(map)) if is_google_key(&map) => {
            Ok(Credentials::ServiceAccountJson(Secret::new(text)))
        }
        _ => Err(config_error(
            "'auth.service_account_json' is not a Google service-account key",
        )),
    }
}

fn wrong_mode(provider: Provider, mode: &str) -> ToolError {
    config_error(format!(
        "'auth' mode '{mode}' is not supported by provider {}",
        provider.as_str()
    ))
}

fn secret_error(key: &str) -> ToolError {
    config_error(format!("'auth.{key}' must be a non-blank string"))
}

/// A string that must not be blank or null when its key is present.
fn take_text(map: &mut Map<String, Value>, key: &str) -> Result<Option<String>, ToolError> {
    match map.remove(key) {
        None => Ok(None),
        Some(Value::String(s)) if !s.trim().is_empty() => Ok(Some(s)),
        Some(_) => Err(secret_error(key)),
    }
}

/// `region` / `project`, where blank or null means unset.
fn take_context(map: &mut Map<String, Value>, key: &str) -> Result<Option<String>, ToolError> {
    match map.remove(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s).filter(|s| !s.trim().is_empty())),
        Some(_) => Err(config_error(format!("'auth.{key}' must be a string"))),
    }
}

/// [`take_text`] for a field with two spellings, which exclude each other.
fn one_of(map: &mut Map<String, Value>, a: &str, b: &str) -> Result<Option<String>, ToolError> {
    match (take_text(map, a)?, take_text(map, b)?) {
        (Some(_), Some(_)) => Err(config_error(format!(
            "'auth' gives both '{a}' and '{b}'; use one"
        ))),
        (first, second) => Ok(first.or(second)),
    }
}
