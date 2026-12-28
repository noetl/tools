//! Sending requests, classifying failures, and result envelopes.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use chrono::{DateTime, SecondsFormat, Utc};
use reqwest::header::{HeaderMap, CONTENT_LENGTH};
use reqwest::{RequestBuilder, Response};
use serde_json::{json, Map, Value};

use super::client::ObjectStoreClient;
use super::config::{GetDest, Operation, Provider};
use super::endpoint::Target;
use super::payload::{self, Received, UploadFailure};
use super::{config_error, OBJECT_STORE_KIND};
use crate::error::ToolError;
use crate::redact::{self, Secret};
use crate::result::ToolResult;

/// Error bodies are read up to this size and then discarded.
const MAX_ERROR_BYTES: usize = 64 * 1024;

/// Appended when a change may have been applied.
const AMBIGUOUS: &str = "the change may have taken effect, so it is not retried automatically";

/// Everything about one attempt that its requests share.
pub(super) struct Call<'a> {
    pub client: &'a ObjectStoreClient,
    pub target: &'a Target,
    pub operation: Operation,
    pub bucket: Option<&'a str>,
    pub key: Option<&'a str>,
    /// Set while a mutation may have reached the server without a definite
    /// answer; read by the deadline handler.
    pub unsettled: &'a Arc<AtomicBool>,
    /// Credential values in use, for redaction.
    pub secrets: Vec<Secret>,
}

/// Whether a request changes state on the server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Effect {
    Read,
    Mutation,
}

/// An error code exactly as the server sent it.  It may repeat a credential,
/// so it has no `Debug` or `Display`: control flow compares it, and only
/// [`Call::report`] shows it, after a check.
pub(super) struct RawCode(String);

impl RawCode {
    pub(super) fn new(code: impl Into<String>) -> Self {
        Self(code.into())
    }

    pub(super) fn is(&self, code: &str) -> bool {
        self.0 == code
    }
}

/// What a non-2xx response said, without any server prose.
pub(super) struct Failure {
    pub status: u16,
    pub code: Option<RawCode>,
    pub hint: Option<String>,
}

/// The result of an operation, plus a download still to be renamed.  The
/// rename happens after the deadline, so a timeout never leaves the
/// destination in an unclear state.
pub(super) struct Outcome {
    pub result: ToolResult,
    pub rename: Option<(tempfile::NamedTempFile, PathBuf)>,
}

impl From<ToolResult> for Outcome {
    fn from(result: ToolResult) -> Self {
        Self {
            result,
            rename: None,
        }
    }
}

impl Call<'_> {
    /// `object_store[gcs] object_put <text>`.
    pub(super) fn message(&self, text: &str) -> String {
        message(self.target.provider, self.operation, text)
    }

    /// Send a request.  A failure before anything was sent is retryable; a
    /// mutation that failed later is ambiguous.
    pub(super) async fn send(
        &self,
        request: RequestBuilder,
        effect: Effect,
        upload: Option<&UploadFailure>,
    ) -> Result<Response, ToolError> {
        let request = request
            .build()
            .map_err(|_| config_error("the request could not be built from this config"))?;
        let mutation = effect == Effect::Mutation;
        let sent = match effect {
            Effect::Read => self.client.read(request).await,
            Effect::Mutation => self.client.mutate(request, self.unsettled, upload).await,
        };
        match sent {
            Ok(resp) => {
                if mutation && definitely_rejected(resp.status().as_u16()) {
                    self.unsettled.store(false, Ordering::SeqCst);
                }
                Ok(resp)
            }
            Err(e) => {
                // Nothing was sent, or the body fell short of its
                // Content-Length, so nothing was stored.
                if let Some(local) = upload.and_then(UploadFailure::take) {
                    self.unsettled.store(false, Ordering::SeqCst);
                    return Err(local);
                }
                let unsent = !self.unsettled.load(Ordering::SeqCst) || e.is_connect();
                if !mutation || unsent {
                    self.unsettled.store(false, Ordering::SeqCst);
                    return Err(self.read_error(e));
                }
                Err(self.ambiguous(&format!(
                    "failed after the request was sent: {}",
                    redact::reqwest_error_without_url(e)
                )))
            }
        }
    }

    /// A transport failure of a request that changed nothing.
    pub(super) fn read_error(&self, e: reqwest::Error) -> ToolError {
        ToolError::Http(self.message(&format!("failed: {}", redact::reqwest_error_without_url(e))))
    }

    pub(super) fn ambiguous(&self, text: &str) -> ToolError {
        ToolError::AmbiguousSideEffect(self.message(&format!("{text} ({AMBIGUOUS})")))
    }

    /// A 2xx response whose body is unusable.
    pub(super) fn bad_response(&self, effect: Effect) -> ToolError {
        let text = "got a successful response with an unusable body";
        match effect {
            Effect::Read => ToolError::ExecutionFailed(self.message(text)),
            Effect::Mutation => self.ambiguous(text),
        }
    }

    /// Read a 2xx body of at most `max` bytes.
    pub(super) async fn body(
        &self,
        mut resp: Response,
        max: usize,
        effect: Effect,
    ) -> Result<Vec<u8>, ToolError> {
        let mut out = Vec::new();
        loop {
            match resp.chunk().await {
                Ok(Some(chunk)) if out.len() + chunk.len() <= max => out.extend_from_slice(&chunk),
                Ok(Some(_)) => return Err(self.bad_response(effect)),
                Ok(None) => return Ok(out),
                Err(e) if effect == Effect::Read => return Err(self.read_error(e)),
                Err(_) => return Err(self.bad_response(effect)),
            }
        }
    }

    /// Reduce a non-2xx response to its status and code.  A body that
    /// is cut short or too large has no code: what was read of it may not be
    /// what the server meant.
    pub(super) async fn failure(&self, mut resp: Response) -> Failure {
        let status = resp.status().as_u16();
        let hint = self.region_hint(status, resp.headers());
        let mut body = Vec::new();
        let complete = loop {
            match resp.chunk().await {
                Ok(Some(chunk)) if body.len() + chunk.len() <= MAX_ERROR_BYTES => {
                    body.extend_from_slice(&chunk);
                }
                Ok(None) => break true,
                Ok(Some(_)) | Err(_) => break false,
            }
        };
        let code = complete
            .then(|| error_code(self.target.provider, &body))
            .flatten();
        Failure {
            status,
            code: code.map(RawCode::new),
            hint,
        }
    }

    /// Provider codes are short identifiers.  One that is, or contains, a
    /// credential is dropped.  Well-known codes may contain a credential, since
    /// a short test credential could be part of one, but never equal it.
    pub(super) fn is_safe_code(&self, code: &str) -> bool {
        let identifier =
            (1..=64).contains(&code.len()) && code.bytes().all(|b| b.is_ascii_alphanumeric());
        identifier
            && !self.secrets.iter().any(|s| s.expose() == code)
            && (KNOWN_CODES.contains(&code) || !self.repeats_secret(code))
    }

    /// Whether text from a response is a credential in use, or contains one
    /// long enough not to be there by chance.
    fn repeats_secret(&self, text: &str) -> bool {
        self.secrets.iter().any(|s| {
            let s = s.expose();
            s == text || (s.len() >= 8 && text.contains(s))
        })
    }

    /// S3 names the bucket's region when a request went to the wrong one.
    fn region_hint(&self, status: u16, headers: &HeaderMap) -> Option<String> {
        if self.target.provider != Provider::S3 || !matches!(status, 301 | 307 | 400) {
            return None;
        }
        let region = header_text(headers, "x-amz-bucket-region")?;
        let usable = super::endpoint::is_region(&region) && !self.repeats_secret(&region);
        (usable && region != self.target.region)
            .then(|| format!("the bucket is in region '{region}'"))
    }

    /// Report a failure: an error result with `status_code`, which the retry
    /// engine reads, or an ambiguous error for a mutation the server may
    /// have applied.
    pub(super) fn report(&self, failure: Failure, effect: Effect) -> Result<ToolResult, ToolError> {
        let Failure { status, code, hint } = failure;
        let code = code.map(|c| c.0).filter(|c| self.is_safe_code(c));
        let category = category(status);
        let mut text = format!("failed: HTTP {status}");
        if let Some(code) = &code {
            text.push(' ');
            text.push_str(code);
        }
        text.push_str(&format!(" ({category})"));
        if let Some(hint) = &hint {
            text.push_str(&format!("; {hint}"));
        }
        if effect == Effect::Mutation && !definitely_rejected(status) {
            return Err(self.ambiguous(&text));
        }
        let mut data = self.envelope(status);
        data.insert("error".into(), json!({"code": code, "category": category}));
        Ok(ToolResult::error_with_data(
            self.message(&text),
            Value::Object(data),
        ))
    }

    /// A success envelope with the operation's own fields added.
    pub(super) fn success(&self, status: u16, fields: Value) -> ToolResult {
        let mut data = self.envelope(status);
        if let Value::Object(fields) = fields {
            data.extend(fields);
        }
        ToolResult::success(Value::Object(data))
    }

    fn envelope(&self, status: u16) -> Map<String, Value> {
        let scheme = match self.target.provider {
            Provider::Gcs => "gs",
            Provider::S3 => "s3",
        };
        let mut out = Map::new();
        out.insert("provider".into(), json!(self.target.provider.as_str()));
        out.insert("operation".into(), json!(self.operation.as_str()));
        out.insert("status_code".into(), json!(status));
        if let Some(bucket) = self.bucket {
            out.insert("bucket".into(), json!(bucket));
            let uri = match self.key {
                Some(key) => format!("{scheme}://{bucket}/{key}"),
                None => format!("{scheme}://{bucket}"),
            };
            out.insert("uri".into(), json!(uri));
        }
        if let Some(key) = self.key {
            out.insert("key".into(), json!(key));
        }
        out.insert("auth_mode".into(), json!(self.target.credentials.mode()));
        out.insert("endpoint_source".into(), json!(self.target.source.as_str()));
        out
    }

    /// Read a download and build its result.
    pub(super) async fn download(
        &self,
        resp: Response,
        dest: &GetDest,
        info: ObjectInfo,
    ) -> Result<Outcome, ToolError> {
        let status = resp.status().as_u16();
        let received = payload::receive(self, resp, dest).await?;
        let mut fields = info.clone().into_fields();
        fields.insert("exists".into(), json!(true));
        let rename = match (received, dest) {
            (Received::Inline(bytes), GetDest::Inline { format, .. }) => {
                fields.insert("size".into(), json!(bytes.len()));
                let encoded = info.content_encoding.is_some();
                let (format, content) =
                    payload::decode(bytes, *format, info.content_type.as_deref(), encoded)?;
                fields.insert("content_format".into(), json!(format));
                fields.insert("content".into(), content);
                None
            }
            (Received::File { temp, dest, size }, _) => {
                fields.insert("size".into(), json!(size));
                fields.insert("file_path".into(), json!(dest.to_string_lossy()));
                Some((temp, dest))
            }
            (Received::Inline(_), GetDest::File(_)) => return Err(self.bad_response(Effect::Read)),
        };
        Ok(Outcome {
            result: self.success(status, Value::Object(fields)),
            rename,
        })
    }

    /// The object does not exist and that is an acceptable answer.
    pub(super) fn missing_object(&self) -> ToolResult {
        let mut fields = ObjectInfo::default().into_fields();
        fields.insert("metadata".into(), json!({}));
        fields.insert("exists".into(), json!(false));
        fields.insert("size".into(), Value::Null);
        self.success(404, Value::Object(fields))
    }
}

/// Descriptive fields of an object; unknown ones become `null`.
#[derive(Debug, Clone, Default)]
pub(super) struct ObjectInfo {
    pub etag: Option<String>,
    pub content_type: Option<String>,
    /// Only a real encoding, never `identity`.
    pub content_encoding: Option<String>,
    pub last_modified: Option<String>,
    /// `None`: not fetched.
    pub metadata: Option<Map<String, Value>>,
    pub generation: Option<String>,
    pub version_id: Option<String>,
}

impl ObjectInfo {
    pub(super) fn into_fields(self) -> Map<String, Value> {
        let mut out = Map::new();
        out.insert("etag".into(), json!(self.etag));
        out.insert("content_type".into(), json!(self.content_type));
        out.insert("content_encoding".into(), json!(self.content_encoding));
        out.insert("last_modified".into(), json!(self.last_modified));
        out.insert("metadata".into(), json!(self.metadata));
        out.insert("generation".into(), json!(self.generation));
        out.insert("version_id".into(), json!(self.version_id));
        out
    }

    /// The fields both providers return as ordinary headers.
    pub(super) fn from_headers(headers: &HeaderMap) -> Self {
        Self {
            etag: header_text(headers, "etag").map(|e| strip_quotes(&e)),
            content_type: header_text(headers, "content-type"),
            content_encoding: header_text(headers, "content-encoding").and_then(real_encoding),
            last_modified: header_text(headers, "last-modified").and_then(|d| {
                DateTime::parse_from_rfc2822(&d)
                    .ok()
                    .map(|d| rfc3339(d.to_utc()))
            }),
            ..Self::default()
        }
    }
}

pub(super) fn message(provider: Provider, operation: Operation, text: &str) -> String {
    format!(
        "{OBJECT_STORE_KIND}[{}] {} {text}",
        provider.as_str(),
        operation.as_str()
    )
}

/// The error for an attempt that ran out of time.
pub(super) fn timed_out(
    provider: Provider,
    operation: Operation,
    seconds: u64,
    unsettled: bool,
) -> ToolError {
    if unsettled {
        ToolError::AmbiguousSideEffect(message(
            provider,
            operation,
            &format!("timed out after {seconds} seconds ({AMBIGUOUS})"),
        ))
    } else {
        ToolError::Timeout(seconds)
    }
}

/// A status that means a mutation was not applied: 3xx, and 4xx except 408.
fn definitely_rejected(status: u16) -> bool {
    matches!(status, 300..=499) && status != 408
}

fn category(status: u16) -> &'static str {
    match status {
        300..=399 => "redirect",
        401 => "unauthenticated",
        403 => "permission_denied",
        404 => "not_found",
        409 => "conflict",
        412 => "precondition_failed",
        408 | 429 => "rate_limited_or_timeout",
        502..=504 => "unavailable",
        500..=599 => "server_error",
        _ => "invalid_request",
    }
}

/// Error codes kept even if they happen to contain (not equal) a credential.
const KNOWN_CODES: &[&str] = &[
    // S3
    "AccessDenied",
    "AuthorizationHeaderMalformed",
    "BadDigest",
    "BucketAlreadyExists",
    "BucketAlreadyOwnedByYou",
    "BucketNotEmpty",
    "EntityTooLarge",
    "ExpiredToken",
    "InternalError",
    "InvalidAccessKeyId",
    "InvalidArgument",
    "InvalidBucketName",
    "InvalidRequest",
    "InvalidToken",
    "MethodNotAllowed",
    "NoSuchBucket",
    "NoSuchKey",
    "PermanentRedirect",
    "RequestTimeout",
    "RequestTimeTooSkewed",
    "ServiceUnavailable",
    "SignatureDoesNotMatch",
    "SlowDown",
    "TemporaryRedirect",
    // GCS
    "authError",
    "backendError",
    "conditionNotMet",
    "conflict",
    "forbidden",
    "internalError",
    "invalid",
    "notFound",
    "rateLimitExceeded",
    "required",
    "userRateLimitExceeded",
];

fn error_code(provider: Provider, body: &[u8]) -> Option<String> {
    match provider {
        Provider::Gcs => serde_json::from_slice::<Value>(body)
            .ok()?
            .pointer("/error/errors/0/reason")?
            .as_str()
            .map(str::to_string),
        #[cfg(feature = "s3")]
        Provider::S3 => super::xml::error_code(body),
        #[cfg(not(feature = "s3"))]
        Provider::S3 => None,
    }
}

pub(super) fn header_text(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|v| std::str::from_utf8(v.as_bytes()).ok())
        .map(str::to_string)
}

pub(super) fn content_length(headers: &HeaderMap) -> Option<u64> {
    headers.get(CONTENT_LENGTH)?.to_str().ok()?.parse().ok()
}

pub(super) fn real_encoding(encoding: String) -> Option<String> {
    let encoding = encoding.trim();
    (!encoding.is_empty() && !encoding.eq_ignore_ascii_case("identity"))
        .then(|| encoding.to_string())
}

/// Drop only the surrounding quotes; a weak tag (`W/"x"`) is unchanged.
pub(super) fn strip_quotes(etag: &str) -> String {
    etag.strip_prefix('"')
        .and_then(|e| e.strip_suffix('"'))
        .unwrap_or(etag)
        .to_string()
}

fn rfc3339(at: DateTime<Utc>) -> String {
    at.to_rfc3339_opts(SecondsFormat::AutoSi, true)
}

/// Normalise a provider timestamp to RFC 3339 UTC.
pub(super) fn normalize_time(text: &str) -> Option<String> {
    DateTime::parse_from_rfc3339(text)
        .ok()
        .map(|at| rfc3339(at.to_utc()))
}
