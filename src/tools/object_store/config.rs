//! Fields, operations and validation of `kind: object_store`.
//!
//! The key lists and [`Operation::parse`] are public so the noetl CLI can use
//! them for strict validation instead of keeping a copy that drifts.

use std::collections::BTreeMap;
use std::path::PathBuf;

use serde_json::{Map, Value};

use super::auth::{self, AuthSpec};
use super::{config_error, OBJECT_STORE_KIND};
use crate::context::ExecutionContext;
use crate::error::ToolError;
use crate::registry::ToolConfig;
use crate::template::TemplateEngine;

/// Every config key the tool itself reads.
pub const TOOL_KEYS: &[&str] = &[
    "provider",
    "operation",
    "bucket",
    "key",
    "endpoint",
    "project",
    "region",
    "addressing",
    "location",
    "auth",
    "anonymous",
    "content",
    "content_format",
    "file_path",
    "content_type",
    "metadata",
    "include_metadata",
    "prefix",
    "delimiter",
    "max_results",
    "page_token",
    "missing_ok",
    "exist_ok",
    "max_inline_bytes",
    "timeout_seconds",
];

/// Keys the framework may leave in a tool config.  Accepted and, except for
/// `timeout`, ignored here.
pub const FRAMEWORK_KEYS: &[&str] = &["kind", "name", "args", "input", "retry", "timeout"];

/// Keys every operation accepts.
const COMMON_KEYS: &[&str] = &[
    "provider",
    "operation",
    "endpoint",
    "region",
    "addressing",
    "auth",
    "anonymous",
    "timeout_seconds",
];

/// Default and ceiling of `max_inline_bytes`.
const DEFAULT_INLINE_BYTES: u64 = 10 * 1024 * 1024;
const MAX_INLINE_BYTES: u64 = 100 * 1024 * 1024;
const DEFAULT_TIMEOUT_SECONDS: u64 = 300;
const MAX_TIMEOUT_SECONDS: u64 = 86_400;
const MAX_PAGE_SIZE: u64 = 1000;

/// The storage service a step talks to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Provider {
    /// Google Cloud Storage (JSON API).
    Gcs,
    /// Amazon S3 or a compatible server (REST API).
    S3,
}

impl Provider {
    /// The `provider:` value.
    pub fn as_str(self) -> &'static str {
        match self {
            Provider::Gcs => "gcs",
            Provider::S3 => "s3",
        }
    }

    /// Parse a `provider:` value (exact spelling).
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "gcs" => Some(Provider::Gcs),
            "s3" => Some(Provider::S3),
            _ => None,
        }
    }

    /// Whether this provider can use the config key `key`.
    pub fn accepts_key(self, key: &str) -> bool {
        match key {
            "project" => self == Provider::Gcs,
            "region" | "addressing" => self == Provider::S3,
            _ => true,
        }
    }
}

/// The eight operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Operation {
    BucketCreate,
    BucketList,
    BucketDelete,
    ObjectPut,
    ObjectGet,
    ObjectList,
    ObjectHead,
    ObjectDelete,
}

impl Operation {
    /// All operations, in documentation order.
    pub const ALL: [Operation; 8] = [
        Operation::BucketCreate,
        Operation::BucketList,
        Operation::BucketDelete,
        Operation::ObjectPut,
        Operation::ObjectGet,
        Operation::ObjectList,
        Operation::ObjectHead,
        Operation::ObjectDelete,
    ];

    /// The canonical (and only) `operation:` value.
    pub fn as_str(self) -> &'static str {
        match self {
            Operation::BucketCreate => "bucket_create",
            Operation::BucketList => "bucket_list",
            Operation::BucketDelete => "bucket_delete",
            Operation::ObjectPut => "object_put",
            Operation::ObjectGet => "object_get",
            Operation::ObjectList => "object_list",
            Operation::ObjectHead => "object_head",
            Operation::ObjectDelete => "object_delete",
        }
    }

    /// Parse an `operation:` value.  There are no aliases; the error lists
    /// the accepted names and does not echo the value.
    pub fn parse(value: &str) -> Result<Self, ToolError> {
        Self::ALL
            .into_iter()
            .find(|op| op.as_str() == value)
            .ok_or_else(|| {
                config_error(format!(
                    "unknown 'operation'; expected one of {}",
                    Self::ALL.map(Self::as_str).join(", ")
                ))
            })
    }

    /// Whether the operation changes state on the server.
    pub fn is_mutation(self) -> bool {
        matches!(
            self,
            Operation::BucketCreate
                | Operation::BucketDelete
                | Operation::ObjectPut
                | Operation::ObjectDelete
        )
    }

    /// The operation's keys besides the ones common to every operation.
    fn specific_keys(self) -> &'static [&'static str] {
        match self {
            Operation::BucketCreate => &["bucket", "project", "location", "exist_ok"],
            Operation::BucketList => &["project", "prefix", "max_results", "page_token"],
            Operation::BucketDelete => &["bucket", "missing_ok"],
            Operation::ObjectPut => &[
                "bucket",
                "key",
                "content",
                "content_format",
                "file_path",
                "content_type",
                "metadata",
                "max_inline_bytes",
            ],
            Operation::ObjectGet => &[
                "bucket",
                "key",
                "content_format",
                "file_path",
                "include_metadata",
                "missing_ok",
                "max_inline_bytes",
            ],
            Operation::ObjectList => {
                &["bucket", "prefix", "delimiter", "max_results", "page_token"]
            }
            Operation::ObjectHead => &["bucket", "key"],
            Operation::ObjectDelete => &["bucket", "key", "missing_ok"],
        }
    }

    /// Whether the operation uses the tool key `key`.
    pub fn accepts_key(self, key: &str) -> bool {
        COMMON_KEYS.contains(&key) || self.specific_keys().contains(&key)
    }

    /// Tool keys that must be set.  `object_put` also needs exactly one of
    /// `content` and `file_path`.
    pub fn required_keys(self) -> &'static [&'static str] {
        match self {
            Operation::BucketList => &["provider", "operation"],
            Operation::BucketCreate | Operation::BucketDelete | Operation::ObjectList => {
                &["provider", "operation", "bucket"]
            }
            _ => &["provider", "operation", "bucket", "key"],
        }
    }
}

/// Reject any key that is neither a tool key nor a framework key.  The error
/// names the key, never its value.  Safe to call on an unrendered config.
pub fn check_keys(config: &Map<String, Value>) -> Result<(), ToolError> {
    match config
        .keys()
        .find(|k| !TOOL_KEYS.contains(&k.as_str()) && !FRAMEWORK_KEYS.contains(&k.as_str()))
    {
        Some(key) => Err(unknown_key(key)),
        None => Ok(()),
    }
}

fn unknown_key(key: &str) -> ToolError {
    let hint = match key {
        "object" | "object_key" | "object_name" => "; did you mean 'key'?",
        "source_path" | "output_path" | "dest_path" | "path" | "file" => {
            "; did you mean 'file_path'?"
        }
        "data" | "body" => "; did you mean 'content'?",
        _ => "",
    };
    config_error(format!("unknown key {}{hint}", printable_key(key)))
}

/// `key` quoted, unless it does not look like a field name.
pub(super) fn printable_key(key: &str) -> String {
    let plain = (1..=64).contains(&key.len())
        && key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'));
    if plain {
        format!("'{key}'")
    } else {
        "(not echoed: not a plain field name)".to_string()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ContentFormat {
    Auto,
    Text,
    Json,
    Base64,
}

impl ContentFormat {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            ContentFormat::Auto => "auto",
            ContentFormat::Text => "text",
            ContentFormat::Json => "json",
            ContentFormat::Base64 => "base64",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Addressing {
    Auto,
    Path,
    Virtual,
}

/// One page of a listing.
pub(super) struct Page {
    pub prefix: Option<String>,
    pub max_results: u64,
    pub token: Option<String>,
}

pub(super) enum PutSource {
    Inline(bytes::Bytes),
    File(PathBuf),
}

pub(super) enum GetDest {
    Inline { format: ContentFormat, max: u64 },
    File(PathBuf),
}

/// A validated operation: impossible combinations cannot be represented.
pub(super) enum Request {
    BucketCreate {
        bucket: String,
        location: Option<String>,
        exist_ok: bool,
    },
    BucketList {
        page: Page,
    },
    BucketDelete {
        bucket: String,
        missing_ok: bool,
    },
    ObjectPut {
        bucket: String,
        key: String,
        source: PutSource,
        content_type: String,
        metadata: BTreeMap<String, String>,
    },
    ObjectGet {
        bucket: String,
        key: String,
        dest: GetDest,
        missing_ok: bool,
        include_metadata: bool,
    },
    ObjectList {
        bucket: String,
        delimiter: Option<String>,
        page: Page,
    },
    ObjectHead {
        bucket: String,
        key: String,
    },
    ObjectDelete {
        bucket: String,
        key: String,
        missing_ok: bool,
    },
}

impl Request {
    pub(super) fn bucket(&self) -> Option<&str> {
        match self {
            Request::BucketList { .. } => None,
            Request::BucketCreate { bucket, .. }
            | Request::BucketDelete { bucket, .. }
            | Request::ObjectPut { bucket, .. }
            | Request::ObjectGet { bucket, .. }
            | Request::ObjectList { bucket, .. }
            | Request::ObjectHead { bucket, .. }
            | Request::ObjectDelete { bucket, .. } => Some(bucket),
        }
    }

    pub(super) fn key(&self) -> Option<&str> {
        match self {
            Request::ObjectPut { key, .. }
            | Request::ObjectGet { key, .. }
            | Request::ObjectHead { key, .. }
            | Request::ObjectDelete { key, .. } => Some(key),
            _ => None,
        }
    }
}

/// The rendered, validated config, before endpoint and credentials.
pub(super) struct Parsed {
    pub provider: Provider,
    pub operation: Operation,
    pub request: Request,
    pub auth: AuthSpec,
    pub endpoint: Option<String>,
    pub project: Option<String>,
    pub region: Option<String>,
    pub addressing: Addressing,
    pub timeout_seconds: u64,
}

/// Validate the keys, render every value once, and validate the result.
pub(super) fn parse(config: &ToolConfig, ctx: &ExecutionContext) -> Result<Parsed, ToolError> {
    let Value::Object(raw) = &config.config else {
        return Err(config_error("the config must be a mapping"));
    };
    check_keys(raw)?;
    if config.auth.is_some() {
        return Err(config_error(
            "set 'auth' in the step's config; ToolConfig.auth is not used by this kind",
        ));
    }
    let mut fields = Fields(render(raw, ctx)?);

    let provider = Provider::parse(&fields.required_text("provider")?)
        .ok_or_else(|| config_error("unknown 'provider'; expected 'gcs' or 's3'"))?;
    let operation = Operation::parse(&fields.required_text("operation")?)?;
    fields.reject_unused(provider, operation)?;

    let auth = match (fields.0.remove("auth"), fields.present_bool("anonymous")?) {
        (Some(_), Some(true)) => {
            return Err(config_error("'anonymous: true' cannot be used with 'auth'"))
        }
        (None, Some(true)) => AuthSpec::anonymous(),
        (Some(auth), _) => auth::parse(provider, auth)?,
        (None, _) => AuthSpec::Ambient,
    };

    let timeout_seconds = timeout_seconds(&mut fields, config.timeout)?;
    let endpoint = fields.present_text("endpoint")?;
    let project = fields.text("project")?;
    if project.as_deref().is_some_and(has_control) {
        return Err(config_error("'project' contains a control character"));
    }
    let region = fields.text("region")?;
    let addressing = match fields.text("addressing")?.as_deref() {
        None | Some("auto") => Addressing::Auto,
        Some("path") => Addressing::Path,
        Some("virtual") => Addressing::Virtual,
        Some(_) => {
            return Err(config_error(
                "'addressing' must be 'auto', 'path' or 'virtual'",
            ))
        }
    };
    let request = request(provider, operation, &mut fields)?;
    Ok(Parsed {
        provider,
        operation,
        request,
        auth,
        endpoint,
        project,
        region,
        addressing,
        timeout_seconds,
    })
}

/// Render the tool's own keys, each exactly once.  A failure becomes fixed
/// text: MiniJinja's message can quote the template source.
fn render(
    raw: &Map<String, Value>,
    ctx: &ExecutionContext,
) -> Result<Map<String, Value>, ToolError> {
    let engine = TemplateEngine::new();
    let vars = TemplateEngine::build_context_with_overlay(&ctx.variables, ctx.template_metadata());
    raw.iter()
        .filter(|(k, _)| TOOL_KEYS.contains(&k.as_str()) || *k == "timeout")
        .map(|(k, v)| {
            let v = engine.render_text_tree_with(v, &vars).map_err(|_| {
                ToolError::Template(format!(
                    "{OBJECT_STORE_KIND} '{k}' failed to render (the template and the error \
                     detail are not echoed)"
                ))
            })?;
            Ok((k.clone(), v))
        })
        .collect()
}

fn request(provider: Provider, operation: Operation, f: &mut Fields) -> Result<Request, ToolError> {
    let bucket = match operation {
        Operation::BucketList => String::new(),
        _ => bucket_name(f.required_text("bucket")?)?,
    };
    let key = if operation.accepts_key("key") {
        object_key(f.required_text("key")?)?
    } else {
        String::new()
    };
    Ok(match operation {
        Operation::BucketCreate => Request::BucketCreate {
            bucket,
            location: f.text("location")?.map(location).transpose()?,
            exist_ok: f.bool("exist_ok")?.unwrap_or(false),
        },
        Operation::BucketList => Request::BucketList { page: page(f)? },
        Operation::BucketDelete => Request::BucketDelete {
            bucket,
            missing_ok: f.bool("missing_ok")?.unwrap_or(false),
        },
        Operation::ObjectPut => {
            let (source, default_type) = put_source(f)?;
            let content_type = match f.text("content_type")? {
                Some(t) if t.bytes().all(|b| matches!(b, b' '..=b'~')) => t.trim().to_string(),
                Some(_) => {
                    return Err(config_error("'content_type' must be printable ASCII"));
                }
                None => default_type.to_string(),
            };
            Request::ObjectPut {
                bucket,
                key,
                source,
                content_type,
                metadata: metadata(f)?,
            }
        }
        Operation::ObjectGet => Request::ObjectGet {
            bucket,
            key,
            dest: get_dest(f)?,
            missing_ok: f.bool("missing_ok")?.unwrap_or(false),
            include_metadata: f.bool("include_metadata")?.unwrap_or(false),
        },
        Operation::ObjectList => Request::ObjectList {
            bucket,
            delimiter: f.text("delimiter")?,
            page: page(f)?,
        },
        Operation::ObjectHead => Request::ObjectHead { bucket, key },
        Operation::ObjectDelete => {
            let missing_ok = f.bool("missing_ok")?.unwrap_or(true);
            if !missing_ok && provider == Provider::S3 {
                return Err(config_error(
                    "'missing_ok: false' is not supported for object_delete with provider s3: \
                     S3 does not report whether the key existed",
                ));
            }
            Request::ObjectDelete {
                bucket,
                key,
                missing_ok,
            }
        }
    })
}

fn page(f: &mut Fields) -> Result<Page, ToolError> {
    Ok(Page {
        prefix: f.text("prefix")?,
        max_results: f
            .int("max_results", 1, MAX_PAGE_SIZE)?
            .unwrap_or(MAX_PAGE_SIZE),
        token: f.text("page_token")?,
    })
}

fn timeout_seconds(f: &mut Fields, typed: Option<u64>) -> Result<u64, ToolError> {
    let own = f.int("timeout_seconds", 1, MAX_TIMEOUT_SECONDS)?;
    // A pipeline task keeps the step `timeout` inside its config.
    let inner = f.int("timeout", 1, MAX_TIMEOUT_SECONDS)?;
    if typed.is_some_and(|t| !(1..=MAX_TIMEOUT_SECONDS).contains(&t)) {
        return Err(int_error("timeout", 1, MAX_TIMEOUT_SECONDS));
    }
    let mut set = [own, inner, typed].into_iter().flatten();
    let first = set.next().unwrap_or(DEFAULT_TIMEOUT_SECONDS);
    if set.any(|other| other != first) {
        return Err(config_error(
            "'timeout_seconds' and the step's 'timeout' differ; set only one",
        ));
    }
    Ok(first)
}

fn inline_limit(f: &mut Fields) -> Result<Option<u64>, ToolError> {
    f.int("max_inline_bytes", 1, MAX_INLINE_BYTES)
}

fn content_format(f: &mut Fields) -> Result<ContentFormat, ToolError> {
    match f.text("content_format")?.as_deref() {
        None | Some("auto") => Ok(ContentFormat::Auto),
        Some("text") => Ok(ContentFormat::Text),
        Some("json") => Ok(ContentFormat::Json),
        Some("base64") => Ok(ContentFormat::Base64),
        Some(_) => Err(config_error(
            "'content_format' must be 'auto', 'text', 'json' or 'base64'",
        )),
    }
}

/// `content_format` and `max_inline_bytes` describe an inline payload only.
fn check_file_transfer(format: ContentFormat, max: Option<u64>) -> Result<(), ToolError> {
    if format != ContentFormat::Auto {
        return Err(config_error(
            "'content_format' cannot be used with 'file_path'",
        ));
    }
    if max.is_some() {
        return Err(config_error(
            "'max_inline_bytes' cannot be used with 'file_path'",
        ));
    }
    Ok(())
}

fn put_source(f: &mut Fields) -> Result<(PutSource, &'static str), ToolError> {
    let format = content_format(f)?;
    let max = inline_limit(f)?;
    let content = f.0.remove("content");
    match (content, f.present_text("file_path")?) {
        (Some(_), Some(_)) => Err(config_error(
            "object_put takes 'content' or 'file_path', not both",
        )),
        (None, None) => Err(config_error("object_put needs 'content' or 'file_path'")),
        (None, Some(path)) => {
            check_file_transfer(format, max)?;
            let path = PathBuf::from(path);
            let content_type = super::payload::content_type_for(&path);
            Ok((PutSource::File(path), content_type))
        }
        (Some(content), None) => {
            let (bytes, content_type) = super::payload::encode(content, format)?;
            let max = max.unwrap_or(DEFAULT_INLINE_BYTES);
            if bytes.len() as u64 > max {
                return Err(config_error(format!(
                    "'content' is larger than max_inline_bytes ({max}); use 'file_path'"
                )));
            }
            Ok((PutSource::Inline(bytes.into()), content_type))
        }
    }
}

fn get_dest(f: &mut Fields) -> Result<GetDest, ToolError> {
    let format = content_format(f)?;
    let max = inline_limit(f)?;
    match f.present_text("file_path")? {
        Some(path) => {
            check_file_transfer(format, max)?;
            Ok(GetDest::File(PathBuf::from(path)))
        }
        None => Ok(GetDest::Inline {
            format,
            max: max.unwrap_or(DEFAULT_INLINE_BYTES),
        }),
    }
}

/// User metadata: lower-case names, printable ASCII values.  The limits are
/// the same for both providers so a playbook stays portable, and a value
/// S3's canonical form would change is refused.
fn metadata(f: &mut Fields) -> Result<BTreeMap<String, String>, ToolError> {
    let map = match f.0.remove("metadata") {
        None | Some(Value::Null) => return Ok(BTreeMap::new()),
        Some(Value::String(s)) if s.trim().is_empty() => return Ok(BTreeMap::new()),
        Some(Value::Object(map)) => map,
        Some(_) => return Err(config_error("'metadata' must be a mapping")),
    };
    let mut out = BTreeMap::new();
    for (name, value) in map {
        let shown = printable_key(&name);
        let name = name.to_ascii_lowercase();
        if !(1..=128).contains(&name.len())
            || !name
                .bytes()
                .all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'_' | b'-'))
        {
            return Err(config_error(format!(
                "metadata name {shown} is invalid: use 1 to 128 characters of [a-z0-9_-]"
            )));
        }
        let value = match value {
            Value::String(s) => s,
            Value::Number(n) => n.to_string(),
            Value::Bool(b) => b.to_string(),
            _ => {
                return Err(config_error(format!(
                    "metadata value of {shown} must be a string, number or boolean"
                )))
            }
        };
        if !value.bytes().all(|b| matches!(b, b' '..=b'~'))
            || value.trim() != value
            || value.contains("  ")
        {
            return Err(config_error(format!(
                "metadata value of {shown} must be printable ASCII without leading, trailing \
                 or repeated spaces"
            )));
        }
        if out.insert(name, value).is_some() {
            return Err(config_error(format!(
                "metadata name {shown} is given twice (names are case-insensitive)"
            )));
        }
    }
    Ok(out)
}

/// Looser than either provider's rules: only guarantees a safe path segment
/// and host label prefix.
fn bucket_name(name: String) -> Result<String, ToolError> {
    let edge = |b: Option<&u8>| b.is_some_and(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9'));
    let bytes = name.as_bytes();
    if (3..=222).contains(&bytes.len())
        && edge(bytes.first())
        && edge(bytes.last())
        && bytes
            .iter()
            .all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'.' | b'_' | b'-'))
        && !name.contains("..")
    {
        Ok(name)
    } else {
        Err(config_error(
            "'bucket' is invalid: use 3 to 222 characters of [a-z0-9._-], starting and ending \
             with a letter or digit, without '..'",
        ))
    }
}

fn object_key(key: String) -> Result<String, ToolError> {
    if key.len() > 1024 {
        return Err(config_error("'key' is longer than 1024 bytes"));
    }
    if key.contains(['\r', '\n', '\0']) {
        return Err(config_error("'key' contains CR, LF or NUL"));
    }
    // URL parsers resolve these segments, even percent-encoded, which would
    // address a different object.
    if key.split('/').any(|segment| matches!(segment, "." | "..")) {
        return Err(config_error("'key' must not contain a '.' or '..' segment"));
    }
    Ok(key)
}

fn location(location: String) -> Result<String, ToolError> {
    if location.len() <= 64
        && location
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    {
        Ok(location)
    } else {
        Err(config_error(
            "'location' is invalid: use at most 64 characters of [A-Za-z0-9-]",
        ))
    }
}

pub(super) fn has_control(s: &str) -> bool {
    s.chars().any(char::is_control)
}

fn int_error(key: &str, min: u64, max: u64) -> ToolError {
    config_error(format!("'{key}' must be an integer from {min} to {max}"))
}

/// Rendered fields; each getter takes the field out.
struct Fields(Map<String, Value>);

impl Fields {
    /// A key the operation or provider cannot use is an error, unless it is
    /// blank: a template that switches providers can blank it.
    fn reject_unused(&mut self, provider: Provider, operation: Operation) -> Result<(), ToolError> {
        self.0.retain(|key, value| {
            let used = provider.accepts_key(key) && operation.accepts_key(key);
            let blank = match value {
                Value::Null => key != "content",
                Value::String(s) => s.trim().is_empty(),
                _ => false,
            };
            used || !blank || key == "timeout"
        });
        for key in self.0.keys().filter(|k| *k != "timeout") {
            if !provider.accepts_key(key) {
                return Err(config_error(format!(
                    "'{key}' is not used by provider {}",
                    provider.as_str()
                )));
            }
            if !operation.accepts_key(key) {
                return Err(config_error(format!(
                    "'{key}' is not used by operation {}",
                    operation.as_str()
                )));
            }
        }
        Ok(())
    }

    /// Text as given; a number is converted.  Null is `None`.
    fn raw_text(&mut self, key: &str) -> Result<Option<String>, ToolError> {
        match self.0.remove(key) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::String(s)) => Ok(Some(s)),
            Some(Value::Number(n)) => Ok(Some(n.to_string())),
            Some(_) => Err(config_error(format!("'{key}' must be a string"))),
        }
    }

    /// Optional text where blank means unset.
    fn text(&mut self, key: &str) -> Result<Option<String>, ToolError> {
        Ok(self.raw_text(key)?.filter(|s| !s.trim().is_empty()))
    }

    /// Optional text where an explicit blank or null is an error: a template
    /// that rendered to nothing must not change the target.
    fn present_text(&mut self, key: &str) -> Result<Option<String>, ToolError> {
        if !self.0.contains_key(key) {
            return Ok(None);
        }
        self.required_text(key).map(Some)
    }

    fn required_text(&mut self, key: &str) -> Result<String, ToolError> {
        let given = self.0.contains_key(key);
        self.text(key)?.ok_or_else(|| {
            config_error(if given {
                format!("'{key}' is blank")
            } else {
                format!("'{key}' is required")
            })
        })
    }

    fn bool(&mut self, key: &str) -> Result<Option<bool>, ToolError> {
        match self.0.remove(key) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::Bool(b)) => Ok(Some(b)),
            Some(Value::String(s)) => match s.trim().to_ascii_lowercase().as_str() {
                "" => Ok(None),
                "true" => Ok(Some(true)),
                "false" => Ok(Some(false)),
                _ => Err(config_error(format!("'{key}' must be true or false"))),
            },
            Some(_) => Err(config_error(format!("'{key}' must be true or false"))),
        }
    }

    /// [`bool`](Self::bool) where an explicit blank or null is an error.
    fn present_bool(&mut self, key: &str) -> Result<Option<bool>, ToolError> {
        let given = self.0.contains_key(key);
        match self.bool(key)? {
            None if given => Err(config_error(format!("'{key}' is blank"))),
            value => Ok(value),
        }
    }

    fn int(&mut self, key: &str, min: u64, max: u64) -> Result<Option<u64>, ToolError> {
        let value = match self.0.remove(key) {
            None | Some(Value::Null) => return Ok(None),
            Some(Value::Number(n)) => n.as_u64(),
            Some(Value::String(s)) if s.trim().is_empty() => return Ok(None),
            Some(Value::String(s)) => s.trim().parse().ok(),
            Some(_) => None,
        };
        value
            .filter(|n| (min..=max).contains(n))
            .map(Some)
            .ok_or_else(|| int_error(key, min, max))
    }
}
