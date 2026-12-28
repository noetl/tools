//! Endpoint choice, the credential rules that depend on it, and S3 URLs.

use reqwest::Url;

use super::auth::{self, AuthSpec, Credentials};
use super::config::{Addressing, Parsed, Provider};
use super::config_error;
use crate::context::ExecutionContext;
use crate::error::ToolError;
use crate::http_endpoint::{
    check_endpoint, is_google_api_host, normalize_endpoint, percent_encode,
};

/// Environment lookup, injected so tests need not change the process.
pub(super) type Env<'a> = &'a dyn Fn(&str) -> Option<String>;

const GCS_DEFAULT: &str = "https://storage.googleapis.com";
const GCS_EMULATOR_VAR: &str = "STORAGE_EMULATOR_HOST";

/// Where the endpoint came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndpointSource {
    /// The step's `endpoint`.
    Step,
    /// `STORAGE_EMULATOR_HOST` (GCS only).
    EmulatorEnv,
    /// `AWS_ENDPOINT_URL_S3` or `AWS_ENDPOINT_URL` (S3 only).
    AwsEnv,
    /// `endpoint` in the `auth` map or credential document.
    Credential,
    /// The provider's public endpoint.
    Default,
}

impl EndpointSource {
    /// `endpoint_source` in results.
    pub fn as_str(self) -> &'static str {
        match self {
            EndpointSource::Step => "step",
            EndpointSource::EmulatorEnv => "emulator_env",
            EndpointSource::AwsEnv => "aws_env",
            EndpointSource::Credential => "credential",
            EndpointSource::Default => "default",
        }
    }
}

/// Where to send requests, and as whom.
pub(super) struct Target {
    pub provider: Provider,
    /// The endpoint without a trailing slash; may include a base path.
    pub base: String,
    pub url: Url,
    pub source: EndpointSource,
    pub credentials: Credentials,
    /// S3 signing region.
    pub region: String,
    pub addressing: Addressing,
    /// GCS project, when one is known.
    pub project: Option<String>,
}

/// Apply the endpoint precedence and credential rules.  Does no I/O.
pub(super) fn resolve(
    parsed: &Parsed,
    ctx: &ExecutionContext,
    env: Env<'_>,
) -> Result<Target, ToolError> {
    match parsed.provider {
        Provider::Gcs => resolve_gcs(parsed, ctx, env),
        Provider::S3 => resolve_s3(parsed, ctx, env),
    }
}

fn set_env(env: Env<'_>, name: &str) -> Option<String> {
    env(name).filter(|v| !v.trim().is_empty())
}

/// Normalise an endpoint; `what` names its origin in the error, which never
/// contains the value.
fn normalize(raw: &str, what: &str) -> Result<Url, ToolError> {
    normalize_endpoint(raw.trim())
        .and_then(|base| check_endpoint(&base))
        .map_err(|_| {
            config_error(format!(
                "{what} is invalid: expected http(s)://host[:port][/path] with no userinfo, \
                 query or fragment"
            ))
        })
}

fn resolve_gcs(parsed: &Parsed, ctx: &ExecutionContext, env: Env<'_>) -> Result<Target, ToolError> {
    let provider = Provider::Gcs;
    let env_project =
        || set_env(env, "GOOGLE_CLOUD_PROJECT").or_else(|| set_env(env, "GCLOUD_PROJECT"));
    let target = |url: Url, source, credentials, project| Target {
        provider,
        base: url.as_str().trim_end_matches('/').to_string(),
        url,
        source,
        credentials,
        region: String::new(),
        addressing: Addressing::Path,
        project,
    };

    // Emulator mode: `auth` had its shape checked, and that is all.  No
    // alias lookup, no key file, no ambient credentials.
    if parsed.endpoint.is_none() {
        if let Some(host) = set_env(env, GCS_EMULATOR_VAR) {
            let url = normalize(&host, GCS_EMULATOR_VAR)?;
            check_gcs_url(&url, GCS_EMULATOR_VAR)?;
            let project = parsed
                .project
                .clone()
                .or_else(env_project)
                .or_else(|| Some("test-project".into()));
            return Ok(target(
                url,
                EndpointSource::EmulatorEnv,
                Credentials::Anonymous,
                project,
            ));
        }
    }

    let literal = parsed.auth.clone().resolve(provider, ctx, env)?;
    let auth_endpoint = literal.as_ref().and_then(|l| l.endpoint.as_deref());
    let (raw, source) = match (&parsed.endpoint, auth_endpoint) {
        (Some(step), _) => (step.as_str(), EndpointSource::Step),
        (None, Some(endpoint)) => (endpoint, EndpointSource::Credential),
        (None, None) => (GCS_DEFAULT, EndpointSource::Default),
    };
    let what = match source {
        EndpointSource::Credential => "'auth.endpoint'",
        _ => "'endpoint'",
    };
    let url = normalize(raw, what)?;
    check_gcs_url(&url, what)?;

    let plaintext = url.scheme() == "http";
    let google = is_google_api_host(url.host_str().unwrap_or_default());
    let credentials =
        match literal.as_ref().map(|l| &l.credentials) {
            Some(Credentials::Anonymous) => Credentials::Anonymous,
            Some(_) if plaintext => return Err(config_error(
                "credentials are never sent to a plaintext http:// GCS endpoint; use https://, \
                 or remove 'auth' (or set mode: none) for an emulator",
            )),
            Some(given) => given.clone(),
            None if plaintext => Credentials::Anonymous,
            None if google => Credentials::GcpAdc,
            None => {
                return Err(config_error(
                    "a custom https:// GCS endpoint needs explicit 'auth' (or mode: none); \
                 ambient credentials are only sent to *.googleapis.com",
                ))
            }
        };
    let project = parsed
        .project
        .clone()
        .or_else(|| literal.and_then(|l| l.project))
        .or_else(env_project)
        .or_else(|| plaintext.then(|| "test-project".to_string()));
    Ok(target(url, source, credentials, project))
}

fn check_gcs_url(url: &Url, what: &str) -> Result<(), ToolError> {
    if url.scheme() == "http" && is_google_api_host(url.host_str().unwrap_or_default()) {
        return Err(config_error(format!(
            "{what} must use https:// for *.googleapis.com"
        )));
    }
    if url.path().contains("/storage/v1") {
        return Err(config_error(format!(
            "{what} must be the server root, without the /storage/v1 API path"
        )));
    }
    Ok(())
}

fn resolve_s3(parsed: &Parsed, ctx: &ExecutionContext, env: Env<'_>) -> Result<Target, ToolError> {
    let literal = parsed.auth.clone().resolve(Provider::S3, ctx, env)?;
    let region = parsed
        .region
        .clone()
        .or_else(|| literal.as_ref().and_then(|l| l.region.clone()))
        .or_else(|| set_env(env, "AWS_REGION"))
        .or_else(|| set_env(env, "AWS_DEFAULT_REGION"))
        .unwrap_or_else(|| "us-east-1".into());
    if !is_region(&region) {
        return Err(config_error(
            "the S3 region is invalid: use 1 to 64 characters of [a-z0-9-]",
        ));
    }

    let ignore_env = set_env(env, "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS")
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("true"));
    let aws_env = |name: &str| set_env(env, name).filter(|_| !ignore_env);
    let auth_endpoint = literal.as_ref().and_then(|l| l.endpoint.clone());
    let (url, source) = if let Some(step) = &parsed.endpoint {
        (normalize(step, "'endpoint'")?, EndpointSource::Step)
    } else if let Some(endpoint) = auth_endpoint {
        (
            normalize(&endpoint, "'auth.endpoint'")?,
            EndpointSource::Credential,
        )
    } else if let Some(endpoint) = aws_env("AWS_ENDPOINT_URL_S3") {
        (
            normalize(&endpoint, "AWS_ENDPOINT_URL_S3")?,
            EndpointSource::AwsEnv,
        )
    } else if let Some(endpoint) = aws_env("AWS_ENDPOINT_URL") {
        (
            normalize(&endpoint, "AWS_ENDPOINT_URL")?,
            EndpointSource::AwsEnv,
        )
    } else {
        if region == "auto" {
            return Err(config_error("region 'auto' needs an explicit 'endpoint'"));
        }
        let suffix = if region.starts_with("cn-") { ".cn" } else { "" };
        (
            normalize(
                &format!("https://s3.{region}.amazonaws.com{suffix}"),
                "the S3 endpoint",
            )?,
            EndpointSource::Default,
        )
    };

    // Signed on any endpoint: MinIO and RustFS normally use plain HTTP.
    let credentials = match literal {
        Some(literal) => literal.credentials,
        None => Credentials::Env(auth::s3_env_keys(env)?),
    };
    let addressing = s3_addressing(parsed.addressing, parsed.request.bucket(), &url, source)?;
    Ok(Target {
        provider: Provider::S3,
        base: url.as_str().trim_end_matches('/').to_string(),
        url,
        source,
        credentials,
        region,
        addressing,
        project: None,
    })
}

pub(super) fn is_region(s: &str) -> bool {
    (1..=64).contains(&s.len())
        && s.bytes()
            .all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'-'))
}

/// Settle `auto`: virtual-hosted on the AWS endpoint for a bucket that is one
/// DNS label, path-style everywhere else.
fn s3_addressing(
    wanted: Addressing,
    bucket: Option<&str>,
    url: &Url,
    source: EndpointSource,
) -> Result<Addressing, ToolError> {
    let Some(bucket) = bucket else {
        return Ok(Addressing::Path);
    };
    let label = bucket.len() <= 63 && !bucket.contains(['.', '_']);
    match wanted {
        Addressing::Path => Ok(Addressing::Path),
        Addressing::Auto if source == EndpointSource::Default && label => Ok(Addressing::Virtual),
        Addressing::Auto => Ok(Addressing::Path),
        Addressing::Virtual if !label => Err(config_error(
            "'addressing: virtual' needs a bucket name that is one DNS label (at most 63 \
             characters, no '.' or '_')",
        )),
        Addressing::Virtual if url.domain().is_none() => Err(config_error(
            "'addressing: virtual' cannot be used with an IP-address endpoint",
        )),
        Addressing::Virtual => Ok(Addressing::Virtual),
    }
}

impl Target {
    /// Append an already encoded `path` to `base`.  Fails if the URL parser
    /// changed it, because that would address something else.
    fn join(base: &str, path: &str) -> Result<Url, ToolError> {
        let text = format!("{base}{path}");
        Url::parse(&text)
            .ok()
            .filter(|url| url.as_str() == text)
            .ok_or_else(|| config_error("the request URL could not be built from this endpoint"))
    }

    /// A GCS JSON API URL.
    pub(super) fn gcs_url(&self, path: &str) -> Result<Url, ToolError> {
        Self::join(&self.base, path)
    }

    /// The S3 URL of the service, a bucket or an object.
    pub(super) fn s3_url(&self, bucket: Option<&str>, key: Option<&str>) -> Result<Url, ToolError> {
        let key = key.map(|k| percent_encode(k, true)).unwrap_or_default();
        let Some(bucket) = bucket else {
            return Self::join(&self.base, "/");
        };
        if self.addressing == Addressing::Virtual {
            let (scheme, rest) = self.base.split_once("://").unwrap_or(("https", &self.base));
            return Self::join(&format!("{scheme}://{bucket}.{rest}"), &format!("/{key}"));
        }
        if key.is_empty() {
            Self::join(&self.base, &format!("/{bucket}"))
        } else {
            Self::join(&self.base, &format!("/{bucket}/{key}"))
        }
    }

    /// The host requests for `bucket` go to.
    pub(super) fn host(&self, bucket: Option<&str>) -> Result<String, ToolError> {
        let url = match self.provider {
            Provider::Gcs => self.url.clone(),
            Provider::S3 => self.s3_url(bucket, None)?,
        };
        Ok(url.host_str().unwrap_or_default().to_string())
    }
}

/// Whether `auth` in this config names an alias the caller has to resolve.
pub(super) fn needs_alias(parsed: &Parsed, env: Env<'_>) -> Option<String> {
    let emulator = parsed.provider == Provider::Gcs
        && parsed.endpoint.is_none()
        && set_env(env, GCS_EMULATOR_VAR).is_some();
    match &parsed.auth {
        AuthSpec::Alias(alias) if !emulator => Some(alias.expose().to_string()),
        _ => None,
    }
}
