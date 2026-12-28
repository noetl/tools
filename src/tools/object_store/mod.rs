//! `kind: object_store` — buckets and objects on Google Cloud Storage and
//! S3-compatible stores.
//!
//! One kind with an explicit `provider: gcs | s3` and eight operations.  The
//! tool talks HTTP directly (GCS JSON API, S3 REST with SigV4); it is not the
//! `object_store` crate, and it is unrelated to the NATS object-store
//! operations of `kind: nats`.  See `docs/object-store.md`.
//!
//! Contract with callers:
//!
//! * The tool renders its own config, exactly once.  A caller that renders
//!   first must escape template markers in its output; `task_sequence` passes
//!   the config through raw.
//! * `auth` stays in [`ToolConfig::config`].  A string is an alias, looked up
//!   in [`ExecutionContext::secrets`]; a map is literal values.
//! * [`plan`] reports, without I/O, the host and local files an execution
//!   would use, for a caller that restricts them.
//! * A create, put or delete that may have reached the server without a clear
//!   answer is [`ToolError::AmbiguousSideEffect`], which is never retried.

// A build without one provider still compiles the shared validation.
#![cfg_attr(not(all(feature = "gcs", feature = "s3")), allow(dead_code))]

mod auth;
mod client;
mod config;
mod endpoint;
#[cfg(feature = "gcs")]
mod gcs;
mod payload;
mod response;
#[cfg(feature = "s3")]
mod s3;
#[cfg(feature = "gcs")]
mod token;
#[cfg(feature = "s3")]
mod xml;

#[cfg(test)]
mod tests;

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use async_trait::async_trait;

use self::auth::Credentials;
use self::config::{GetDest, Parsed, PutSource, Request};
use self::endpoint::Target;
use self::response::{Call, Outcome};
use crate::context::ExecutionContext;
use crate::error::ToolError;
use crate::registry::{Tool, ToolConfig, OBJECT_STORE_KIND};
use crate::result::ToolResult;

pub use self::auth::{AUTH_KEYS, AUTH_MODES};
pub use self::client::ObjectStoreClient;
pub use self::config::{check_keys, Operation, Provider, FRAMEWORK_KEYS, TOOL_KEYS};
pub use self::endpoint::EndpointSource;

fn config_error(message: impl std::fmt::Display) -> ToolError {
    ToolError::Configuration(format!("{OBJECT_STORE_KIND}: {message}"))
}

type EnvLookup = Arc<dyn Fn(&str) -> Option<String> + Send + Sync>;

/// The `object_store` tool.
///
/// The HTTP client and the token cache belong to the instance: pooled
/// connections are bound to the Tokio runtime that opened them, so a caller
/// with several runtimes needs one instance per runtime.
pub struct ObjectStoreTool {
    client: OnceLock<ObjectStoreClient>,
    env: EnvLookup,
    #[cfg(feature = "gcs")]
    tokens: token::Tokens,
}

impl ObjectStoreTool {
    /// Create the tool.  No I/O; the HTTP client is built on first use.
    pub fn new() -> Self {
        Self {
            client: OnceLock::new(),
            env: Arc::new(|name| std::env::var(name).ok()),
            #[cfg(feature = "gcs")]
            tokens: token::Tokens::default(),
        }
    }

    /// Create the tool with a customized client.  [`ObjectStoreClient`] keeps
    /// the settings the tool relies on in force.
    pub fn with_client(client: ObjectStoreClient) -> Self {
        let tool = Self::new();
        let _ = tool.client.set(client);
        tool
    }

    /// Replace the environment lookup used for endpoints, regions, projects
    /// and S3 keys.  Application Default Credentials still read the process
    /// environment.
    pub fn with_env(
        mut self,
        env: impl Fn(&str) -> Option<String> + Send + Sync + 'static,
    ) -> Self {
        self.env = Arc::new(env);
        self
    }

    fn client(&self) -> Result<&ObjectStoreClient, ToolError> {
        if let Some(client) = self.client.get() {
            return Ok(client);
        }
        let client = ObjectStoreClient::new(|builder| builder)?;
        Ok(self.client.get_or_init(|| client))
    }

    async fn attempt(
        &self,
        operation: Operation,
        request: Request,
        target: &Target,
        unsettled: &Arc<AtomicBool>,
    ) -> Result<Outcome, ToolError> {
        let bucket = request.bucket().map(str::to_string);
        let key = request.key().map(str::to_string);
        let mut call = Call {
            client: self.client()?,
            target,
            operation,
            bucket: bucket.as_deref(),
            key: key.as_deref(),
            unsettled,
            secrets: Vec::new(),
        };
        if let Credentials::Static(keys) | Credentials::Env(keys) = &target.credentials {
            call.secrets = [&keys.access_key_id, &keys.secret_access_key]
                .into_iter()
                .chain(&keys.session_token)
                .cloned()
                .collect();
        }
        match target.provider {
            #[cfg(feature = "gcs")]
            Provider::Gcs => {
                let token = self.tokens.bearer(&target.credentials).await?;
                call.secrets.extend(token.clone());
                gcs::Gcs { call: &call, token }.run(request).await
            }
            #[cfg(feature = "s3")]
            Provider::S3 => s3::S3 { call: &call }.run(request).await,
            #[cfg(not(all(feature = "gcs", feature = "s3")))]
            provider => Err(not_compiled(provider)),
        }
    }
}

impl Default for ObjectStoreTool {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg_attr(all(feature = "gcs", feature = "s3"), allow(dead_code))]
fn not_compiled(provider: Provider) -> ToolError {
    let name = provider.as_str();
    config_error(format!(
        "provider {name} is not available in this build; rebuild with --features {name}"
    ))
}

/// Parse the config, refusing a provider this build lacks.
fn parse(config: &ToolConfig, ctx: &ExecutionContext) -> Result<Parsed, ToolError> {
    let parsed = config::parse(config, ctx)?;
    match parsed.provider {
        #[cfg(not(feature = "gcs"))]
        Provider::Gcs => Err(not_compiled(Provider::Gcs)),
        #[cfg(not(feature = "s3"))]
        Provider::S3 => Err(not_compiled(Provider::S3)),
        #[allow(unreachable_patterns)]
        _ => Ok(parsed),
    }
}

#[async_trait]
impl Tool for ObjectStoreTool {
    fn name(&self) -> &'static str {
        OBJECT_STORE_KIND
    }

    async fn execute(
        &self,
        config: &ToolConfig,
        ctx: &ExecutionContext,
    ) -> Result<ToolResult, ToolError> {
        let parsed = parse(config, ctx)?;
        let target = endpoint::resolve(&parsed, ctx, &*self.env)?;
        let Parsed {
            provider,
            operation,
            request,
            timeout_seconds,
            ..
        } = parsed;
        let bucket = request.bucket().unwrap_or_default().to_string();

        let started = Instant::now();
        let unsettled = Arc::new(AtomicBool::new(false));
        let outcome = tokio::time::timeout(
            Duration::from_secs(timeout_seconds),
            self.attempt(operation, request, &target, &unsettled),
        )
        .await
        .unwrap_or_else(|_| {
            Err(response::timed_out(
                provider,
                operation,
                timeout_seconds,
                unsettled.load(Ordering::SeqCst),
            ))
        });
        let elapsed = started.elapsed().as_millis() as u64;
        let data = outcome.as_ref().ok().and_then(|o| o.result.data.as_ref());
        let field = |name: &str| data.and_then(|d| d.get(name)).and_then(|v| v.as_u64());
        tracing::debug!(
            provider = provider.as_str(),
            operation = operation.as_str(),
            bucket = %bucket,
            status = field("status_code"),
            bytes = field("size"),
            duration_ms = elapsed,
            "object_store: finished"
        );

        let Outcome { result, rename } = outcome?;
        if let Some((temp, dest)) = rename {
            payload::persist(temp, &dest)?;
        }
        Ok(result.with_duration(elapsed))
    }
}

/// How an operation uses its `file_path`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileAccess {
    /// `object_put` reads the file.
    Read,
    /// `object_get` replaces the file, creating parent directories.
    Write,
}

/// What executing a config would contact and touch.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Plan {
    pub provider: Provider,
    pub operation: Operation,
    /// The host storage requests go to, without a port (IPv6 in brackets).
    /// For virtual-hosted S3 it includes the bucket.  Token requests to
    /// Google are not part of the plan.
    pub host: String,
    pub endpoint_source: EndpointSource,
    /// `anonymous`, `bearer`, `service_account`, `gcp_adc`, `static` or `env`.
    pub auth_mode: &'static str,
    /// The step's `file_path`, exactly as the tool would open it.
    pub file: Option<(PathBuf, FileAccess)>,
    /// `auth.service_account_file`, which would be read.
    pub service_account_file: Option<PathBuf>,
}

/// Validate a config and report what executing it would contact, using the
/// same code as [`ObjectStoreTool`] and without any I/O.
///
/// `ctx` must already hold the credential named by [`credential_alias`],
/// because a credential document can carry the endpoint.  `env` must be the
/// lookup the tool itself will use.
pub fn plan(
    config: &ToolConfig,
    ctx: &ExecutionContext,
    env: &dyn Fn(&str) -> Option<String>,
) -> Result<Plan, ToolError> {
    plan_parsed(&parse(config, ctx)?, ctx, env)
}

fn plan_parsed(
    parsed: &Parsed,
    ctx: &ExecutionContext,
    env: &dyn Fn(&str) -> Option<String>,
) -> Result<Plan, ToolError> {
    let target = endpoint::resolve(parsed, ctx, env)?;
    let file = match &parsed.request {
        Request::ObjectPut {
            source: PutSource::File(path),
            ..
        } => Some((path.clone(), FileAccess::Read)),
        Request::ObjectGet {
            dest: GetDest::File(path),
            ..
        } => Some((path.clone(), FileAccess::Write)),
        _ => None,
    };
    let service_account_file = match &target.credentials {
        Credentials::ServiceAccountFile(path) => Some(path.clone()),
        _ => None,
    };
    Ok(Plan {
        provider: parsed.provider,
        operation: parsed.operation,
        host: target.host(parsed.request.bucket())?,
        endpoint_source: target.source,
        auth_mode: target.credentials.mode(),
        file,
        service_account_file,
    })
}

/// The credential alias the caller must put into
/// [`ExecutionContext::secrets`] before [`plan`] or an execution.  `None` for
/// literal or ambient credentials, and when `STORAGE_EMULATOR_HOST` applies,
/// where no credential is looked up.
pub fn credential_alias(
    config: &ToolConfig,
    ctx: &ExecutionContext,
    env: &dyn Fn(&str) -> Option<String>,
) -> Result<Option<String>, ToolError> {
    Ok(endpoint::needs_alias(&parse(config, ctx)?, env))
}
