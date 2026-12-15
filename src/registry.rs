//! Tool registry and dispatch.

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;

use crate::context::ExecutionContext;
use crate::error::ToolError;
use crate::provenance::ConfigProvenance;
use crate::result::ToolResult;

/// Configuration for tool execution.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolConfig {
    /// Tool kind/type (e.g., "shell", "http", "rhai").
    pub kind: String,

    /// Tool-specific configuration.
    #[serde(flatten)]
    pub config: serde_json::Value,

    /// Timeout in seconds (optional).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout: Option<u64>,

    /// Retry configuration (optional).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry: Option<RetryConfig>,

    /// Authentication configuration (optional).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auth: Option<AuthConfig>,
}

pub use crate::retry::{BackoffStrategy, RetryConfig};

/// Authentication configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthConfig {
    /// Authentication type.
    #[serde(rename = "type")]
    pub auth_type: AuthType,

    /// Credential name (for credential lookup).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub credential: Option<String>,

    /// Token (for direct token auth).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,

    /// Username (for basic auth).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,

    /// Password (for basic auth).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub password: Option<String>,

    /// API key header name.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub header: Option<String>,

    /// GCP scopes (for ADC auth).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scopes: Option<Vec<String>>,
}

/// Authentication type.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[derive(Default)]
pub enum AuthType {
    /// Bearer token authentication.
    Bearer,
    /// Basic authentication (username/password).
    Basic,
    /// API key authentication.
    ApiKey,
    /// GCP Application Default Credentials.
    GcpAdc,
    /// No authentication.
    #[default]
    None,
}

/// Classify whether a tool **kind** has external side effects
/// ([noetl/ai-meta#104](https://github.com/noetl/ai-meta/issues/104) Phase E —
/// the side-effect durability barrier; OQ4).
///
/// "Side-effecting" means a single execution of the cycle mutates state outside
/// NoETL that a replay must not repeat: an HTTP `POST`, a database write, a
/// payment, an email. "Pure / re-runnable" means re-execution is free of
/// externally-observable consequences: a condition evaluation, a sandboxed
/// transform, a no-op.
///
/// The barrier uses this to decide **where to block on resume**: before
/// re-dispatching a side-effecting cycle whose durable result already exists,
/// the worker skips re-execution and adopts the recorded result (so the side
/// effect fires exactly once across a crash-resume / re-drive). Non-side-effecting
/// cycles are never blocked — idempotent recompute is fine.
///
/// ## Static classification (OQ4 disposition)
///
/// This is a **static, per-kind** attribute — the RFC's baseline. The
/// classification is **conservative: the default is `true`**. Over-classifying a
/// pure tool as side-effecting is *safe* because the barrier only ever ADOPTS an
/// already-durable result — it never skips a cycle whose result is absent, and
/// adopting an idempotent recompute's prior result is byte-equivalent to
/// recomputing it. Under-classifying a genuinely side-effecting tool is the only
/// unsafe direction (it would re-fire the side effect on resume), so the safe
/// default is `true` and only kinds with no externally-observable effect are
/// `false`.
///
/// Pure / re-runnable kinds (`false`):
/// - `noop` — does nothing. This is the **only** kind classified as not
///   side-effecting.
///
/// `rhai` is deliberately **not** exempt
/// ([noetl/tools#116](https://github.com/noetl/tools/issues/116)): the worker's
/// Rhai tool (`src/tools/rhai.rs`) registers host functions with external
/// effects — `http_get`, `http_post`, `http_delete`, `http_get_auth` (plus the
/// `_auth` POST/DELETE variants) and `sleep` / `sleep_ms` — so a script can issue
/// a non-idempotent POST/DELETE. `noetl-rhai-pure`'s `pure_engine` (no host I/O)
/// is not what the worker executes, so a static `rhai` exemption would be unsafe.
/// If a cheaper path for pure transforms is wanted later, it must be a
/// per-invocation refinement (e.g. keyed on running an engine without the HTTP
/// functions), not a static kind exemption.
///
/// Every other registered kind is `true`. A *per-invocation* refinement (e.g. an
/// `http` `GET` is pure while a `POST` is not) is deliberately **not** done here:
/// because over-classification is safe, the static flag is sufficient for
/// correctness, and a per-invocation predicate is a future optimization (OQ4)
/// rather than a correctness requirement.
pub fn kind_is_side_effecting(kind: &str) -> bool {
    !matches!(kind, "noop")
}

/// Tool trait for implementing executable tools.
#[async_trait]
pub trait Tool: Send + Sync {
    /// Returns the tool's unique name/kind.
    fn name(&self) -> &'static str;

    /// Whether this tool has external side effects (see [`kind_is_side_effecting`]
    /// for the full contract — [noetl/ai-meta#104](https://github.com/noetl/ai-meta/issues/104)
    /// Phase E). The default delegates to the per-kind classifier keyed on
    /// [`Tool::name`], so the classification has a single source of truth; a tool
    /// only overrides this when its kind string can't carry the distinction.
    fn side_effecting(&self) -> bool {
        kind_is_side_effecting(self.name())
    }

    /// Execute the tool with the given configuration and context.
    async fn execute(
        &self,
        config: &ToolConfig,
        ctx: &ExecutionContext,
    ) -> Result<ToolResult, ToolError>;

    /// Execute with caller-supplied key [`ConfigProvenance`] — the opt-in
    /// handshake for provenance-aware config validation
    /// ([noetl/tools#141](https://github.com/noetl/tools/issues/141)).
    ///
    /// The default ignores `provenance` and calls [`Tool::execute`], so a
    /// tool that does not enforce anything behaves exactly as before.  Tools
    /// that do (`subscription`) or that dispatch sub-tools (`task_sequence`)
    /// override it.
    async fn execute_with_provenance(
        &self,
        config: &ToolConfig,
        ctx: &ExecutionContext,
        provenance: &ConfigProvenance,
    ) -> Result<ToolResult, ToolError> {
        let _ = provenance;
        self.execute(config, ctx).await
    }
}

/// Registry of available tools.
pub struct ToolRegistry {
    tools: HashMap<String, Arc<dyn Tool>>,
}

impl ToolRegistry {
    /// Create a new empty tool registry.
    pub fn new() -> Self {
        Self {
            tools: HashMap::new(),
        }
    }

    /// Register a tool.
    pub fn register<T: Tool + 'static>(&mut self, tool: T) {
        let name = tool.name().to_string();
        self.tools.insert(name, Arc::new(tool));
    }

    /// Get a tool by name.
    pub fn get(&self, name: &str) -> Option<Arc<dyn Tool>> {
        self.tools.get(name).cloned()
    }

    /// Check if a tool is registered.
    pub fn has(&self, name: &str) -> bool {
        self.tools.contains_key(name)
    }

    /// List all registered tool names.
    pub fn list(&self) -> Vec<&str> {
        self.tools.keys().map(|s| s.as_str()).collect()
    }

    /// Whether the registered tool `name` has external side effects
    /// ([noetl/ai-meta#104](https://github.com/noetl/ai-meta/issues/104) Phase E).
    /// `None` if no tool by that name is registered. Callers that only have a
    /// kind string (e.g. the worker's WASM dispatch path, which holds
    /// `command.tool_kind` but no `Tool` instance) should use the free
    /// [`kind_is_side_effecting`] instead — it is the same classification without
    /// the registry lookup.
    pub fn is_side_effecting(&self, name: &str) -> Option<bool> {
        self.get(name).map(|tool| tool.side_effecting())
    }

    /// Execute a tool by name.
    ///
    /// With no `config.retry` the tool runs exactly once. With a `retry:`
    /// block, retryable failures (see [`ToolError::is_retryable`] and
    /// [`RetryConfig::retryable_status`]) are re-run with backoff, bounded by
    /// `max_retries` and the `NOETL_TOOL_RETRY_BUDGET_MS` retry budget (alias
    /// `NOETL_TOOL_RETRY_MAX_TOTAL_MS`; it
    /// gates backoff and further attempts and does not cancel a running one).
    pub async fn execute(
        &self,
        name: &str,
        config: &ToolConfig,
        ctx: &ExecutionContext,
    ) -> Result<ToolResult, ToolError> {
        self.dispatch(name, config, ctx, None).await
    }

    /// Like [`execute`](Self::execute), but passes the caller's key
    /// [`ConfigProvenance`] to [`Tool::execute_with_provenance`] (the opt-in
    /// handshake of [noetl/tools#141](https://github.com/noetl/tools/issues/141)).
    /// Retry handling is identical.
    pub async fn execute_with_provenance(
        &self,
        name: &str,
        config: &ToolConfig,
        ctx: &ExecutionContext,
        provenance: &ConfigProvenance,
    ) -> Result<ToolResult, ToolError> {
        self.dispatch(name, config, ctx, Some(provenance)).await
    }

    /// [`execute_with_provenance`](Self::execute_with_provenance) using
    /// `config.kind` as the tool name.
    pub async fn execute_from_config_with_provenance(
        &self,
        config: &ToolConfig,
        ctx: &ExecutionContext,
        provenance: &ConfigProvenance,
    ) -> Result<ToolResult, ToolError> {
        self.dispatch(&config.kind, config, ctx, Some(provenance))
            .await
    }

    /// Shared body of `execute` / `execute_with_provenance`: `None` takes the
    /// legacy [`Tool::execute`] path.
    async fn dispatch(
        &self,
        name: &str,
        config: &ToolConfig,
        ctx: &ExecutionContext,
        provenance: Option<&ConfigProvenance>,
    ) -> Result<ToolResult, ToolError> {
        let tool = self
            .get(name)
            .ok_or_else(|| ToolError::NotFound(name.to_string()))?;
        let tool = &tool;
        let run = move || async move {
            match provenance {
                None => tool.execute(config, ctx).await,
                Some(p) => tool.execute_with_provenance(config, ctx, p).await,
            }
        };
        match &config.retry {
            None => run().await,
            Some(policy) => {
                crate::retry::execute_with_retry(
                    name,
                    policy,
                    crate::retry::retry_budget_from_env(),
                    run,
                )
                .await
            }
        }
    }

    /// Execute a tool from config (uses config.kind as tool name).
    pub async fn execute_from_config(
        &self,
        config: &ToolConfig,
        ctx: &ExecutionContext,
    ) -> Result<ToolResult, ToolError> {
        self.execute(&config.kind, config, ctx).await
    }
}

impl Default for ToolRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for ToolRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ToolRegistry")
            .field("tools", &self.tools.keys().collect::<Vec<_>>())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct MockTool;

    #[async_trait]
    impl Tool for MockTool {
        fn name(&self) -> &'static str {
            "mock"
        }

        async fn execute(
            &self,
            _config: &ToolConfig,
            _ctx: &ExecutionContext,
        ) -> Result<ToolResult, ToolError> {
            Ok(ToolResult::success(serde_json::json!({"mock": true})))
        }
    }

    #[test]
    fn test_registry_new() {
        let registry = ToolRegistry::new();
        assert!(registry.list().is_empty());
    }

    #[test]
    fn test_registry_register() {
        let mut registry = ToolRegistry::new();
        registry.register(MockTool);

        assert!(registry.has("mock"));
        assert!(!registry.has("unknown"));
        assert_eq!(registry.list(), vec!["mock"]);
    }

    #[tokio::test]
    async fn test_registry_execute() {
        let mut registry = ToolRegistry::new();
        registry.register(MockTool);

        let config = ToolConfig {
            kind: "mock".to_string(),
            config: serde_json::json!({}),
            timeout: None,
            retry: None,
            auth: None,
        };

        let ctx = ExecutionContext::default();
        let result = registry.execute("mock", &config, &ctx).await.unwrap();
        assert!(result.is_success());
    }

    #[tokio::test]
    async fn test_registry_execute_not_found() {
        let registry = ToolRegistry::new();
        let config = ToolConfig {
            kind: "unknown".to_string(),
            config: serde_json::json!({}),
            timeout: None,
            retry: None,
            auth: None,
        };

        let ctx = ExecutionContext::default();
        let result = registry.execute("unknown", &config, &ctx).await;
        assert!(matches!(result, Err(ToolError::NotFound(_))));
    }

    #[test]
    fn test_retry_config_default() {
        let config = RetryConfig::default();
        assert_eq!(config.max_retries, 3);
        assert_eq!(config.initial_delay_ms, 500);
        assert_eq!(config.max_delay_ms, 10000);
        assert_eq!(config.backoff_multiplier, 2.0);
        assert_eq!(config.retry_on_status, vec![429, 502, 503, 504]);
        assert_eq!(config.retry_on, None);
    }

    // ---- product-fix plan #8: the retry engine ----

    use std::sync::atomic::{AtomicU32, Ordering};
    use std::time::Duration;

    /// What a [`FlakyTool`] does on a failing attempt.
    #[derive(Clone, Copy)]
    enum Failure {
        /// `Err(ToolError::Http)` — retryable.
        HttpErr,
        /// `Err(ToolError::Configuration)` — not retryable.
        ConfigErr,
        /// `Ok` HTTP-style error result with this status code.
        Status(u16),
    }

    /// Fails its first `fail_times` runs, then succeeds.
    struct FlakyTool {
        name: &'static str,
        fail_times: u32,
        failure: Failure,
        calls: Arc<AtomicU32>,
    }

    impl FlakyTool {
        fn new(name: &'static str, fail_times: u32, failure: Failure) -> (Self, Arc<AtomicU32>) {
            let calls = Arc::new(AtomicU32::new(0));
            (
                Self {
                    name,
                    fail_times,
                    failure,
                    calls: calls.clone(),
                },
                calls,
            )
        }
    }

    #[async_trait]
    impl Tool for FlakyTool {
        fn name(&self) -> &'static str {
            self.name
        }

        async fn execute(
            &self,
            _config: &ToolConfig,
            _ctx: &ExecutionContext,
        ) -> Result<ToolResult, ToolError> {
            let n = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
            if n > self.fail_times {
                return Ok(ToolResult::success(serde_json::json!({"attempt": n})));
            }
            match self.failure {
                Failure::HttpErr => Err(ToolError::Http(format!("connection reset ({n})"))),
                Failure::ConfigErr => Err(ToolError::Configuration("bad config".into())),
                Failure::Status(code) => Ok(ToolResult::error(format!("HTTP {code} response"))
                    .with_data(serde_json::json!({"status_code": code, "data": null}))),
            }
        }
    }

    fn retry_config(kind: &str, retry: serde_json::Value) -> ToolConfig {
        serde_json::from_value(serde_json::json!({"kind": kind, "retry": retry}))
            .expect("valid tool config")
    }

    async fn run(tool: FlakyTool, config: &ToolConfig) -> Result<ToolResult, ToolError> {
        let name = tool.name;
        let mut registry = ToolRegistry::new();
        registry.register(tool);
        registry
            .execute(name, config, &ExecutionContext::default())
            .await
    }

    #[tokio::test(start_paused = true)]
    async fn retry_succeeds_on_attempt_n_plus_one() {
        let (tool, calls) = FlakyTool::new("flaky", 2, Failure::HttpErr);
        let config = retry_config("flaky", serde_json::json!({"max_retries": 3}));
        let result = run(tool, &config).await.unwrap();
        assert!(result.is_success());
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn retry_stops_after_max_retries() {
        let (tool, calls) = FlakyTool::new("flaky", 100, Failure::HttpErr);
        let config = retry_config("flaky", serde_json::json!({"max_retries": 2}));
        let err = run(tool, &config).await.unwrap_err();
        assert!(matches!(err, ToolError::Http(_)));
        assert_eq!(calls.load(Ordering::SeqCst), 3, "1 run + 2 retries");
    }

    #[tokio::test(start_paused = true)]
    async fn legacy_max_attempts_counts_total_runs() {
        let (tool, calls) = FlakyTool::new("flaky", 100, Failure::HttpErr);
        let config = retry_config(
            "flaky",
            serde_json::json!({"max_attempts": 3, "backoff_seconds": 1}),
        );
        assert!(run(tool, &config).await.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn configuration_error_is_not_retried() {
        let (tool, calls) = FlakyTool::new("flaky", 100, Failure::ConfigErr);
        let config = retry_config("flaky", serde_json::json!({"max_retries": 5}));
        let err = run(tool, &config).await.unwrap_err();
        assert!(matches!(err, ToolError::Configuration(_)));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn no_retry_block_runs_exactly_once() {
        let (tool, calls) = FlakyTool::new("flaky", 100, Failure::HttpErr);
        let config: ToolConfig =
            serde_json::from_value(serde_json::json!({"kind": "flaky"})).unwrap();
        assert!(run(tool, &config).await.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn http_503_is_retried_404_is_not() {
        let (tool, calls) = FlakyTool::new("flaky", 2, Failure::Status(503));
        let config = retry_config("flaky", serde_json::json!({"max_retries": 3}));
        let result = run(tool, &config).await.unwrap();
        assert!(result.is_success());
        assert_eq!(calls.load(Ordering::SeqCst), 3);

        let (tool, calls) = FlakyTool::new("flaky", 2, Failure::Status(404));
        let result = run(tool, &config).await.unwrap();
        assert!(!result.is_success(), "404 result returned as-is");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn retry_on_status_overrides_default_list() {
        let (tool, calls) = FlakyTool::new("flaky", 1, Failure::Status(500));
        let config = retry_config(
            "flaky",
            serde_json::json!({"max_attempts": 3, "retry_on_status": [500]}),
        );
        assert!(run(tool, &config).await.unwrap().is_success());
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn retry_on_filter_excludes_other_categories() {
        let (tool, calls) = FlakyTool::new("flaky", 100, Failure::HttpErr);
        let config = retry_config(
            "flaky",
            serde_json::json!({"max_retries": 3, "retry_on": ["timeout"]}),
        );
        assert!(run(tool, &config).await.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn playbook_and_agent_kinds_are_never_retried() {
        for kind in ["playbook", "agent"] {
            let (tool, calls) = FlakyTool::new(kind, 100, Failure::HttpErr);
            let config = retry_config(kind, serde_json::json!({"max_retries": 3}));
            assert!(run(tool, &config).await.is_err());
            assert_eq!(calls.load(Ordering::SeqCst), 1, "{kind} must run once");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn backoff_is_exponential_and_capped() {
        // 4 retries: 100, 200, then 400 and 800 both capped to 300 = 900ms of sleep.
        let (tool, calls) = FlakyTool::new("flaky", 4, Failure::HttpErr);
        let config = retry_config(
            "flaky",
            serde_json::json!({
                "max_retries": 4,
                "initial_delay_ms": 100,
                "backoff_multiplier": 2.0,
                "max_delay_ms": 300
            }),
        );
        let start = tokio::time::Instant::now();
        assert!(run(tool, &config).await.unwrap().is_success());
        assert_eq!(calls.load(Ordering::SeqCst), 5);
        assert_eq!(start.elapsed(), Duration::from_millis(900));
    }

    #[tokio::test(start_paused = true)]
    async fn retry_budget_stops_retrying() {
        // Fixed 1s delay, budget 2.5s: runs at t=0, 1, 2; the next sleep would
        // end at 3s > 2.5s, so it stops after 3 runs despite max_retries 10.
        let (tool, calls) = FlakyTool::new("flaky", 100, Failure::HttpErr);
        let config = retry_config(
            "flaky",
            serde_json::json!({"max_retries": 10, "backoff": "fixed", "initial_delay_ms": 1000}),
        );
        let ctx = ExecutionContext::default();
        let policy = config.retry.clone().unwrap();
        let err =
            crate::retry::execute_with_retry("flaky", &policy, Duration::from_millis(2500), || {
                tool.execute(&config, &ctx)
            })
            .await
            .unwrap_err();
        assert!(matches!(err, ToolError::Http(_)));
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn tool_config_with_unknown_retry_key_fails_to_parse() {
        let err = serde_json::from_value::<ToolConfig>(serde_json::json!({
            "kind": "http",
            "retry": {"max_attempts": 3, "retry_on_stauts": [503]}
        }))
        .unwrap_err();
        assert!(err.to_string().contains("retry_on_stauts"), "{err}");
    }

    #[test]
    fn tool_config_retry_is_not_leaked_into_flattened_config() {
        let config = retry_config("http", serde_json::json!({"max_attempts": 2}));
        assert!(config.config.get("retry").is_none());
        assert_eq!(config.retry.unwrap().max_retries, 1);
    }

    // ---- noetl/ai-meta#104 Phase E: side_effecting classification ----

    /// A pure mock tool that overrides the default classification to `false`.
    struct PureMockTool;

    #[async_trait]
    impl Tool for PureMockTool {
        fn name(&self) -> &'static str {
            "pure_mock"
        }
        fn side_effecting(&self) -> bool {
            false
        }
        async fn execute(
            &self,
            _config: &ToolConfig,
            _ctx: &ExecutionContext,
        ) -> Result<ToolResult, ToolError> {
            Ok(ToolResult::success(serde_json::json!({"pure": true})))
        }
    }

    #[test]
    fn kind_is_side_effecting_classifies_only_noop_false() {
        // `noop` is the only pure / re-runnable kind.
        assert!(!kind_is_side_effecting("noop"));
    }

    #[test]
    fn kind_is_side_effecting_rhai_is_side_effecting() {
        // noetl/tools#116: the worker's Rhai engine exposes http_post /
        // http_delete etc., so `rhai` must not be statically exempt.
        assert!(kind_is_side_effecting("rhai"));
        assert!(!kind_is_side_effecting("noop"));
    }

    #[test]
    fn kind_is_side_effecting_defaults_true_for_everything_else() {
        // Conservative default: an over-classification is safe (adopt-only barrier).
        for kind in [
            "rhai",
            "http",
            "postgres",
            "snowflake",
            "duckdb",
            "ducklake",
            "python",
            "shell",
            "script",
            "transfer",
            "container",
            "nats",
            "mcp",
            "subscription",
            "artifact",
            "result_fetch",
            "playbook",
            "provider",
            "task_sequence",
            // an unknown kind is treated as side-effecting (safe default).
            "some_future_kind",
        ] {
            assert!(
                kind_is_side_effecting(kind),
                "kind {kind:?} should classify as side-effecting"
            );
        }
    }

    #[test]
    fn tool_side_effecting_default_delegates_to_kind() {
        // MockTool's name "mock" is not in the pure set → default trait method true.
        assert!(MockTool.side_effecting());
        // An override wins over the default.
        assert!(!PureMockTool.side_effecting());
    }

    #[test]
    fn registry_is_side_effecting_lookup() {
        let mut registry = ToolRegistry::new();
        registry.register(MockTool);
        registry.register(PureMockTool);
        assert_eq!(registry.is_side_effecting("mock"), Some(true));
        assert_eq!(registry.is_side_effecting("pure_mock"), Some(false));
        // An unregistered name yields None (caller falls back to the free fn).
        assert_eq!(registry.is_side_effecting("nope"), None);
    }

    #[test]
    fn test_auth_config_serialization() {
        let config = AuthConfig {
            auth_type: AuthType::Bearer,
            credential: Some("my-cred".to_string()),
            token: None,
            username: None,
            password: None,
            header: None,
            scopes: None,
        };

        let json = serde_json::to_string(&config).unwrap();
        assert!(json.contains("\"type\":\"bearer\""));
        assert!(json.contains("\"credential\":\"my-cred\""));
    }
}
