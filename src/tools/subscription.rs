//! `subscription` tool — bounded-drain message subscription poll.
//!
//! Phase 1 of the subscription/listener RFC
//! ([noetl/ai-meta#90](https://github.com/noetl/ai-meta/issues/90)).
//!
//! This is the atomic registry tool that lets a playbook *fetch* a bounded
//! batch from a message source — NATS JetStream, Google Pub/Sub (pull), or
//! Kafka — ack it, and return the batch as the tool result.  It is
//! `js_consume` generalised across backends behind the
//! [`SourceClient`](super::source::SourceClient) abstraction.
//!
//! It is **not** a long-lived listener: every operation is a bounded drain
//! that returns within `timeout_ms` (hard-capped), so it fits the worker
//! slot contract exactly like every other tool.  The continuous runtime,
//! gateway push ingress, spool, and header directives are later RFC phases.
//!
//! ### Playbook config shape
//!
//! ```yaml
//! - step: drain_telemetry
//!   tool:
//!     kind: subscription
//!     source: nats                  # nats | pubsub | kafka
//!     operation: poll               # bounded fetch — returns immediately
//!     auth: "nats_main"             # credential alias (no default connection)
//!     stream: "ORDERS"              # NATS
//!     consumer: "orders-drain"      # NATS durable consumer (must exist)
//!     batch: 100
//!     timeout_ms: 4000
//!     ack: on_success               # on_success | auto | manual | none
//! ```
//!
//! Pub/Sub uses `subscription: "projects/<p>/subscriptions/<s>"` (+ optional
//! `endpoint` for the emulator); Kafka uses `brokers`, `topic`, `group`.
//! `source: timer` (`every`, `immediate`, `payload`) emits one message per
//! period; with `noetl subscribe` it is a scheduler (see `source::timer`).

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::context::ExecutionContext;
use crate::error::ToolError;
use crate::registry::{Tool, ToolConfig};
use crate::result::ToolResult;
use crate::template::TemplateEngine;

use super::source::{AckDisposition, PollOptions, PollOutcome, SourceClient};

// ---------------------------------------------------------------------------
// Config
// ---------------------------------------------------------------------------

/// Playbook-facing configuration for the `subscription` tool.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubscriptionConfig {
    /// Source backend: `nats` | `pubsub` | `kafka`.
    pub source: String,

    /// Operation: `poll` (bounded drain) — or `ack` / `nack` / `term` to
    /// dispose durable handles from a prior `ack: defer` poll.
    #[serde(default = "default_operation")]
    pub operation: String,

    /// Credential alias for secret resolution (no default connection —
    /// `agents/rules/no-default-connection.md`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auth: Option<String>,

    // --- bounded-drain knobs (shared) ---
    /// Max messages to fetch in one drain. Default 100; capped at 1000.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub batch: Option<u32>,

    /// Max wait for the drain. Default 1000ms; capped at 5000ms.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,

    /// Ack policy for `poll`: `on_success` (default) | `auto` | `manual` |
    /// `defer` | `none`, or a bool (`true` → ack, `false` → manual). `defer`
    /// surfaces durable `ack_ids` for a later `ack`/`nack`/`term` operation.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ack: Option<serde_json::Value>,

    /// Durable ack handles to dispose (for the `ack` / `nack` / `term` /
    /// `extend` operations) — the `ack_ids` returned by a prior `defer` poll.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ack_ids: Option<Vec<String>>,

    /// A single durable ack handle; merged with `ack_ids` (for the `ack` /
    /// `nack` / `term` / `extend` operations).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ack_id: Option<String>,

    /// New lease, in seconds from now, for the `extend` operation
    /// (Pub/Sub `modifyAckDeadline`). Required for `extend`; `0..=600`
    /// (`0` releases the message for immediate redelivery).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ack_deadline_seconds: Option<i64>,

    /// Redelivery delay (ms) for the `nack` operation. Ignored otherwise.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub nack_delay_ms: Option<u64>,

    // --- NATS ---
    /// NATS server URL (when not using a credential alias).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    /// NATS user (explicit auth).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user: Option<String>,
    /// NATS password (explicit auth or secret alias).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub password: Option<String>,
    /// NATS token (explicit auth or secret alias).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
    /// JetStream stream name (NATS).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stream: Option<String>,
    /// JetStream durable pull-consumer name (NATS). Must already exist.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub consumer: Option<String>,

    // --- Pub/Sub ---
    /// Subscription resource: full `projects/<p>/subscriptions/<s>`, or a
    /// short `<s>` combined with `project`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub subscription: Option<String>,
    /// GCP project for short `subscription` / `topic` names (Pub/Sub).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    /// API base override (Pub/Sub emulator host).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    /// `publish` payload (Pub/Sub): a string is sent as its UTF-8 bytes, any
    /// other JSON value as compact JSON — see `data_encoding`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<serde_json::Value>,
    /// How `data` becomes message bytes for `publish`: `utf8` (default; alias
    /// `text`) | `json` | `base64` (the string is already base64).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data_encoding: Option<String>,
    /// `publish` message attributes (string → string map; non-string values
    /// are rejected).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attributes: Option<serde_json::Value>,
    /// `publish` ordering key (Pub/Sub `orderingKey`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ordering_key: Option<String>,
    /// `publish` batch: array of `{data, attributes, ordering_key,
    /// data_encoding}` (max 1000). Mutually exclusive with `data`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub messages: Option<serde_json::Value>,

    // --- Kafka ---
    /// Broker list — a comma-separated string or an array of `host:port`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub brokers: Option<serde_json::Value>,
    /// Kafka topic, or the Pub/Sub topic for `publish` (full
    /// `projects/<p>/topics/<t>` or a short name with `project`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub topic: Option<String>,
    /// Kafka consumer group.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,

    // --- Timer ---
    /// Period: `500ms`, `30s`, `5m`, `1h`, or a number of seconds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub every: Option<serde_json::Value>,
    /// Fire once at start (default true).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub immediate: Option<bool>,
    /// Mapping merged into every tick message's data.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload: Option<serde_json::Value>,
}

fn default_operation() -> String {
    "poll".to_string()
}

// ---------------------------------------------------------------------------
// Tool
// ---------------------------------------------------------------------------

/// The `subscription` tool.
pub struct SubscriptionTool {
    template_engine: TemplateEngine,
}

impl SubscriptionTool {
    /// Create a new subscription tool.
    pub fn new() -> Self {
        Self {
            template_engine: TemplateEngine::new(),
        }
    }

    fn parse_config(
        &self,
        config: &ToolConfig,
        ctx: &ExecutionContext,
    ) -> Result<SubscriptionConfig, ToolError> {
        let template_ctx = ctx.to_template_context();
        let rendered = self
            .template_engine
            .render_value(&config.config, &template_ctx)?;
        serde_json::from_value(rendered)
            .map_err(|e| ToolError::Configuration(format!("Invalid subscription config: {}", e)))
    }

    /// Build the source-client for the configured backend (instance method —
    /// delegates to the public [`build_source`] factory).
    fn build_source(
        &self,
        cfg: &SubscriptionConfig,
        ctx: &ExecutionContext,
    ) -> Result<Box<dyn SourceClient>, ToolError> {
        build_source(cfg, ctx)
    }
}

/// Build a [`SourceClient`] for the configured backend.
///
/// Public so the **continuous subscription runtime** (RFC Mode B, Phase 2 —
/// `noetl/worker` run-mode) can construct the same source the bounded-drain
/// tool uses and call [`SourceClient::poll`] in a loop.  Connection fields
/// (`url` / `user` / `password` / `brokers` / `endpoint`) may be supplied
/// inline on `cfg` (the runtime resolves the credential up front and merges
/// the connection fields in, exactly as the worker's `apply_credential` does)
/// or via a credential alias resolved from `ctx`.
pub fn build_source(
    cfg: &SubscriptionConfig,
    ctx: &ExecutionContext,
) -> Result<Box<dyn SourceClient>, ToolError> {
    match cfg.source.as_str() {
        "nats" => {
            let conn = crate::tools::nats::resolve_nats_conn(
                cfg.auth.as_deref(),
                cfg.url.as_deref(),
                cfg.user.as_deref(),
                cfg.password.as_deref(),
                cfg.token.as_deref(),
                ctx,
            )?;
            let stream = cfg.stream.clone().ok_or_else(|| {
                ToolError::Configuration("subscription[nats] requires 'stream'".into())
            })?;
            let consumer = cfg.consumer.clone().ok_or_else(|| {
                ToolError::Configuration("subscription[nats] requires 'consumer'".into())
            })?;
            Ok(Box::new(super::source::nats::NatsSource::new(
                conn, stream, consumer,
            )))
        }

        "timer" => {
            let every = super::source::timer::parse_every(cfg.every.as_ref())?;
            Ok(Box::new(super::source::timer::TimerSource::new(
                every,
                cfg.immediate.unwrap_or(true),
                cfg.payload.clone(),
            )?))
        }

        #[cfg(feature = "pubsub")]
        "pubsub" => {
            let subscription = pubsub_ops::resolve_subscription(cfg)?;
            Ok(Box::new(super::source::pubsub::PubSubSource::new(
                subscription,
                cfg.endpoint.clone(),
                pubsub_ops::bearer(cfg, ctx),
            )?))
        }

        #[cfg(feature = "kafka")]
        "kafka" => {
            let brokers = parse_brokers(cfg)?;
            let topic = cfg.topic.clone().ok_or_else(|| {
                ToolError::Configuration("subscription[kafka] requires 'topic'".into())
            })?;
            let group = cfg.group.clone().ok_or_else(|| {
                ToolError::Configuration("subscription[kafka] requires 'group'".into())
            })?;
            Ok(Box::new(super::source::kafka::KafkaSource::new(
                brokers, topic, group,
            )))
        }

        other => Err(ToolError::Configuration(format!(
            "Unknown or unavailable subscription source '{}'. \
             Available: {}",
            other,
            available_sources()
        ))),
    }
}

/// List the source backends compiled into this build (feature-gated).
fn available_sources() -> &'static str {
    match (cfg!(feature = "pubsub"), cfg!(feature = "kafka")) {
        (true, true) => "nats, timer, pubsub, kafka",
        (true, false) => "nats, timer, pubsub",
        (false, true) => "nats, timer, kafka",
        (false, false) => "nats, timer",
    }
}

/// Parse the Kafka broker list (comma-separated string or array).
#[cfg(feature = "kafka")]
fn parse_brokers(cfg: &SubscriptionConfig) -> Result<Vec<String>, ToolError> {
    match cfg.brokers.as_ref() {
        Some(serde_json::Value::String(s)) => Ok(s
            .split(',')
            .map(|b| b.trim().to_string())
            .filter(|b| !b.is_empty())
            .collect()),
        Some(serde_json::Value::Array(arr)) => Ok(arr
            .iter()
            .filter_map(|v| v.as_str().map(str::to_string))
            .collect()),
        _ => Err(ToolError::Configuration(
            "subscription[kafka] requires 'brokers' (string or array of host:port)".into(),
        )),
    }
}

impl Default for SubscriptionTool {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Tool for SubscriptionTool {
    fn name(&self) -> &'static str {
        "subscription"
    }

    async fn execute(
        &self,
        config: &ToolConfig,
        ctx: &ExecutionContext,
    ) -> Result<ToolResult, ToolError> {
        let cfg = self.parse_config(config, ctx)?;
        let execution_id = ctx.execution_id;

        match cfg.operation.as_str() {
            "poll" => self.execute_poll(&cfg, ctx, execution_id).await,
            // Out-of-band disposition of durable handles from a prior `defer`
            // poll — the back half of the deferred-ack capability.
            "ack" | "nack" | "nak" | "term" => self.execute_ack(&cfg, ctx, execution_id).await,
            // Pub/Sub-only: lease extension of deferred handles, and publish.
            "extend" | "modify_ack_deadline" | "lease_extend" => {
                require_pubsub(&cfg, "extend")?;
                self.execute_extend(&cfg, ctx, execution_id).await
            }
            "publish" => {
                require_pubsub(&cfg, "publish")?;
                self.execute_publish(&cfg, ctx, execution_id).await
            }
            other => Err(ToolError::Configuration(format!(
                "subscription: unsupported operation '{}'. \
                 Supported: poll, ack, nack, term, extend, publish",
                other
            ))),
        }
    }
}

impl SubscriptionTool {
    /// Bounded-drain poll (the original Phase-1/2 behavior, now also the
    /// `defer` ack-after-processing path).
    async fn execute_poll(
        &self,
        cfg: &SubscriptionConfig,
        ctx: &ExecutionContext,
        execution_id: i64,
    ) -> Result<ToolResult, ToolError> {
        let ack = super::source::AckMode::parse(cfg.ack.as_ref())?;
        let opts = PollOptions::for_kind(&cfg.source, cfg.batch, cfg.timeout_ms, ack);
        let source = self.build_source(cfg, ctx)?;
        let source_name = source.source_name();

        // Observability triad (agents/rules/observability.md):
        // span `tool.dispatch.subscription`, the
        // `noetl_subscription_messages_fetched_total{source}` count in the
        // result, `execution_id` on every line.
        let span = tracing::info_span!(
            "tool.dispatch.subscription",
            source = source_name,
            operation = "poll",
            execution_id,
        );
        let _guard = span.enter();

        let start = std::time::Instant::now();
        let outcome: PollOutcome = source.poll(&opts).await?;
        let duration_ms = start.elapsed().as_millis() as u64;

        tracing::debug!(
            source = source_name,
            execution_id,
            count = outcome.count(),
            acked = outcome.acked,
            ack_mode = ack.as_str(),
            deferred = outcome.ack_ids.len(),
            duration_ms,
            "subscription poll complete"
        );

        let data = serde_json::json!({
            "status": "success",
            "source": source_name,
            "operation": "poll",
            "count": outcome.count(),
            "messages": outcome.messages,
            "acked": outcome.acked,
            "ack_mode": ack.as_str(),
            "ack_ids": outcome.ack_ids,
            // Per-source fetched-count, named for the observability metric the
            // worker exports (noetl_subscription_messages_fetched_total{source}).
            "metrics": {
                "noetl_subscription_messages_fetched_total": outcome.count(),
                "source": source_name,
            },
        });

        Ok(ToolResult::success(data).with_duration(duration_ms))
    }

    /// Dispose durable ack handles from a prior `defer` poll: `ack` (done),
    /// `nack` (redeliver), or `term` (dead-letter).
    async fn execute_ack(
        &self,
        cfg: &SubscriptionConfig,
        ctx: &ExecutionContext,
        execution_id: i64,
    ) -> Result<ToolResult, ToolError> {
        let disposition = AckDisposition::parse(&cfg.operation, cfg.nack_delay_ms)?;
        let ack_ids = collect_ack_ids(cfg);
        let source = self.build_source(cfg, ctx)?;
        let source_name = source.source_name();

        let span = tracing::info_span!(
            "tool.dispatch.subscription",
            source = source_name,
            operation = disposition.as_str(),
            execution_id,
        );
        let _guard = span.enter();

        let start = std::time::Instant::now();
        let report = source.ack(&ack_ids, disposition).await?;
        let duration_ms = start.elapsed().as_millis() as u64;

        tracing::debug!(
            source = source_name,
            execution_id,
            disposition = disposition.as_str(),
            requested = ack_ids.len(),
            disposed = report.disposed,
            errors = report.errors.len(),
            duration_ms,
            "subscription ack complete"
        );

        let data = serde_json::json!({
            "status": if report.is_clean() { "success" } else { "partial" },
            "source": source_name,
            "operation": disposition.as_str(),
            "requested": ack_ids.len(),
            "disposed": report.disposed,
            "errors": report.errors,
            "metrics": {
                "noetl_subscription_messages_disposed_total": report.disposed,
                "source": source_name,
            },
        });

        Ok(ToolResult::success(data).with_duration(duration_ms))
    }
}

/// Merge the single `ack_id` and the `ack_ids` list (blank entries dropped).
fn collect_ack_ids(cfg: &SubscriptionConfig) -> Vec<String> {
    cfg.ack_ids
        .iter()
        .flatten()
        .chain(cfg.ack_id.iter())
        .filter(|id| !id.trim().is_empty())
        .cloned()
        .collect()
}

/// Gate a Pub/Sub-only operation on the configured source.
fn require_pubsub(cfg: &SubscriptionConfig, operation: &str) -> Result<(), ToolError> {
    if cfg.source != "pubsub" {
        return Err(ToolError::Configuration(format!(
            "subscription: operation '{}' is only supported for source: pubsub (got source: {})",
            operation, cfg.source
        )));
    }
    if !cfg!(feature = "pubsub") {
        return Err(ToolError::Configuration(format!(
            "subscription: operation '{}' needs the 'pubsub' feature, which this build \
             was compiled without",
            operation
        )));
    }
    Ok(())
}

impl SubscriptionTool {
    /// `extend` (aliases `modify_ack_deadline`, `lease_extend`): reset the
    /// lease on deferred Pub/Sub ack handles via `modifyAckDeadline`.
    #[cfg(feature = "pubsub")]
    async fn execute_extend(
        &self,
        cfg: &SubscriptionConfig,
        ctx: &ExecutionContext,
        execution_id: i64,
    ) -> Result<ToolResult, ToolError> {
        let req = pubsub_ops::ExtendRequest::from_config(cfg)?;
        let client = pubsub_ops::client(cfg, ctx)?;

        let span = tracing::info_span!(
            "tool.dispatch.subscription",
            source = "pubsub",
            operation = "extend",
            execution_id,
        );
        let _guard = span.enter();

        let start = std::time::Instant::now();
        client
            .modify_ack_deadline(
                &req.subscription,
                &req.ack_ids,
                req.ack_deadline_seconds,
                Some(pubsub_ops::request_timeout(cfg)),
            )
            .await?;
        let duration_ms = start.elapsed().as_millis() as u64;
        let n = req.ack_ids.len();

        tracing::debug!(
            source = "pubsub",
            execution_id,
            extended = n,
            ack_deadline_seconds = req.ack_deadline_seconds,
            duration_ms,
            "subscription extend complete"
        );

        let data = serde_json::json!({
            "status": "success",
            "source": "pubsub",
            "operation": "extend",
            "subscription": req.subscription,
            "requested": n,
            "disposed": n,
            "extended": n,
            "ack_deadline_seconds": req.ack_deadline_seconds,
            "errors": Vec::<String>::new(),
            "metrics": {
                "noetl_subscription_messages_extended_total": n,
                "source": "pubsub",
            },
        });
        Ok(ToolResult::success(data).with_duration(duration_ms))
    }

    #[cfg(not(feature = "pubsub"))]
    async fn execute_extend(
        &self,
        _cfg: &SubscriptionConfig,
        _ctx: &ExecutionContext,
        _execution_id: i64,
    ) -> Result<ToolResult, ToolError> {
        unreachable!("require_pubsub rejects extend without the pubsub feature")
    }

    /// `publish`: send one message or a batch to a Pub/Sub topic.
    #[cfg(feature = "pubsub")]
    async fn execute_publish(
        &self,
        cfg: &SubscriptionConfig,
        ctx: &ExecutionContext,
        execution_id: i64,
    ) -> Result<ToolResult, ToolError> {
        let req = pubsub_ops::PublishRequest::from_config(cfg)?;
        let client = pubsub_ops::client(cfg, ctx)?;

        let span = tracing::info_span!(
            "tool.dispatch.subscription",
            source = "pubsub",
            operation = "publish",
            execution_id,
        );
        let _guard = span.enter();

        let start = std::time::Instant::now();
        let ids = client
            .publish(
                &req.topic,
                &req.messages,
                Some(pubsub_ops::request_timeout(cfg)),
            )
            .await?;
        let duration_ms = start.elapsed().as_millis() as u64;

        tracing::debug!(
            source = "pubsub",
            execution_id,
            published = ids.len(),
            duration_ms,
            "subscription publish complete"
        );

        let data = serde_json::json!({
            "status": "success",
            "source": "pubsub",
            "operation": "publish",
            "topic": req.topic,
            "message_id": ids.first(),
            "message_ids": ids,
            "published_count": ids.len(),
            "metrics": {
                "noetl_subscription_messages_published_total": ids.len(),
                "source": "pubsub",
            },
        });
        Ok(ToolResult::success(data).with_duration(duration_ms))
    }

    #[cfg(not(feature = "pubsub"))]
    async fn execute_publish(
        &self,
        _cfg: &SubscriptionConfig,
        _ctx: &ExecutionContext,
        _execution_id: i64,
    ) -> Result<ToolResult, ToolError> {
        unreachable!("require_pubsub rejects publish without the pubsub feature")
    }
}

/// Pub/Sub-specific config resolution and validation for the `poll`,
/// `extend` and `publish` operations.  Pure (no I/O) apart from building
/// the client, so every rule is unit-testable.
#[cfg(feature = "pubsub")]
mod pubsub_ops {
    use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
    use std::time::Duration;

    use super::SubscriptionConfig;
    use crate::context::ExecutionContext;
    use crate::error::ToolError;
    use crate::tools::source::pubsub::{
        resolve_resource, PubSubClient, ACK_DEADLINE_MAX_SECS, PUBLISH_BATCH_MAX,
    };
    use crate::tools::source::{clamp_timeout_ms_for, PUBSUB_POLL_TIMEOUT_DEFAULT_MS};

    /// Keys accepted on one entry of the `messages` batch.
    const MESSAGE_KEYS: &[&str] = &["data", "attributes", "ordering_key", "data_encoding"];

    /// Bearer token carried in the credential alias (`token` /
    /// `access_token`), if any.  Never logged.
    pub(super) fn bearer(cfg: &SubscriptionConfig, ctx: &ExecutionContext) -> Option<String> {
        cfg.auth.as_deref().and_then(|alias| {
            ctx.get_secret(alias).and_then(|raw| {
                serde_json::from_str::<serde_json::Value>(raw)
                    .ok()
                    .and_then(|v| {
                        v.get("token")
                            .or_else(|| v.get("access_token"))
                            .and_then(|t| t.as_str())
                            .map(str::to_string)
                    })
            })
        })
    }

    /// The shared Pub/Sub client (endpoint / emulator / auth) for `cfg`.
    pub(super) fn client(
        cfg: &SubscriptionConfig,
        ctx: &ExecutionContext,
    ) -> Result<PubSubClient, ToolError> {
        PubSubClient::new(cfg.endpoint.clone(), bearer(cfg, ctx))
    }

    /// Client deadline for one `publish` / `modifyAckDeadline` call:
    /// `timeout_ms` (default and cap 5000) plus the same 500 ms buffer
    /// `poll` uses.
    pub(super) fn request_timeout(cfg: &SubscriptionConfig) -> Duration {
        Duration::from_millis(
            clamp_timeout_ms_for(cfg.timeout_ms, PUBSUB_POLL_TIMEOUT_DEFAULT_MS) + 500,
        )
    }

    /// Full subscription path from `subscription` (+ `project`).
    pub(super) fn resolve_subscription(cfg: &SubscriptionConfig) -> Result<String, ToolError> {
        let sub = cfg.subscription.as_deref().ok_or_else(|| {
            ToolError::Configuration(
                "subscription[pubsub] requires 'subscription' \
                 (projects/<p>/subscriptions/<s>, or a short name with 'project')"
                    .into(),
            )
        })?;
        resolve_resource("subscriptions", "subscription", sub, cfg.project.as_deref())
    }

    /// A validated `extend` call.
    #[derive(Debug)]
    pub(super) struct ExtendRequest {
        pub subscription: String,
        pub ack_ids: Vec<String>,
        pub ack_deadline_seconds: i64,
    }

    impl ExtendRequest {
        pub(super) fn from_config(cfg: &SubscriptionConfig) -> Result<Self, ToolError> {
            let ack_deadline_seconds = cfg.ack_deadline_seconds.ok_or_else(|| {
                ToolError::Configuration(format!(
                    "subscription[pubsub] extend requires 'ack_deadline_seconds' (0..={})",
                    ACK_DEADLINE_MAX_SECS
                ))
            })?;
            if !(0..=ACK_DEADLINE_MAX_SECS).contains(&ack_deadline_seconds) {
                return Err(ToolError::Configuration(format!(
                    "subscription[pubsub] 'ack_deadline_seconds' must be within 0..={}, got {}",
                    ACK_DEADLINE_MAX_SECS, ack_deadline_seconds
                )));
            }
            let ack_ids = super::collect_ack_ids(cfg);
            if ack_ids.is_empty() {
                return Err(ToolError::Configuration(
                    "subscription[pubsub] extend requires 'ack_ids' (or 'ack_id') from a \
                     prior 'ack: defer' poll"
                        .into(),
                ));
            }
            Ok(Self {
                subscription: resolve_subscription(cfg)?,
                ack_ids,
                ack_deadline_seconds,
            })
        }
    }

    /// A validated `publish` call: the full topic path and the REST
    /// `PubsubMessage` objects (`data` already base64).
    #[derive(Debug)]
    pub(super) struct PublishRequest {
        pub topic: String,
        pub messages: Vec<serde_json::Value>,
    }

    impl PublishRequest {
        pub(super) fn from_config(cfg: &SubscriptionConfig) -> Result<Self, ToolError> {
            let topic = cfg.topic.as_deref().ok_or_else(|| {
                ToolError::Configuration(
                    "subscription[pubsub] publish requires 'topic' \
                     (projects/<p>/topics/<t>, or a short name with 'project')"
                        .into(),
                )
            })?;
            let topic = resolve_resource("topics", "topic", topic, cfg.project.as_deref())?;
            let default_encoding = cfg.data_encoding.as_deref();

            let messages = match &cfg.messages {
                Some(batch) => {
                    if cfg.data.is_some() {
                        return Err(ToolError::Configuration(
                            "subscription[pubsub] publish: 'data' and 'messages' are mutually \
                             exclusive"
                                .into(),
                        ));
                    }
                    if cfg.attributes.is_some() || cfg.ordering_key.is_some() {
                        return Err(ToolError::Configuration(
                            "subscription[pubsub] publish: with 'messages', set 'attributes' \
                             and 'ordering_key' on each message, not at the top level"
                                .into(),
                        ));
                    }
                    let arr = batch.as_array().ok_or_else(|| {
                        ToolError::Configuration(
                            "subscription[pubsub] publish: 'messages' must be an array".into(),
                        )
                    })?;
                    if arr.len() > PUBLISH_BATCH_MAX {
                        return Err(ToolError::Configuration(format!(
                            "subscription[pubsub] publish: 'messages' has {} entries; the \
                             Pub/Sub limit is {} per request",
                            arr.len(),
                            PUBLISH_BATCH_MAX
                        )));
                    }
                    arr.iter()
                        .enumerate()
                        .map(|(i, m)| batch_message(i, m, default_encoding))
                        .collect::<Result<Vec<_>, _>>()?
                }
                None => vec![encode_message(
                    "publish",
                    cfg.data.as_ref(),
                    default_encoding,
                    cfg.attributes.as_ref(),
                    cfg.ordering_key.as_deref(),
                )?],
            };
            if messages.is_empty() {
                return Err(ToolError::Configuration(
                    "subscription[pubsub] publish requires 'data', 'attributes' or a \
                     non-empty 'messages' array"
                        .into(),
                ));
            }
            Ok(Self { topic, messages })
        }
    }

    /// Validate and encode one `messages[i]` entry.
    fn batch_message(
        i: usize,
        m: &serde_json::Value,
        default_encoding: Option<&str>,
    ) -> Result<serde_json::Value, ToolError> {
        let label = format!("publish: messages[{}]", i);
        let obj = m.as_object().ok_or_else(|| {
            ToolError::Configuration(format!("subscription[pubsub] {} must be an object", label))
        })?;
        if let Some(k) = obj.keys().find(|k| !MESSAGE_KEYS.contains(&k.as_str())) {
            return Err(ToolError::Configuration(format!(
                "subscription[pubsub] {}: unknown key '{}' (allowed: {})",
                label,
                k,
                MESSAGE_KEYS.join(", ")
            )));
        }
        let encoding = match obj.get("data_encoding") {
            None | Some(serde_json::Value::Null) => default_encoding,
            Some(serde_json::Value::String(s)) => Some(s.as_str()),
            Some(_) => {
                return Err(ToolError::Configuration(format!(
                    "subscription[pubsub] {}: 'data_encoding' must be a string",
                    label
                )))
            }
        };
        let ordering_key = match obj.get("ordering_key") {
            None | Some(serde_json::Value::Null) => None,
            Some(serde_json::Value::String(s)) => Some(s.as_str()),
            Some(_) => {
                return Err(ToolError::Configuration(format!(
                    "subscription[pubsub] {}: 'ordering_key' must be a string",
                    label
                )))
            }
        };
        encode_message(
            &label,
            obj.get("data"),
            encoding,
            obj.get("attributes"),
            ordering_key,
        )
    }

    /// Build one REST `PubsubMessage`. Pub/Sub rejects a message with
    /// neither data nor attributes, so that is a configuration error here.
    fn encode_message(
        label: &str,
        data: Option<&serde_json::Value>,
        encoding: Option<&str>,
        attributes: Option<&serde_json::Value>,
        ordering_key: Option<&str>,
    ) -> Result<serde_json::Value, ToolError> {
        let mut msg = serde_json::Map::new();
        if let Some(data) = data.filter(|d| !d.is_null()) {
            let b64 = encode_data(label, data, encoding)?;
            if !b64.is_empty() {
                msg.insert("data".into(), serde_json::Value::String(b64));
            }
        }
        if let Some(attrs) = attributes.filter(|a| !a.is_null()) {
            let attrs = validate_attributes(label, attrs)?;
            if !attrs.is_empty() {
                msg.insert("attributes".into(), serde_json::Value::Object(attrs));
            }
        }
        if !msg.contains_key("data") && !msg.contains_key("attributes") {
            return Err(ToolError::Configuration(format!(
                "subscription[pubsub] {}: a message needs non-empty 'data' or 'attributes'",
                label
            )));
        }
        if let Some(key) = ordering_key.filter(|k| !k.is_empty()) {
            msg.insert(
                "orderingKey".into(),
                serde_json::Value::String(key.to_string()),
            );
        }
        Ok(serde_json::Value::Object(msg))
    }

    /// Encode `data` to the base64 string Pub/Sub expects.
    fn encode_data(
        label: &str,
        data: &serde_json::Value,
        encoding: Option<&str>,
    ) -> Result<String, ToolError> {
        let encoding = encoding.unwrap_or("utf8").to_ascii_lowercase();
        match encoding.as_str() {
            "utf8" | "utf-8" | "text" => Ok(match data {
                serde_json::Value::String(s) => BASE64.encode(s.as_bytes()),
                other => BASE64.encode(other.to_string().as_bytes()),
            }),
            "json" => Ok(BASE64.encode(data.to_string().as_bytes())),
            "base64" => {
                let s = data.as_str().ok_or_else(|| {
                    ToolError::Configuration(format!(
                        "subscription[pubsub] {}: data_encoding 'base64' needs a string 'data'",
                        label
                    ))
                })?;
                let s = s.trim();
                BASE64.decode(s).map_err(|e| {
                    ToolError::Configuration(format!(
                        "subscription[pubsub] {}: 'data' is not valid base64: {}",
                        label, e
                    ))
                })?;
                Ok(s.to_string())
            }
            other => Err(ToolError::Configuration(format!(
                "subscription[pubsub] {}: unknown data_encoding '{}' (valid: utf8, text, json, \
                 base64)",
                label, other
            ))),
        }
    }

    /// `attributes` must be a string → string map; anything else is
    /// rejected rather than coerced.
    fn validate_attributes(
        label: &str,
        attrs: &serde_json::Value,
    ) -> Result<serde_json::Map<String, serde_json::Value>, ToolError> {
        let obj = attrs.as_object().ok_or_else(|| {
            ToolError::Configuration(format!(
                "subscription[pubsub] {}: 'attributes' must be a map of string to string",
                label
            ))
        })?;
        for (k, v) in obj {
            if k.is_empty() {
                return Err(ToolError::Configuration(format!(
                    "subscription[pubsub] {}: attribute keys must not be empty",
                    label
                )));
            }
            if !v.is_string() {
                return Err(ToolError::Configuration(format!(
                    "subscription[pubsub] {}: attribute '{}' must be a string, got {}",
                    label,
                    k,
                    json_type(v)
                )));
            }
        }
        Ok(obj.clone())
    }

    fn json_type(v: &serde_json::Value) -> &'static str {
        match v {
            serde_json::Value::Null => "null",
            serde_json::Value::Bool(_) => "bool",
            serde_json::Value::Number(_) => "number",
            serde_json::Value::String(_) => "string",
            serde_json::Value::Array(_) => "array",
            serde_json::Value::Object(_) => "object",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg_from(value: serde_json::Value) -> SubscriptionConfig {
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn tool_name() {
        assert_eq!(SubscriptionTool::new().name(), "subscription");
    }

    #[test]
    fn config_defaults_operation_to_poll() {
        let cfg = cfg_from(serde_json::json!({
            "source": "nats",
            "stream": "ORDERS",
            "consumer": "orders-drain",
        }));
        assert_eq!(cfg.operation, "poll");
        assert_eq!(cfg.source, "nats");
        assert!(cfg.batch.is_none());
    }

    #[test]
    fn config_parses_all_drain_knobs() {
        let cfg = cfg_from(serde_json::json!({
            "source": "nats",
            "operation": "poll",
            "auth": "nats_main",
            "stream": "ORDERS",
            "consumer": "orders-drain",
            "batch": 250,
            "timeout_ms": 3000,
            "ack": "manual",
        }));
        assert_eq!(cfg.batch, Some(250));
        assert_eq!(cfg.timeout_ms, Some(3000));
        assert_eq!(cfg.ack, Some(serde_json::json!("manual")));
    }

    #[test]
    fn nats_source_requires_stream_and_consumer() {
        let tool = SubscriptionTool::new();
        let ctx = ExecutionContext::default();

        let cfg = cfg_from(serde_json::json!({
            "source": "nats",
            "url": "nats://localhost:4222",
            "consumer": "c",
        }));
        let err = tool.build_source(&cfg, &ctx).err().unwrap();
        assert!(matches!(err, ToolError::Configuration(_)));
        assert!(format!("{err}").contains("stream"));
    }

    #[test]
    fn nats_source_builds_with_explicit_url() {
        let tool = SubscriptionTool::new();
        let ctx = ExecutionContext::default();
        let cfg = cfg_from(serde_json::json!({
            "source": "nats",
            "url": "nats://localhost:4222",
            "stream": "ORDERS",
            "consumer": "orders-drain",
        }));
        let source = tool.build_source(&cfg, &ctx).unwrap();
        assert_eq!(source.source_name(), "nats");
    }

    #[test]
    fn unknown_source_errors() {
        let tool = SubscriptionTool::new();
        let ctx = ExecutionContext::default();
        let cfg = cfg_from(serde_json::json!({ "source": "rabbitmq" }));
        let err = tool.build_source(&cfg, &ctx).err().unwrap();
        assert!(format!("{err}").contains("Unknown or unavailable subscription source"));
    }

    #[tokio::test]
    async fn unsupported_operation_rejected() {
        let tool = SubscriptionTool::new();
        let ctx = ExecutionContext::default();
        let config = ToolConfig {
            kind: "subscription".to_string(),
            config: serde_json::json!({
                "source": "nats",
                "operation": "subscribe",
                "stream": "ORDERS",
                "consumer": "orders-drain",
                "url": "nats://localhost:4222",
            }),
            timeout: None,
            retry: None,
            auth: None,
        };
        let err = tool.execute(&config, &ctx).await.unwrap_err();
        assert!(format!("{err}").contains("unsupported operation"));
    }

    #[cfg(feature = "pubsub")]
    #[test]
    fn pubsub_source_requires_subscription() {
        let tool = SubscriptionTool::new();
        let ctx = ExecutionContext::default();
        let cfg = cfg_from(serde_json::json!({ "source": "pubsub" }));
        let err = tool.build_source(&cfg, &ctx).err().unwrap();
        assert!(format!("{err}").contains("subscription"));
    }

    #[cfg(feature = "pubsub")]
    #[test]
    fn pubsub_source_builds_with_emulator_endpoint() {
        let tool = SubscriptionTool::new();
        let ctx = ExecutionContext::default();
        let cfg = cfg_from(serde_json::json!({
            "source": "pubsub",
            "subscription": "projects/p/subscriptions/s",
            "endpoint": "localhost:8085",
        }));
        let source = tool.build_source(&cfg, &ctx).unwrap();
        assert_eq!(source.source_name(), "pubsub");
    }

    #[cfg(feature = "kafka")]
    #[test]
    fn kafka_brokers_parse_string_and_array() {
        let s = cfg_from(serde_json::json!({
            "source": "kafka",
            "brokers": "a:9092, b:9092",
            "topic": "t",
            "group": "g",
        }));
        assert_eq!(parse_brokers(&s).unwrap(), vec!["a:9092", "b:9092"]);

        let a = cfg_from(serde_json::json!({
            "source": "kafka",
            "brokers": ["a:9092", "b:9092"],
            "topic": "t",
            "group": "g",
        }));
        assert_eq!(parse_brokers(&a).unwrap(), vec!["a:9092", "b:9092"]);
    }

    #[cfg(feature = "kafka")]
    #[test]
    fn kafka_source_requires_topic_and_group() {
        let tool = SubscriptionTool::new();
        let ctx = ExecutionContext::default();
        let cfg = cfg_from(serde_json::json!({
            "source": "kafka",
            "brokers": "localhost:9092",
            "group": "g",
        }));
        let err = tool.build_source(&cfg, &ctx).err().unwrap();
        assert!(format!("{err}").contains("topic"));
    }

    // --- Integration tests (gated behind env vars) ---

    /// Live NATS JetStream bounded-drain proof.  Set
    /// `NOETL_TEST_NATS_URL=nats://localhost:4222` to run; set
    /// `NOETL_TEST_NATS_USER` + `NOETL_TEST_NATS_PASS` when the server
    /// requires account auth (the in-cluster NoETL NATS does).  Creates a
    /// stream + durable pull consumer, publishes a few messages, then drives
    /// the `subscription` tool's NATS backend end to end: drain → ack →
    /// normalized batch in the result.
    #[tokio::test]
    async fn nats_integration_bounded_drain() {
        let nats_url = match std::env::var("NOETL_TEST_NATS_URL") {
            Ok(u) => u,
            Err(_) => return, // skip when no live NATS available
        };
        let user = std::env::var("NOETL_TEST_NATS_USER").ok();
        let pass = std::env::var("NOETL_TEST_NATS_PASS").ok();

        use async_nats::jetstream::{self, consumer, stream};

        // `async_nats::connect` does not apply URL-embedded userinfo, so set
        // user/password explicitly when provided.
        let mut connect_opts = async_nats::ConnectOptions::new();
        if let (Some(u), Some(p)) = (&user, &pass) {
            connect_opts = connect_opts.user_and_password(u.clone(), p.clone());
        }
        let nc = connect_opts.connect(&nats_url).await.expect("connect");
        let js = jetstream::new(nc);

        let suffix = uuid::Uuid::new_v4().simple().to_string();
        let stream_name = format!("NOETL_SUB_TEST_{}", suffix);
        let subject = format!("noetl.subtest.{}", suffix);
        let consumer_name = format!("sub_drain_{}", suffix);

        js.create_stream(stream::Config {
            name: stream_name.clone(),
            subjects: vec![subject.clone()],
            ..Default::default()
        })
        .await
        .expect("create stream");

        // Publish 3 messages.
        for i in 0..3 {
            js.publish(subject.clone(), format!(r#"{{"n":{}}}"#, i).into())
                .await
                .expect("publish")
                .await
                .expect("publish ack");
        }

        // Durable pull consumer (the subscription tool does not create it).
        let stream_handle = js.get_stream(&stream_name).await.expect("get stream");
        stream_handle
            .create_consumer(consumer::pull::Config {
                durable_name: Some(consumer_name.clone()),
                ..Default::default()
            })
            .await
            .expect("create consumer");

        let tool = SubscriptionTool::new();
        let mut ctx = ExecutionContext::default();
        // The tool resolves user/password from the credential JSON.
        let cred = match (&user, &pass) {
            (Some(u), Some(p)) => {
                serde_json::json!({ "url": nats_url, "user": u, "password": p })
            }
            _ => serde_json::json!({ "url": nats_url }),
        };
        ctx.set_secret("nats_test", cred.to_string());

        let config = ToolConfig {
            kind: "subscription".to_string(),
            config: serde_json::json!({
                "source": "nats",
                "operation": "poll",
                "auth": "nats_test",
                "stream": stream_name,
                "consumer": consumer_name,
                "batch": 10,
                "timeout_ms": 3000,
                "ack": "on_success",
            }),
            timeout: None,
            retry: None,
            auth: None,
        };

        let result = tool
            .execute(&config, &ctx)
            .await
            .expect("subscription poll");
        assert!(result.is_success());
        let data = result.data.unwrap();
        assert_eq!(data["source"], "nats");
        assert_eq!(data["count"], 3);
        assert_eq!(data["acked"], true);
        let messages = data["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 3);
        assert!(messages.iter().any(|m| m["data"]["n"] == 0));

        // A second drain returns nothing (the first acked everything).
        let again = tool.execute(&config, &ctx).await.expect("second poll");
        assert_eq!(again.data.unwrap()["count"], 0);

        let _ = js.delete_stream(&stream_name).await;
    }

    /// Live NATS proof of the **deferred-ack** capability + the redelivery
    /// path (noetl/ai-meta#103 durability boundary). Same env gates as
    /// `nats_integration_bounded_drain`. Drives:
    ///   1. `defer` poll → messages carry durable `ack_id`s; `acked=false`.
    ///   2. NO disposition → wait past a short ack-wait → poll again →
    ///      the SAME messages **redeliver** (un-acked work is not lost).
    ///   3. `ack` operation with the captured ids → `disposed=N`.
    ///   4. Poll again → empty (the acked messages never come back).
    #[tokio::test]
    async fn nats_integration_deferred_ack_and_redelivery() {
        let nats_url = match std::env::var("NOETL_TEST_NATS_URL") {
            Ok(u) => u,
            Err(_) => return, // skip when no live NATS available
        };
        let user = std::env::var("NOETL_TEST_NATS_USER").ok();
        let pass = std::env::var("NOETL_TEST_NATS_PASS").ok();

        use async_nats::jetstream::{self, consumer, stream};
        use std::time::Duration;

        let mut connect_opts = async_nats::ConnectOptions::new();
        if let (Some(u), Some(p)) = (&user, &pass) {
            connect_opts = connect_opts.user_and_password(u.clone(), p.clone());
        }
        let nc = connect_opts.connect(&nats_url).await.expect("connect");
        let js = jetstream::new(nc);

        let suffix = uuid::Uuid::new_v4().simple().to_string();
        let stream_name = format!("NOETL_SUB_DEFER_{}", suffix);
        let subject = format!("noetl.subdefer.{}", suffix);
        let consumer_name = format!("sub_defer_{}", suffix);

        js.create_stream(stream::Config {
            name: stream_name.clone(),
            subjects: vec![subject.clone()],
            ..Default::default()
        })
        .await
        .expect("create stream");

        for i in 0..3 {
            js.publish(subject.clone(), format!(r#"{{"n":{}}}"#, i).into())
                .await
                .expect("publish")
                .await
                .expect("publish ack");
        }

        // Ack-explicit consumer with a SHORT ack-wait so the redelivery path
        // is observable in a unit test (production uses a generous ack-wait).
        let stream_handle = js.get_stream(&stream_name).await.expect("get stream");
        stream_handle
            .create_consumer(consumer::pull::Config {
                durable_name: Some(consumer_name.clone()),
                ack_policy: consumer::AckPolicy::Explicit,
                ack_wait: Duration::from_secs(2),
                ..Default::default()
            })
            .await
            .expect("create consumer");

        let tool = SubscriptionTool::new();
        let mut ctx = ExecutionContext::default();
        let cred = match (&user, &pass) {
            (Some(u), Some(p)) => {
                serde_json::json!({ "url": nats_url, "user": u, "password": p })
            }
            _ => serde_json::json!({ "url": nats_url }),
        };
        ctx.set_secret("nats_test", cred.to_string());

        let poll_defer = ToolConfig {
            kind: "subscription".to_string(),
            config: serde_json::json!({
                "source": "nats",
                "operation": "poll",
                "auth": "nats_test",
                "stream": stream_name,
                "consumer": consumer_name,
                "batch": 10,
                "timeout_ms": 3000,
                "ack": "defer",
            }),
            timeout: None,
            retry: None,
            auth: None,
        };

        // 1. Deferred poll — handles surfaced, nothing acked.
        let first = tool.execute(&poll_defer, &ctx).await.expect("defer poll");
        let d1 = first.data.unwrap();
        assert_eq!(d1["count"], 3, "deferred poll should drain all 3");
        assert_eq!(d1["acked"], false, "defer must not ack in the drain");
        let ack_ids: Vec<String> = d1["ack_ids"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect();
        assert_eq!(ack_ids.len(), 3, "every message carries a durable handle");
        assert!(
            ack_ids.iter().all(|s| s.contains("$JS.ACK")),
            "NATS handles are $JS.ACK reply subjects: {:?}",
            ack_ids
        );

        // 2. No disposition → wait past ack-wait → the SAME work redelivers.
        tokio::time::sleep(Duration::from_millis(2600)).await;
        let redeliver = tool
            .execute(&poll_defer, &ctx)
            .await
            .expect("redeliver poll");
        let d2 = redeliver.data.unwrap();
        assert_eq!(
            d2["count"], 3,
            "un-acked deferred messages must REDELIVER, not vanish"
        );
        let redeliver_ids: Vec<String> = d2["ack_ids"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect();

        // 3. Dispose with `ack` using the redelivery's fresh handles.
        let ack_op = ToolConfig {
            kind: "subscription".to_string(),
            config: serde_json::json!({
                "source": "nats",
                "operation": "ack",
                "auth": "nats_test",
                "stream": stream_name,
                "consumer": consumer_name,
                "ack_ids": redeliver_ids,
            }),
            timeout: None,
            retry: None,
            auth: None,
        };
        let acked = tool.execute(&ack_op, &ctx).await.expect("ack op");
        let da = acked.data.unwrap();
        assert_eq!(da["operation"], "ack");
        assert_eq!(da["disposed"], 3, "all 3 handles disposed");

        // 4. Now the stream is empty — acked work never comes back.
        tokio::time::sleep(Duration::from_millis(2600)).await;
        let after = tool
            .execute(&poll_defer, &ctx)
            .await
            .expect("post-ack poll");
        assert_eq!(
            after.data.unwrap()["count"],
            0,
            "acked messages must not redeliver"
        );

        let _ = js.delete_stream(&stream_name).await;
    }

    /// Live Pub/Sub emulator bounded-drain proof.  Set
    /// `PUBSUB_EMULATOR_HOST=localhost:8085` (the emulator's host:port) to
    /// run.  Creates a topic + subscription via the emulator REST surface,
    /// publishes a message, then drives the `subscription` tool's Pub/Sub
    /// backend: pull → ack → normalized batch.
    #[cfg(feature = "pubsub")]
    #[tokio::test]
    async fn pubsub_emulator_bounded_drain() {
        let host = match std::env::var("PUBSUB_EMULATOR_HOST") {
            Ok(h) if !h.is_empty() => h,
            _ => return, // skip when no emulator available
        };
        let base = if host.starts_with("http") {
            host.clone()
        } else {
            format!("http://{}", host)
        };
        let client = reqwest::Client::new();
        let suffix = uuid::Uuid::new_v4().simple().to_string();
        let project = "noetl-test";
        let topic = format!("projects/{}/topics/sub_{}", project, suffix);
        let subscription = format!("projects/{}/subscriptions/sub_{}", project, suffix);

        // Create topic + subscription (emulator needs no auth).
        client
            .put(format!("{}/v1/{}", base, topic))
            .json(&serde_json::json!({}))
            .send()
            .await
            .expect("create topic");
        client
            .put(format!("{}/v1/{}", base, subscription))
            .json(&serde_json::json!({ "topic": topic, "ackDeadlineSeconds": 30 }))
            .send()
            .await
            .expect("create subscription");

        // Publish one message: data is base64 of {"hello":"world"}.
        use base64::Engine;
        let payload = base64::engine::general_purpose::STANDARD.encode(br#"{"hello":"world"}"#);
        client
            .post(format!("{}/v1/{}:publish", base, topic))
            .json(&serde_json::json!({
                "messages": [{ "data": payload, "attributes": { "x-kind": "greeting" } }]
            }))
            .send()
            .await
            .expect("publish");

        let tool = SubscriptionTool::new();
        let ctx = ExecutionContext::default();
        let config = ToolConfig {
            kind: "subscription".to_string(),
            config: serde_json::json!({
                "source": "pubsub",
                "operation": "poll",
                "subscription": subscription,
                "endpoint": base,
                "batch": 10,
                "timeout_ms": 3000,
                "ack": "on_success",
            }),
            timeout: None,
            retry: None,
            auth: None,
        };

        // Pub/Sub delivery can lag a beat after publish; retry the drain.
        let mut data = serde_json::Value::Null;
        for _ in 0..5 {
            let result = tool.execute(&config, &ctx).await.expect("pubsub poll");
            data = result.data.unwrap();
            if data["count"].as_u64().unwrap_or(0) >= 1 {
                break;
            }
        }
        assert_eq!(data["source"], "pubsub");
        assert_eq!(data["count"], 1);
        assert_eq!(data["acked"], true);
        let msg = &data["messages"][0];
        assert_eq!(msg["data"]["hello"], "world");
        assert_eq!(msg["headers"]["x-kind"], "greeting");
    }
}
